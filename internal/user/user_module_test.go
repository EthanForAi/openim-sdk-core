package user

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/cliconf"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/user"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/errs"
)

// The user module runs against a real SQLite file, a fake HTTP API and a recording listener.

const (
	usrMe      = "me"
	usrErrCode = 1501 // an error code of the fake server
)

type usrCall struct {
	route string
	body  []byte
}

type usrAPI struct {
	t        *testing.T
	srv      *httptest.Server
	mu       sync.Mutex
	handlers map[string]func(body []byte) (any, int)
	calls    []usrCall
}

func newUsrAPI(t *testing.T) *usrAPI {
	a := &usrAPI{t: t, handlers: map[string]func([]byte) (any, int){}}
	a.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		a.mu.Lock()
		a.calls = append(a.calls, usrCall{r.URL.Path, body})
		h := a.handlers[r.URL.Path]
		a.mu.Unlock()
		if h == nil {
			t.Errorf("unexpected request %s %s", r.URL.Path, body)
			_, _ = w.Write([]byte(`{"errCode":404,"errMsg":"not expected"}`))
			return
		}
		resp, code := h(body)
		if code != 0 {
			_, _ = fmt.Fprintf(w, `{"errCode":%d,"errMsg":"refused"}`, code)
			return
		}
		data, err := json.Marshal(resp)
		if err != nil {
			t.Errorf("marshal response: %v", err)
		}
		_, _ = fmt.Fprintf(w, `{"errCode":0,"data":%s}`, data)
	}))
	t.Cleanup(a.srv.Close)
	return a
}

func usrHandle[Req, Resp any](a *usrAPI, ep api.Api[Req, Resp], fn func(req *Req) *Resp) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[ep.Route()] = func(body []byte) (any, int) {
		var req Req
		if err := json.Unmarshal(body, &req); err != nil {
			a.t.Errorf("bad request body for %s: %v", ep.Route(), err)
		}
		return fn(&req), 0
	}
}

// usrReply always answers with resp.
func usrReply[Req, Resp any](a *usrAPI, ep api.Api[Req, Resp], resp *Resp) {
	usrHandle(a, ep, func(*Req) *Resp { return resp })
}

func (a *usrAPI) fail(route string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[route] = func([]byte) (any, int) { return nil, usrErrCode }
}

func (a *usrAPI) count(route string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, c := range a.calls {
		if c.route == route {
			n++
		}
	}
	return n
}

func (a *usrAPI) routes() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var routes []string
	for _, c := range a.calls {
		routes = append(routes, c.route)
	}
	return routes
}

// usrSent returns the last request that was sent to ep.
func usrSent[Req, Resp any](a *usrAPI, ep api.Api[Req, Resp]) *Req {
	a.t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := len(a.calls) - 1; i >= 0; i-- {
		if a.calls[i].route == ep.Route() {
			var req Req
			if err := json.Unmarshal(a.calls[i].body, &req); err != nil {
				a.t.Fatal(err)
			}
			return &req
		}
	}
	a.t.Fatalf("no request to %s", ep.Route())
	return nil
}

type usrListener struct {
	mu     sync.Mutex
	self   []string
	status []string
}

func (l *usrListener) OnSelfInfoUpdated(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.self = append(l.self, s)
}

func (l *usrListener) OnUserStatusChanged(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.status = append(l.status, s)
}

type usrFixture struct {
	t        *testing.T
	ctx      context.Context
	u        *User
	db       *db.DataBase
	api      *usrAPI
	listener *usrListener
	queue    chan common.Cmd2Value
}

// usrDBFile is an empty database with all tables. Copying it is much faster than creating the tables for
// every test, which waits for the disk about twenty times.
var usrDBFile = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "openim-test")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	database, err := db.NewDataBase(context.Background(), usrMe, dir, 1)
	if err != nil {
		return nil, err
	}
	if err := database.Close(context.Background()); err != nil {
		return nil, err
	}
	return os.ReadFile(usrDBPath(dir))
})

func usrDBPath(dir string) string {
	return filepath.Join(dir, "OpenIM_"+constant.BigVersion+"_"+usrMe+".db")
}

func usrOpenDB(t *testing.T) *db.DataBase {
	t.Helper()
	file, err := usrDBFile()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(usrDBPath(dir), file, 0o600); err != nil {
		t.Fatal(err)
	}
	database, err := db.NewDataBase(context.Background(), usrMe, dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	return database
}

func newUsrFixture(t *testing.T) *usrFixture {
	t.Helper()
	database := usrOpenDB(t)
	f := &usrFixture{t: t, db: database, api: newUsrAPI(t), listener: &usrListener{}, queue: make(chan common.Cmd2Value, 1000)}
	conf := &ccontext.GlobalConfig{UserID: usrMe, IMConfig: &sdk_struct.IMConfig{ApiAddr: f.api.srv.URL}}
	f.ctx = ccontext.WithOperationID(ccontext.WithInfo(context.Background(), conf), "user-test")
	f.u = NewUser(f.queue)
	f.u.SetDataBase(database)
	f.u.SetLoginUserID(usrMe)
	f.u.SetListener(func() open_im_sdk_callback.OnUserListener { return f.listener })
	return f
}

// serverUsers makes the server know these users.
func (f *usrFixture) serverUsers(users ...*sdkws.UserInfo) {
	usrHandle(f.api, api.GetUsersInfo, func(req *user.GetDesignateUsersReq) *user.GetDesignateUsersResp {
		var found []*sdkws.UserInfo
		for _, id := range req.UserIDs {
			for _, u := range users {
				if u.UserID == id {
					found = append(found, u)
				}
			}
		}
		return &user.GetDesignateUsersResp{UsersInfo: found}
	})
}

func usrInfo(id, nickname string) *sdkws.UserInfo {
	return &sdkws.UserInfo{UserID: id, Nickname: nickname, FaceURL: "face-" + id, Ex: "ex"}
}

func (f *usrFixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *usrFixture) equal(what string, got, want any) {
	f.t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		f.t.Fatalf("%s (-want +got)\n%s", what, diff)
	}
}

func (f *usrFixture) wantCode(err error, code int) {
	f.t.Helper()
	var codeErr errs.CodeError
	if !errors.As(err, &codeErr) || codeErr.Code() != code {
		f.t.Fatalf("got error %v, want code %d", err, code)
	}
}

// commands returns what was sent to the conversation module since the last call.
func (f *usrFixture) commands() []any {
	var values []any
	for {
		select {
		case c := <-f.queue:
			values = append(values, c.Value)
		default:
			return values
		}
	}
}

func usrNameUpdates(id, name, face string) []any {
	return []any{
		common.UpdateConNode{Action: constant.UpdateConFaceUrlAndNickName, Args: common.SourceIDAndSessionType{SourceID: id, SessionType: constant.SingleChatType, FaceURL: face, Nickname: name}},
		common.UpdateMessageNode{Action: constant.UpdateMsgFaceUrlAndNickName, Args: common.UpdateMessageInfo{SessionType: constant.SingleChatType, UserID: id, FaceURL: face, Nickname: name}},
	}
}

func (f *usrFixture) storedName() string {
	f.t.Helper()
	u, err := f.db.GetLoginUser(f.ctx, usrMe)
	f.must(err)
	return u.Nickname
}

func TestSyncLoginUser_FirstLoginThenChange(t *testing.T) {
	syncs := map[string]func(*User, context.Context) error{
		"with callbacks":    (*User).SyncLoginUserInfo,
		"without callbacks": (*User).SyncLoginUserInfoWithoutNotice,
	}
	for name, sync := range syncs {
		t.Run(name, func(t *testing.T) {
			f := newUsrFixture(t)
			f.serverUsers(usrInfo(usrMe, "old"))
			f.must(sync(f.u, f.ctx))
			f.equal("stored", f.storedName(), "old")
			f.must(sync(f.u, f.ctx)) // nothing changed
			f.equal("callbacks", f.listener.self, []string(nil))

			f.serverUsers(usrInfo(usrMe, "new"))
			f.must(sync(f.u, f.ctx))
			f.equal("stored", f.storedName(), "new")
			if name == "with callbacks" {
				f.equal("callbacks", len(f.listener.self), 1)
				f.equal("updates", f.commands(), usrNameUpdates(usrMe, "new", "face-me"))
			} else {
				f.equal("callbacks", f.listener.self, []string(nil))
				f.equal("updates", f.commands(), []any(nil))
			}

			f.serverUsers()
			f.wantCode(sync(f.u, f.ctx), sdkerrs.UserIDNotFoundError)
			f.api.fail(api.GetUsersInfo.Route())
			f.wantCode(sync(f.u, f.ctx), usrErrCode)
			f.equal("stored after errors", f.storedName(), "new")
			f.serverUsers(usrInfo(usrMe, "new"))
			f.must(f.db.Close(f.ctx))
			if err := sync(f.u, f.ctx); err == nil {
				t.Fatal("the database error was lost")
			}
		})
	}
}

func TestSyncLoginUser_OtherFieldsOnlyFireTheCallback(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo(usrMe, "name"))
	f.must(f.u.SyncLoginUserInfo(f.ctx))
	changed := usrInfo(usrMe, "name")
	changed.Ex, changed.GlobalRecvMsgOpt = "", 2
	f.serverUsers(changed)
	f.must(f.u.SyncLoginUserInfo(f.ctx))
	f.equal("callbacks", len(f.listener.self), 1)
	f.equal("updates", f.commands(), []any(nil))
	got, err := f.u.GetSelfUserInfo(f.ctx)
	f.must(err)
	f.equal("stored", []any{got.Ex, got.GlobalRecvMsgOpt}, []any{"", int32(2)})
}

func TestGetSelfUserInfo_LocalThenServer(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo(usrMe, "server"))
	for i := 0; i < 2; i++ {
		got, err := f.u.GetSelfUserInfo(f.ctx)
		f.must(err)
		f.equal("name", got.Nickname, "server")
	}
	f.equal("requests", f.api.count(api.GetUsersInfo.Route()), 1)

	f = newUsrFixture(t)
	f.must(f.db.InsertLoginUser(f.ctx, &model_struct.LocalUser{UserID: usrMe, Nickname: "local"}))
	got, err := f.u.GetSelfUserInfo(f.ctx)
	f.must(err)
	f.equal("name", got.Nickname, "local")
	f.equal("requests", f.api.routes(), []string(nil))

	// A sync must not leave the old value in the cache.
	f.serverUsers(usrInfo(usrMe, "new"))
	f.must(f.u.SyncLoginUserInfo(f.ctx))
	got, err = f.u.GetSelfUserInfo(f.ctx)
	f.must(err)
	f.equal("name after a sync", got.Nickname, "new")

	f = newUsrFixture(t)
	f.api.fail(api.GetUsersInfo.Route())
	_, err = f.u.GetSelfUserInfo(f.ctx)
	f.wantCode(err, usrErrCode)
	f.serverUsers()
	_, err = f.u.GetSelfUserInfo(f.ctx)
	f.wantCode(err, sdkerrs.UserIDNotFoundError)
}

func TestSetSelfInfo(t *testing.T) {
	f := newUsrFixture(t)
	f.must(f.db.InsertLoginUser(f.ctx, &model_struct.LocalUser{UserID: usrMe, Nickname: "old"}))
	usrReply(f.api, api.UpdateUserInfoEx, &user.UpdateUserInfoExResp{})
	f.serverUsers(usrInfo(usrMe, "new"))
	f.must(f.u.SetSelfInfo(f.ctx, &sdkws.UserInfoWithEx{UserID: "somebody else", Nickname: wrapperspb.String("new"), GlobalRecvMsgOpt: wrapperspb.Int32(2)}))
	sent := usrSent(f.api, api.UpdateUserInfoEx).UserInfo
	f.equal("request, always for me", []any{sent.UserID, sent.Nickname.GetValue(), sent.GlobalRecvMsgOpt.GetValue(), sent.FaceURL == nil, sent.Ex == nil},
		[]any{usrMe, "new", int32(2), true, true})
	f.equal("stored", f.storedName(), "new")
	f.equal("callbacks", len(f.listener.self), 1)

	// The change is done on the server, a failed sync does not make it an error.
	f.api.fail(api.GetUsersInfo.Route())
	f.must(f.u.SetSelfInfo(f.ctx, &sdkws.UserInfoWithEx{Nickname: wrapperspb.String("newer")}))
	f.equal("stored", f.storedName(), "new")

	f.api.fail(api.UpdateUserInfoEx.Route())
	before := len(f.api.routes())
	f.wantCode(f.u.SetSelfInfo(f.ctx, &sdkws.UserInfoWithEx{Nickname: wrapperspb.String("refused")}), usrErrCode)
	f.equal("requests after a refusal", len(f.api.routes())-before, 1)
}

func TestGetUsersInfo_UpdatesTheConversationsOfStrangers(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo("stranger", "S"), usrInfo("friend", "F"), usrInfo("same", "Same"))
	f.must(f.db.InsertFriend(f.ctx, &model_struct.LocalFriend{OwnerUserID: usrMe, FriendUserID: "friend", Remark: "remark"}))
	for id, name := range map[string]string{"stranger": "old", "friend": "remark", "same": "Same"} {
		f.must(f.db.InsertConversation(f.ctx, &model_struct.LocalConversation{ConversationID: "si_" + id, ConversationType: constant.SingleChatType, UserID: id, ShowName: name, FaceURL: "face-" + id}))
	}
	got, err := f.u.GetUsersInfo(f.ctx, []string{"stranger", "friend", "same"})
	f.must(err)
	names := map[string]string{}
	for _, u := range got {
		names[u.UserID] = u.Nickname + " " + u.FaceURL + " " + u.Ex
	}
	f.equal("users", names, map[string]string{"stranger": "S face-stranger ex", "friend": "F face-friend ex", "same": "Same face-same ex"})
	f.equal("updates", f.commands(), usrNameUpdates("stranger", "S", "face-stranger"))
}

// KNOWN ISSUE, current behavior. GetConversationByUserID returns an empty conversation instead of
// ErrRecordNotFound, so looking up a user without a conversation sends two updates with session type 0,
// which the conversation module logs as errors. Nothing should be sent.
func TestKnownIssue_UserWithoutConversationSendsUselessUpdates(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo("bob", "B"))
	_, err := f.u.GetUsersInfo(f.ctx, []string{"bob"})
	f.must(err)
	f.equal("updates", f.commands(), []any{
		common.UpdateConNode{Action: constant.UpdateConFaceUrlAndNickName, Args: common.SourceIDAndSessionType{SourceID: "bob", FaceURL: "face-bob", Nickname: "B"}},
		common.UpdateMessageNode{Action: constant.UpdateMsgFaceUrlAndNickName, Args: common.UpdateMessageInfo{UserID: "bob", FaceURL: "face-bob", Nickname: "B"}},
	})
}

func TestGetUsersInfo_CacheAndErrors(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo("a", "A"), usrInfo("b", "B"))
	for i := 0; i < 2; i++ {
		got, err := f.u.GetUsersInfo(f.ctx, []string{"a"})
		f.must(err)
		f.equal("users", len(got), 1)
	}
	f.equal("requests for two reads", f.api.count(api.GetUsersInfo.Route()), 1)
	got, err := f.u.GetUsersInfo(f.ctx, nil)
	f.must(err)
	f.equal("no IDs", len(got), 0)
	_, err = f.u.GetUsersInfo(f.ctx, []string{"ghost"})
	f.wantCode(err, sdkerrs.UserIDNotFoundError)
	f.api.fail(api.GetUsersInfo.Route())
	_, err = f.u.GetUsersInfo(f.ctx, []string{"b"})
	f.wantCode(err, usrErrCode)
	f.must(f.db.Close(f.ctx))
	if _, err = f.u.GetUsersInfo(f.ctx, []string{"a"}); err == nil {
		t.Fatal("the database error was lost")
	}
}

// KNOWN ISSUE, current behavior. See TestKnownIssue_BatchFetchAsksForAllKeysOncePerMissingKey in pkg/cache.
// n unknown users are sent to the server as n*n IDs. Every ID should be sent once.
func TestKnownIssue_GetUsersInfoSendsRepeatedIDs(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo("a", "A"), usrInfo("b", "B"))
	_, err := f.u.GetUsersInfo(f.ctx, []string{"a", "b"})
	f.must(err)
	f.equal("asked for", usrSent(f.api, api.GetUsersInfo).UserIDs, []string{"a", "b", "a", "b"})
}

func TestUsersFromServer(t *testing.T) {
	f := newUsrFixture(t)
	f.serverUsers(usrInfo("a", "A"))
	one, err := f.u.GetSingleUserFromServer(f.ctx, "a")
	f.must(err)
	f.equal("user", one, &model_struct.LocalUser{UserID: "a", Nickname: "A", FaceURL: "face-a", Ex: "ex"})
	_, err = f.u.GetSingleUserFromServer(f.ctx, "ghost")
	f.wantCode(err, sdkerrs.UserIDNotFoundError)
	many, err := f.u.GetUsersInfoFromServer(f.ctx, []string{"a", "ghost"})
	f.must(err)
	f.equal("users", len(many), 1)
	many, err = f.u.GetUsersInfoFromServer(f.ctx, []string{"ghost"})
	f.must(err)
	f.equal("nobody", len(many), 0)
	f.api.fail(api.GetUsersInfo.Route())
	_, err = f.u.GetUsersInfoFromServer(f.ctx, []string{"a"})
	f.wantCode(err, usrErrCode)
	_, err = f.u.GetSingleUserFromServer(f.ctx, "a")
	f.wantCode(err, usrErrCode)
}

func TestOnlineStatusChange(t *testing.T) {
	f := newUsrFixture(t)
	f.u.UserOnlineStatusChange(nil)
	f.equal("callbacks", f.listener.status, []string(nil))
	f.u.UserOnlineStatusChange(map[string][]int32{"on": {1, 5}, "off": {}, "nil": nil})
	got := map[string]string{}
	for _, s := range f.listener.status {
		var v struct {
			UserID      string
			Status      int32
			PlatformIDs []int32
		}
		f.must(json.Unmarshal([]byte(s), &v))
		got[v.UserID] = fmt.Sprint(v.Status, v.PlatformIDs)
	}
	f.equal("callbacks", got, map[string]string{"on": "1 [1 5]", "off": "0 []", "nil": "0 []"})
}

func TestUserClientConfig(t *testing.T) {
	f := newUsrFixture(t)
	cliconf.SetLoginUserID(usrMe)
	t.Cleanup(func() { cliconf.SetLoginUserID("") })
	usrReply(f.api, api.UserClientConfig, &user.GetUserClientConfigResp{Configs: map[string]string{"k": "v"}})
	got, err := f.u.GetUserClientConfig(f.ctx)
	f.must(err)
	f.equal("config", got, map[string]string{"k": "v"})
	f.equal("request", usrSent(f.api, api.UserClientConfig).UserID, usrMe)
	cliconf.ClearConfig()
	f.api.fail(api.UserClientConfig.Route())
	_, err = f.u.GetUserClientConfig(f.ctx)
	f.wantCode(err, usrErrCode)
}

func TestNotification_UserInfoUpdated(t *testing.T) {
	notify := func(f *usrFixture, contentType int32, detail string) error {
		content, err := json.Marshal(sdk_struct.NotificationElem{Detail: detail})
		f.must(err)
		return f.u.doNotification(f.ctx, &sdkws.MsgData{ContentType: contentType, Content: content})
	}
	f := newUsrFixture(t)
	f.must(f.db.InsertLoginUser(f.ctx, &model_struct.LocalUser{UserID: usrMe, Nickname: "old"}))
	f.must(notify(f, constant.UserInfoUpdatedNotification, `{"userID":"bob"}`))
	f.equal("requests for another user", f.api.routes(), []string(nil))
	f.serverUsers(usrInfo(usrMe, "new"))
	f.must(notify(f, constant.UserInfoUpdatedNotification, `{"userID":"me"}`))
	f.equal("stored", f.storedName(), "new")
	f.must(notify(f, constant.UserInfoUpdatedNotification, `{"userID":"me"}`)) // delivered twice
	f.equal("callbacks", len(f.listener.self), 1)
	f.api.fail(api.GetUsersInfo.Route())
	f.wantCode(notify(f, constant.UserInfoUpdatedNotification, `{"userID":"me"}`), usrErrCode)

	if err := notify(f, constant.UserInfoUpdatedNotification, "not json"); err == nil {
		t.Error("broken details must be an error")
	}
	for _, contentType := range []int32{1304, 1306, 1398} { // status and command notifications are not supported
		if err := notify(f, contentType, "{}"); err == nil {
			t.Errorf("type %d must be an error", contentType)
		}
	}
	f.u.DoNotification(f.ctx, &sdkws.MsgData{ContentType: 1398}) // logs the error and returns
}
