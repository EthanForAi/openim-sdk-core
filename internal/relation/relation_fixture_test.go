package relation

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
	"sort"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/openimsdk/openim-sdk-core/v3/internal/user"
	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// The relation module runs against a real SQLite file, a fake HTTP API and a recording listener.

const (
	relMe      = "me"
	relErrCode = 1501 // an error code of the fake server
)

type relCall struct {
	route string
	body  []byte
}

type relAPI struct {
	t        *testing.T
	srv      *httptest.Server
	mu       sync.Mutex
	handlers map[string]func(body []byte) (any, int)
	calls    []relCall
}

func newRelAPI(t *testing.T) *relAPI {
	a := &relAPI{t: t, handlers: map[string]func([]byte) (any, int){}}
	a.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		a.mu.Lock()
		a.calls = append(a.calls, relCall{r.URL.Path, body})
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

func relHandle[Req, Resp any](a *relAPI, ep api.Api[Req, Resp], fn func(req *Req) *Resp) {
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

// relReply always answers with resp.
func relReply[Req, Resp any](a *relAPI, ep api.Api[Req, Resp], resp *Resp) {
	relHandle(a, ep, func(*Req) *Resp { return resp })
}

func (a *relAPI) fail(route string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[route] = func([]byte) (any, int) { return nil, relErrCode }
}

func (a *relAPI) count(route string) int {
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

func (a *relAPI) routes() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var routes []string
	for _, c := range a.calls {
		routes = append(routes, c.route)
	}
	return routes
}

// relSent returns the last request that was sent to ep.
func relSent[Req, Resp any](a *relAPI, ep api.Api[Req, Resp]) *Req {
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

type relListener struct {
	mu     sync.Mutex
	events []string // "callback id"
	last   map[string]string
}

func (l *relListener) add(name, idField, data string) {
	var v map[string]any
	_ = json.Unmarshal([]byte(data), &v)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, fmt.Sprint(name, " ", v[idField]))
	l.last[name] = data
}

func (l *relListener) OnFriendApplicationAdded(s string) {
	l.add("ApplicationAdded", "fromUserID", s)
}
func (l *relListener) OnFriendApplicationDeleted(s string) {
	l.add("ApplicationDeleted", "fromUserID", s)
}
func (l *relListener) OnFriendApplicationAccepted(s string) {
	l.add("ApplicationAccepted", "toUserID", s)
}
func (l *relListener) OnFriendApplicationRejected(s string) {
	l.add("ApplicationRejected", "toUserID", s)
}
func (l *relListener) OnFriendAdded(s string)       { l.add("FriendAdded", "userID", s) }
func (l *relListener) OnFriendDeleted(s string)     { l.add("FriendDeleted", "userID", s) }
func (l *relListener) OnFriendInfoChanged(s string) { l.add("FriendInfoChanged", "userID", s) }
func (l *relListener) OnBlackAdded(s string)        { l.add("BlackAdded", "blockUserID", s) }
func (l *relListener) OnBlackDeleted(s string)      { l.add("BlackDeleted", "blockUserID", s) }

type relFixture struct {
	t        *testing.T
	ctx      context.Context
	r        *Relation
	db       *db.DataBase
	api      *relAPI
	listener *relListener
	queue    chan common.Cmd2Value
}

// relDBFile is an empty database with all tables. Copying it is much faster than creating the tables for
// every test, which waits for the disk about twenty times.
var relDBFile = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "openim-test")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	database, err := db.NewDataBase(context.Background(), relMe, dir, 1)
	if err != nil {
		return nil, err
	}
	if err := database.Close(context.Background()); err != nil {
		return nil, err
	}
	return os.ReadFile(relDBPath(dir))
})

func relDBPath(dir string) string {
	return filepath.Join(dir, "OpenIM_"+constant.BigVersion+"_"+relMe+".db")
}

func relOpenDB(t *testing.T) *db.DataBase {
	t.Helper()
	file, err := relDBFile()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(relDBPath(dir), file, 0o600); err != nil {
		t.Fatal(err)
	}
	database, err := db.NewDataBase(context.Background(), relMe, dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	return database
}

func newRelFixture(t *testing.T) *relFixture {
	t.Helper()
	database := relOpenDB(t)
	f := &relFixture{t: t, db: database, api: newRelAPI(t), listener: &relListener{last: map[string]string{}}, queue: make(chan common.Cmd2Value, 1000)}
	conf := &ccontext.GlobalConfig{UserID: relMe, IMConfig: &sdk_struct.IMConfig{ApiAddr: f.api.srv.URL}}
	f.ctx = ccontext.WithOperationID(ccontext.WithInfo(context.Background(), conf), "relation-test")
	u := user.NewUser(f.queue)
	u.SetDataBase(database)
	u.SetLoginUserID(relMe)
	f.r = NewRelation(f.queue, u)
	f.r.SetDataBase(database)
	f.r.SetLoginUserID(relMe)
	f.r.SetListener(func() open_im_sdk_callback.OnFriendshipListener { return f.listener })
	// By default the server has nothing new.
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 1})
	f.serverBlacks()
	return f
}

func (f *relFixture) friendsResp(resp *relation.GetIncrementalFriendsResp) {
	relReply(f.api, api.GetIncrementalFriends, resp)
}

// allFriends makes the server answer full downloads and lookups with these friends.
func (f *relFixture) allFriends(friends ...*sdkws.FriendInfo) {
	relHandle(f.api, api.GetFriendList, func(req *relation.GetPaginationFriendsReq) *relation.GetPaginationFriendsResp {
		return &relation.GetPaginationFriendsResp{FriendsInfo: relPage(friends, req.Pagination)}
	})
	var ids []string
	for _, friend := range friends {
		ids = append(ids, friend.FriendUser.UserID)
	}
	relReply(f.api, api.GetFullFriendUserIDs, &relation.GetFullFriendUserIDsResp{UserIDs: ids})
	relHandle(f.api, api.GetDesignatedFriends, func(req *relation.GetDesignatedFriendsReq) *relation.GetDesignatedFriendsResp {
		var found []*sdkws.FriendInfo
		for _, id := range req.FriendUserIDs {
			for _, friend := range friends {
				if friend.FriendUser.UserID == id {
					found = append(found, friend)
				}
			}
		}
		return &relation.GetDesignatedFriendsResp{FriendsInfo: found}
	})
}

func (f *relFixture) serverBlacks(blacks ...*sdkws.BlackInfo) {
	relHandle(f.api, api.GetBlackList, func(req *relation.GetPaginationBlacksReq) *relation.GetPaginationBlacksResp {
		return &relation.GetPaginationBlacksResp{Blacks: relPage(blacks, req.Pagination)}
	})
}

func relPage[T any](all []T, p *sdkws.RequestPagination) []T {
	first := int(p.PageNumber-1) * int(p.ShowNumber)
	if first >= len(all) {
		return nil
	}
	return all[first:min(first+int(p.ShowNumber), len(all))]
}

func relFriend(id string, edit ...func(*sdkws.FriendInfo)) *sdkws.FriendInfo {
	friend := &sdkws.FriendInfo{OwnerUserID: relMe, FriendUser: &sdkws.UserInfo{UserID: id, Nickname: "nick-" + id, FaceURL: "face-" + id}}
	for _, e := range edit {
		e(friend)
	}
	return friend
}

func relBlack(id string) *sdkws.BlackInfo {
	return &sdkws.BlackInfo{OwnerUserID: relMe, Ex: "ex", BlackUserInfo: &sdkws.PublicUserInfo{UserID: id, Nickname: "nick-" + id}}
}

// seedFriends stores friends with version f1/1 as an earlier sync would have done.
func (f *relFixture) seedFriends(friends ...*sdkws.FriendInfo) {
	f.t.Helper()
	var ids []string
	for _, friend := range friends {
		f.must(f.db.InsertFriend(f.ctx, ServerFriendToLocalFriend(friend)))
		ids = append(ids, friend.FriendUser.UserID)
	}
	f.must(f.db.SetVersionSync(f.ctx, &model_struct.LocalVersionSync{Table: f.r.friendListTableName(), EntityID: relMe, VersionID: "f1", Version: 1, UIDList: ids}))
}

func (f *relFixture) seedBlacks(ids ...string) {
	f.t.Helper()
	for _, id := range ids {
		f.must(f.db.InsertBlack(f.ctx, ServerBlackToLocalBlack(relBlack(id))))
	}
}

func (f *relFixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *relFixture) equal(what string, got, want any) {
	f.t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		f.t.Fatalf("%s (-want +got)\n%s", what, diff)
	}
}

func (f *relFixture) wantCode(err error, code int) {
	f.t.Helper()
	var codeErr errs.CodeError
	if !errors.As(err, &codeErr) || codeErr.Code() != code {
		f.t.Fatalf("got error %v, want code %d", err, code)
	}
}

// events returns the callbacks since the last call, sorted because a sync has no fixed order.
func (f *relFixture) events() []string {
	f.listener.mu.Lock()
	defer f.listener.mu.Unlock()
	events := f.listener.events
	f.listener.events = nil
	sort.Strings(events)
	return events
}

// commands returns what was sent to the conversation module since the last call.
func (f *relFixture) commands() []any {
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

func (f *relFixture) wantVersion(version string, ids ...string) {
	f.t.Helper()
	lvs, err := f.db.GetVersionSync(f.ctx, f.r.friendListTableName(), relMe)
	f.must(err)
	f.equal("friend version", fmt.Sprintf("%s/%d", lvs.VersionID, lvs.Version), version)
	f.equal("friend IDs", append([]string{}, lvs.UIDList...), append([]string{}, ids...))
}

func (f *relFixture) storedFriends() []string {
	f.t.Helper()
	friends, err := f.db.GetAllFriendList(f.ctx)
	f.must(err)
	ids := relFriendIDs(friends)
	sort.Strings(ids)
	return ids
}

func (f *relFixture) storedBlacks() []string {
	f.t.Helper()
	blacks, err := f.r.GetBlackList(f.ctx)
	f.must(err)
	ids := []string{}
	for _, b := range blacks {
		ids = append(ids, b.BlockUserID)
	}
	sort.Strings(ids)
	return ids
}

// notify handles a notification that carries tips.
func (f *relFixture) notify(contentType int32, tips any) error {
	f.t.Helper()
	detail, err := json.Marshal(tips)
	f.must(err)
	content, err := json.Marshal(sdk_struct.NotificationElem{Detail: string(detail)})
	f.must(err)
	return f.r.doNotification(f.ctx, &sdkws.MsgData{ContentType: contentType, Content: content})
}

func relFriendIDs(friends []*model_struct.LocalFriend) []string {
	ids := []string{}
	for _, friend := range friends {
		ids = append(ids, friend.FriendUserID)
	}
	return ids
}

func relNameUpdates(id, name, face string) []any {
	return []any{
		common.UpdateConNode{Action: constant.UpdateConFaceUrlAndNickName, Args: common.SourceIDAndSessionType{SourceID: id, SessionType: constant.SingleChatType, FaceURL: face, Nickname: name}},
		common.UpdateMessageNode{Action: constant.UpdateMsgFaceUrlAndNickName, Args: common.UpdateMessageInfo{SessionType: constant.SingleChatType, UserID: id, FaceURL: face, Nickname: name}},
	}
}
