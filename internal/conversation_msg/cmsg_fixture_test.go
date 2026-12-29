package conversation_msg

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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/internal/group"
	"github.com/openimsdk/openim-sdk-core/v3/internal/interaction"
	"github.com/openimsdk/openim-sdk-core/v3/internal/relation"
	"github.com/openimsdk/openim-sdk-core/v3/internal/third/file"
	"github.com/openimsdk/openim-sdk-core/v3/internal/user"
	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	userpb "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/log"
)

const (
	cmsgSelf     = "u_self"
	cmsgPeer     = "u_peer"
	cmsgOther    = "u_other"
	cmsgGroupID  = "g1"
	cmsgPlatform = int32(1)
	cmsgWait     = 30 * time.Second
	cmsgSingle   = "si_u_peer_u_self"
	cmsgGroup    = "sg_g1"
	// cmsgOANotice is the content type of system notices shown as messages.
	cmsgOANotice = 1400
)

func init() {
	// Keep the default debug logger from flooding the output and slowing tests down.
	_ = log.InitLoggerFromConfig("cmsg-test", "cmsg-test", "", "", log.LevelFatal, true, false, "", 1, 24, "test", false)
}

// cmsgEvent is one listener callback.
type cmsgEvent struct {
	Name string
	Data string
}

// cmsgRecorder records every listener callback in order.
type cmsgRecorder struct {
	mu     sync.Mutex
	events []cmsgEvent
}

func (r *cmsgRecorder) add(name, data string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, cmsgEvent{Name: name, Data: data})
}

func (r *cmsgRecorder) of(name string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, e := range r.events {
		if e.Name == name {
			out = append(out, e.Data)
		}
	}
	return out
}

func (r *cmsgRecorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.events))
	for _, e := range r.events {
		out = append(out, e.Name)
	}
	return out
}

func (r *cmsgRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = nil
}

func (r *cmsgRecorder) OnSyncServerStart(b bool)         { r.add("SyncStart", fmt.Sprint(b)) }
func (r *cmsgRecorder) OnSyncServerFinish(b bool)        { r.add("SyncFinish", fmt.Sprint(b)) }
func (r *cmsgRecorder) OnSyncServerProgress(p int)       { r.add("SyncProgress", fmt.Sprint(p)) }
func (r *cmsgRecorder) OnSyncServerFailed(b bool)        { r.add("SyncFailed", fmt.Sprint(b)) }
func (r *cmsgRecorder) OnNewConversation(s string)       { r.add("NewConversation", s) }
func (r *cmsgRecorder) OnConversationChanged(s string)   { r.add("ConversationChanged", s) }
func (r *cmsgRecorder) OnRecvNewMessage(s string)        { r.add("RecvNew", s) }
func (r *cmsgRecorder) OnRecvC2CReadReceipt(s string)    { r.add("ReadReceipt", s) }
func (r *cmsgRecorder) OnNewRecvMessageRevoked(s string) { r.add("Revoked", s) }
func (r *cmsgRecorder) OnRecvOfflineNewMessage(s string) { r.add("RecvOffline", s) }
func (r *cmsgRecorder) OnMsgDeleted(s string)            { r.add("Deleted", s) }
func (r *cmsgRecorder) OnMessageModified(s string)       { r.add("Modified", s) }
func (r *cmsgRecorder) OnRecvOnlineOnlyMessage(s string) { r.add("RecvOnlineOnly", s) }
func (r *cmsgRecorder) OnRecvCustomBusinessMessage(s string) {
	r.add("Business", s)
}
func (r *cmsgRecorder) OnTotalUnreadMessageCountChanged(n int32) {
	r.add("TotalUnread", fmt.Sprint(n))
}
func (r *cmsgRecorder) OnConversationUserInputStatusChanged(s string) {
	r.add("InputStatus", s)
}

type cmsgConnListener struct{}

func (cmsgConnListener) OnConnecting()                 {}
func (cmsgConnListener) OnConnectSuccess()             {}
func (cmsgConnListener) OnConnectFailed(int32, string) {}
func (cmsgConnListener) OnKickedOffline()              {}
func (cmsgConnListener) OnUserTokenExpired()           {}
func (cmsgConnListener) OnUserTokenInvalid(string)     {}

// cmsgSendCallback records the result of one send.
type cmsgSendCallback struct {
	mu       sync.Mutex
	success  []string
	errCodes []int32
	errMsgs  []string
	progress []int
	done     chan struct{}
	once     sync.Once
}

func cmsgNewCallback() *cmsgSendCallback { return &cmsgSendCallback{done: make(chan struct{})} }

func (s *cmsgSendCallback) OnError(code int32, m string) {
	s.mu.Lock()
	s.errCodes, s.errMsgs = append(s.errCodes, code), append(s.errMsgs, m)
	s.mu.Unlock()
	s.once.Do(func() { close(s.done) })
}

func (s *cmsgSendCallback) OnSuccess(d string) {
	s.mu.Lock()
	s.success = append(s.success, d)
	s.mu.Unlock()
	s.once.Do(func() { close(s.done) })
}

func (s *cmsgSendCallback) OnProgress(p int) {
	s.mu.Lock()
	s.progress = append(s.progress, p)
	s.mu.Unlock()
}

func (s *cmsgSendCallback) wait(t testing.TB) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(cmsgWait):
		t.Fatal("send callback was not called")
	}
}

// cmsgAPIHandler receives the JSON body and returns the response data.
type cmsgAPIHandler func(body []byte) (any, error)

type cmsgCall struct {
	Route string
	Body  string
}

// cmsgAPI is a fake HTTP API server.
type cmsgAPI struct {
	srv      *httptest.Server
	mu       sync.Mutex
	handlers map[string]cmsgAPIHandler
	calls    []cmsgCall
	users    map[string]*sdkws.UserInfo
}

func newCmsgAPI(t testing.TB) *cmsgAPI {
	a := &cmsgAPI{handlers: map[string]cmsgAPIHandler{}, users: map[string]*sdkws.UserInfo{}}
	a.on("/user/get_users_info", func(body []byte) (any, error) {
		var req userpb.GetDesignateUsersReq
		_ = json.Unmarshal(body, &req)
		a.mu.Lock()
		defer a.mu.Unlock()
		resp := &userpb.GetDesignateUsersResp{}
		for _, id := range req.UserIDs {
			if u, ok := a.users[id]; ok {
				resp.UsersInfo = append(resp.UsersInfo, u)
			}
		}
		return resp, nil
	})
	a.srv = httptest.NewServer(http.HandlerFunc(a.serve))
	t.Cleanup(a.srv.Close)
	return a
}

func (a *cmsgAPI) on(route string, h cmsgAPIHandler) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[route] = h
}

func (a *cmsgAPI) fail(route string, code int, m string) {
	a.on(route, func([]byte) (any, error) { return nil, errs.NewCodeError(code, m) })
}

func (a *cmsgAPI) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	a.mu.Lock()
	a.calls = append(a.calls, cmsgCall{Route: r.URL.Path, Body: string(body)})
	h := a.handlers[r.URL.Path]
	a.mu.Unlock()
	out := map[string]any{"errCode": 0, "errMsg": "", "errDlt": ""}
	if h != nil {
		data, err := h(body)
		var ce errs.CodeError
		if errors.As(err, &ce) {
			out["errCode"], out["errMsg"] = ce.Code(), ce.Msg()
		} else if data != nil {
			out["data"] = data
		}
	}
	_ = json.NewEncoder(w).Encode(out)
}

func (a *cmsgAPI) bodies(route string) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	for _, c := range a.calls {
		if c.Route == route {
			out = append(out, c.Body)
		}
	}
	return out
}

// cmsgWSHandler answers one long connection request.
type cmsgWSHandler func(data []byte) (proto.Message, error)

type cmsgWSReq struct {
	ID   int
	Data []byte
}

// cmsgWS is a fake long connection gateway speaking the real frame format.
type cmsgWS struct {
	srv      *httptest.Server
	mu       sync.Mutex
	handlers map[int]cmsgWSHandler
	reqs     []cmsgWSReq
	arrived  chan struct{}
	conn     *websocket.Conn
	pong     chan struct{}
}

func newCmsgWS(t testing.TB) *cmsgWS {
	w := &cmsgWS{handlers: map[int]cmsgWSHandler{}, arrived: make(chan struct{}, 1024), pong: make(chan struct{}, 16)}
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	enc, comp := interaction.NewGobEncoder(), interaction.NewGzipCompressor()
	w.srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(rw, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetPongHandler(func(string) error {
			w.pong <- struct{}{}
			return nil
		})
		w.mu.Lock()
		w.conn = conn
		w.mu.Unlock()
		for {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				return
			}
			raw, err := comp.DecompressWithPool(frame)
			if err != nil {
				return
			}
			var req interaction.GeneralWsReq
			if err := enc.Decode(raw, &req); err != nil {
				return
			}
			w.mu.Lock()
			w.reqs = append(w.reqs, cmsgWSReq{ID: req.ReqIdentifier, Data: req.Data})
			h := w.handlers[req.ReqIdentifier]
			w.mu.Unlock()
			w.arrived <- struct{}{}
			resp := interaction.GeneralWsResp{ReqIdentifier: req.ReqIdentifier, MsgIncr: req.MsgIncr, OperationID: req.OperationID}
			if h != nil {
				m, err := h(req.Data)
				var ce errs.CodeError
				switch {
				case errors.As(err, &ce):
					resp.ErrCode, resp.ErrMsg = ce.Code(), ce.Msg()
				case m != nil:
					resp.Data, _ = proto.Marshal(m)
				}
			}
			out, err := enc.Encode(resp)
			if err != nil {
				return
			}
			if out, err = comp.CompressWithPool(out); err != nil {
				return
			}
			if err := conn.WriteMessage(websocket.BinaryMessage, out); err != nil {
				return
			}
		}
	}))
	t.Cleanup(func() {
		w.srv.CloseClientConnections()
		w.srv.Close()
	})
	return w
}

func (w *cmsgWS) on(id int, h cmsgWSHandler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[id] = h
}

func (w *cmsgWS) fail(id, code int, m string) {
	w.on(id, func([]byte) (proto.Message, error) { return nil, errs.NewCodeError(code, m) })
}

func (w *cmsgWS) requests(id int) [][]byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out [][]byte
	for _, r := range w.reqs {
		if r.ID == id {
			out = append(out, r.Data)
		}
	}
	return out
}

// sent decodes every message the client sent.
func (w *cmsgWS) sent(t testing.TB) []*sdkws.MsgData {
	t.Helper()
	var out []*sdkws.MsgData
	for _, b := range w.requests(constant.SendMsg) {
		m := &sdkws.MsgData{}
		if err := proto.Unmarshal(b, m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

type cmsgEnv struct {
	t      testing.TB
	ctx    context.Context
	c      *Conversation
	db     *db.DataBase
	queue  chan common.Cmd2Value
	syncCh chan common.Cmd2Value
	rec    *cmsgRecorder
	api    *cmsgAPI
	ws     *cmsgWS
	dir    string
	mgr    *interaction.LongConnMgr
	group  *group.Group
	user   *user.User
	rel    *relation.Relation
}

// cmsgEmptyDB is the content of a freshly migrated database. Copying it spares every test the
// migrations.
var cmsgEmptyDB = sync.OnceValue(func() (content []byte) {
	dir, err := os.MkdirTemp("", "cmsg")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	base, err := db.NewDataBase(context.Background(), cmsgSelf, dir, 0)
	if err != nil {
		panic(err)
	}
	if err := base.Close(context.Background()); err != nil {
		panic(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	if err != nil || len(files) != 1 {
		panic(fmt.Sprint("unexpected database files ", files, err))
	}
	if content, err = os.ReadFile(files[0]); err != nil {
		panic(err)
	}
	return content
})

// newCmsgEnv builds a Conversation over a real SQLite file and fake servers. The long
// connection stays down until connect is called.
func newCmsgEnv(t testing.TB) *cmsgEnv {
	t.Helper()
	e := &cmsgEnv{t: t, rec: &cmsgRecorder{}, api: newCmsgAPI(t), ws: newCmsgWS(t), dir: t.TempDir() + "/",
		queue: make(chan common.Cmd2Value, 1000), syncCh: make(chan common.Cmd2Value, 1000)}
	ctx, cancel := context.WithCancel(context.Background())
	ctx = ccontext.WithInfo(ctx, &ccontext.GlobalConfig{UserID: cmsgSelf, Token: "test", IMConfig: &sdk_struct.IMConfig{
		PlatformID: cmsgPlatform, ApiAddr: e.api.srv.URL, WsAddr: "ws" + strings.TrimPrefix(e.ws.srv.URL, "http"), DataDir: e.dir}})
	e.ctx = ccontext.WithOperationID(ctx, "op-"+t.Name())
	e.must(os.WriteFile(e.dir+"cmsg.db", cmsgEmptyDB(), 0o600))
	// The driver reads the options after "?". A test database needs no disk syncs, and without them
	// a busy disk does not slow the tests down. The last option takes the file name added to the path.
	base, err := db.NewDataBase(e.ctx, cmsgSelf, e.dir+"cmsg.db?_synchronous=OFF&_journal_mode=MEMORY&_unused=", 0)
	if err != nil {
		t.Fatal(err)
	}
	e.db = base
	t.Cleanup(func() {
		if e.mgr.IsConnected() {
			// Both pumps write the same unsynchronized field when the context ends. Stop only
			// while the read pump is parked in a read, which its answer to a ping proves.
			e.ws.mu.Lock()
			conn := e.ws.conn
			e.ws.mu.Unlock()
			_ = conn.WriteControl(websocket.PingMessage, []byte("stop"), time.Now().Add(cmsgWait))
			select {
			case <-e.ws.pong:
			case <-time.After(cmsgWait):
				t.Error("no answer to the ping")
			}
		}
		cancel()
		if e.mgr.IsConnected() {
			cmsgEventually(t, "the connection to close", func() bool { return !e.mgr.IsConnected() })
		}
		_ = base.Close(context.Background())
	})

	e.mgr = interaction.NewLongConnMgr(e.ctx, func(map[string][]int32) {}, e.syncCh, make(chan common.Cmd2Value, 1))
	e.mgr.SetListener(func() open_im_sdk_callback.OnConnListener { return cmsgConnListener{} })
	e.user = user.NewUser(e.queue)
	e.user.SetDataBase(base)
	e.user.SetLoginUserID(cmsgSelf)
	e.rel = relation.NewRelation(e.queue, e.user)
	e.rel.SetDataBase(base)
	e.rel.SetLoginUserID(cmsgSelf)
	e.group = group.NewGroup(e.queue)
	e.group.SetDataBase(base)
	e.group.SetLoginUserID(cmsgSelf)
	f := file.NewFile()
	f.SetDataBase(base)
	f.SetLoginUserID(cmsgSelf)

	e.c = NewConversation(e.mgr, e.syncCh, e.queue, e.rel, e.group, e.user, f)
	e.c.SetDataBase(base)
	e.c.SetLoginUserID(cmsgSelf)
	e.c.SetPlatform(cmsgPlatform)
	e.c.SetDataDir(e.dir)
	e.c.SetConversationListener(func() open_im_sdk_callback.OnConversationListener { return e.rec })
	e.c.SetMsgListener(func() open_im_sdk_callback.OnAdvancedMsgListener { return e.rec })
	e.c.SetBusinessListener(func() open_im_sdk_callback.OnCustomBusinessListener { return e.rec })

	e.must(base.InsertLoginUser(e.ctx, &model_struct.LocalUser{UserID: cmsgSelf, Nickname: "Self", FaceURL: "self.png"}))
	e.api.users[cmsgPeer] = &sdkws.UserInfo{UserID: cmsgPeer, Nickname: "Peer", FaceURL: "peer.png"}
	e.api.users[cmsgOther] = &sdkws.UserInfo{UserID: cmsgOther, Nickname: "Other", FaceURL: "other.png"}
	return e
}

func (e *cmsgEnv) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

// connect brings the long connection up and waits until it is usable.
func (e *cmsgEnv) connect() *cmsgEnv {
	e.t.Helper()
	e.mgr.Run(e.ctx, context.Background())
	select {
	case <-e.syncCh:
	case <-time.After(cmsgWait):
		e.t.Fatal("long connection was not established")
	}
	return e
}

// pump runs every event that is already queued, as the conversation goroutine does.
func (e *cmsgEnv) pump() {
	for {
		select {
		case v := <-e.queue:
			e.c.Work(v)
		default:
			return
		}
	}
}

// pumpUntil runs queued events until cond holds.
func (e *cmsgEnv) pumpUntil(what string, cond func() bool) {
	e.t.Helper()
	deadline := time.After(cmsgWait)
	for !cond() {
		select {
		case v := <-e.queue:
			e.c.Work(v)
		case <-time.After(2 * time.Millisecond):
		case <-deadline:
			e.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func cmsgEventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(cmsgWait)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func (e *cmsgEnv) sendCtx(cb open_im_sdk_callback.SendMsgCallBack) context.Context {
	return ccontext.WithSendMessageCallback(e.ctx, cb)
}

// conv returns the stored conversation and fails the test when it is missing.
func (e *cmsgEnv) conv(id string) *model_struct.LocalConversation {
	e.t.Helper()
	lc, err := e.db.GetConversation(e.ctx, id)
	if err != nil {
		e.t.Fatalf("conversation %s: %v", id, err)
	}
	return lc
}

func (e *cmsgEnv) hasConv(id string) bool {
	ok, err := e.db.ConversationIfExists(e.ctx, id)
	e.must(err)
	return ok
}

func (e *cmsgEnv) message(convID, clientMsgID string) *model_struct.LocalChatLog {
	e.t.Helper()
	m, err := e.db.GetMessage(e.ctx, convID, clientMsgID)
	if err != nil {
		e.t.Fatalf("message %s in %s: %v", clientMsgID, convID, err)
	}
	return m
}

// messages returns all stored rows ordered by time, including placeholders.
func (e *cmsgEnv) messages(convID string) []*model_struct.LocalChatLog {
	e.t.Helper()
	list, err := e.db.GetMessageList(e.ctx, convID, 10000, 0, 0, "", true)
	e.must(err)
	return list
}

func (e *cmsgEnv) latest(convID string) *sdk_struct.MsgStruct {
	e.t.Helper()
	raw := e.conv(convID).LatestMsg
	if raw == "" {
		return nil
	}
	return cmsgDecode[*sdk_struct.MsgStruct](e.t, raw)
}

func cmsgDecode[T any](t testing.TB, s string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatalf("decode %q: %v", s, err)
	}
	return v
}

// seedConv stores a visible single or group conversation.
func (e *cmsgEnv) seedConv(id string, change func(*model_struct.LocalConversation)) *model_struct.LocalConversation {
	e.t.Helper()
	lc := &model_struct.LocalConversation{ConversationID: id, LatestMsgSendTime: 1, LatestMsg: "{}"}
	if strings.HasPrefix(id, "sg_") {
		lc.ConversationType, lc.GroupID, lc.ShowName, lc.FaceURL = constant.ReadGroupChatType, strings.TrimPrefix(id, "sg_"), "Group", "group.png"
	} else if strings.HasPrefix(id, "sn_") {
		lc.ConversationType, lc.UserID, lc.ShowName = constant.NotificationChatType, cmsgPeer, "Notice"
	} else {
		lc.ConversationType, lc.UserID, lc.ShowName, lc.FaceURL = constant.SingleChatType, cmsgPeer, "Peer", "peer.png"
	}
	if change != nil {
		change(lc)
	}
	e.must(e.db.InsertConversation(e.ctx, lc))
	return lc
}

// seedGroup stores a group, its members and the version rows that mark the login user as joined.
func (e *cmsgEnv) seedGroup(groupType int32, members ...*model_struct.LocalGroupMember) {
	e.t.Helper()
	e.must(e.db.InsertGroup(e.ctx, &model_struct.LocalGroup{GroupID: cmsgGroupID, GroupName: "Group", FaceURL: "group.png",
		GroupType: groupType, MemberCount: int32(len(members))}))
	e.must(e.db.SetVersionSync(e.ctx, &model_struct.LocalVersionSync{Table: model_struct.LocalGroup{}.TableName(), EntityID: cmsgSelf,
		VersionID: "v", Version: 1, UIDList: []string{cmsgGroupID}}))
	var ids []string
	for _, m := range members {
		m.GroupID = cmsgGroupID
		ids = append(ids, m.UserID)
		e.must(e.db.InsertGroupMember(e.ctx, m))
	}
	e.must(e.db.SetVersionSync(e.ctx, &model_struct.LocalVersionSync{Table: "local_group_entities_version", EntityID: cmsgGroupID,
		VersionID: "v", Version: 1, UIDList: ids}))
}

func (e *cmsgEnv) seedStdGroup() {
	e.seedGroup(constant.WorkingGroup,
		&model_struct.LocalGroupMember{UserID: cmsgSelf, Nickname: "SelfInGroup", FaceURL: "s.png", RoleLevel: constant.GroupOrdinaryUsers},
		&model_struct.LocalGroupMember{UserID: cmsgPeer, Nickname: "PeerInGroup", FaceURL: "p.png", RoleLevel: constant.GroupOrdinaryUsers},
		&model_struct.LocalGroupMember{UserID: cmsgOther, Nickname: "OtherInGroup", FaceURL: "o.png", RoleLevel: constant.GroupOwner})
}

func (e *cmsgEnv) seedMsgs(convID string, list ...*model_struct.LocalChatLog) {
	e.t.Helper()
	e.must(e.db.BatchInsertMessageList(e.ctx, convID, list))
}

// setLatest makes the given stored message the conversation preview.
func (e *cmsgEnv) setLatest(convID string, m *model_struct.LocalChatLog) {
	e.t.Helper()
	e.must(e.db.UpdateColumnsConversation(e.ctx, convID, map[string]any{
		"latest_msg": utils.StructToJsonString(LocalChatLogToMsgStruct(m)), "latest_msg_send_time": m.SendTime}))
}

// cmsgLog builds a stored text message. Its time is seq seconds after a fixed point.
func cmsgLog(convID, from string, seq int64) *model_struct.LocalChatLog {
	m := &model_struct.LocalChatLog{ClientMsgID: fmt.Sprintf("m%d", seq), ServerMsgID: fmt.Sprintf("s%d", seq), SendID: from,
		ContentType: constant.Text, Content: fmt.Sprintf(`{"content":"text %d"}`, seq), Status: constant.MsgStatusSendSuccess,
		Seq: seq, SendTime: cmsgTime(seq), CreateTime: cmsgTime(seq), MsgFrom: constant.UserMsgType, SenderPlatformID: 2}
	if strings.HasPrefix(convID, "sg_") {
		m.SessionType, m.RecvID = constant.ReadGroupChatType, strings.TrimPrefix(convID, "sg_")
	} else {
		m.SessionType, m.RecvID = constant.SingleChatType, cmsgSelf
		if from == cmsgSelf {
			m.RecvID = cmsgPeer
		}
	}
	return m
}

func cmsgLogs(convID, from string, first, last int64) (out []*model_struct.LocalChatLog) {
	for i := first; i <= last; i++ {
		out = append(out, cmsgLog(convID, from, i))
	}
	return out
}

func cmsgTime(seq int64) int64 { return 1_700_000_000_000 + seq*1000 }

// cmsgData builds a server message with the same identity as cmsgLog.
func cmsgData(convID, from string, seq int64) *sdkws.MsgData {
	l := cmsgLog(convID, from, seq)
	m := &sdkws.MsgData{ClientMsgID: l.ClientMsgID, ServerMsgID: l.ServerMsgID, SendID: from, RecvID: l.RecvID,
		SessionType: l.SessionType, ContentType: l.ContentType, Content: []byte(l.Content), Seq: seq, SendTime: l.SendTime,
		CreateTime: l.CreateTime, MsgFrom: l.MsgFrom, SenderPlatformID: 2, SenderNickname: "N-" + from, SenderFaceURL: "F-" + from,
		Status: constant.MsgStatusSendSuccess}
	if l.SessionType == constant.ReadGroupChatType {
		m.GroupID, m.RecvID = l.RecvID, ""
	}
	return m
}

// receive runs doMsgNew for one conversation.
func (e *cmsgEnv) receive(convID string, list ...*sdkws.MsgData) {
	e.receiveAll(map[string]*sdkws.PullMsgs{convID: {Msgs: list}})
}

func (e *cmsgEnv) receiveAll(m map[string]*sdkws.PullMsgs) {
	e.c.Work(common.Cmd2Value{Cmd: constant.CmdNewMsgCome, Ctx: e.ctx, Value: sdk_struct.CmdNewMsgComeToConversation{Msgs: m}})
}

// cmsgNotice builds a notification message whose detail is the JSON of tips.
func cmsgNotice(contentType int32, tips any) *sdkws.MsgData {
	detail, _ := json.Marshal(tips)
	content, _ := json.Marshal(sdkws.NotificationElem{Detail: string(detail)})
	return &sdkws.MsgData{ContentType: contentType, Content: content, SendTime: cmsgTime(1000), SendID: cmsgPeer}
}

// notify runs the notification handler for one message.
func (e *cmsgEnv) notify(m *sdkws.MsgData) {
	e.c.Work(common.Cmd2Value{Cmd: constant.CmdNotification, Ctx: e.ctx, Value: sdk_struct.CmdNewMsgComeToConversation{
		Msgs: map[string]*sdkws.PullMsgs{"n_" + cmsgSelf: {Msgs: []*sdkws.MsgData{m}}}}})
}

// serveSeqs makes the gateway answer pull requests from a server side message list.
func (e *cmsgEnv) serveSeqs(convID string, minSeq, maxSeq int64, make func(seq int64) *sdkws.MsgData) {
	e.ws.on(constant.PullMsgBySeqList, func(data []byte) (proto.Message, error) {
		var req msg.GetSeqMessageReq
		if err := proto.Unmarshal(data, &req); err != nil {
			return nil, err
		}
		out := &sdkws.PullMsgs{}
		for _, seq := range req.Conversations[0].Seqs {
			if seq < minSeq {
				if req.Order == sdkws.PullOrder_PullOrderDesc {
					out.IsEnd, out.EndSeq = true, minSeq
				}
				continue
			}
			if seq > maxSeq {
				if req.Order == sdkws.PullOrder_PullOrderAsc {
					out.IsEnd, out.EndSeq = true, maxSeq
				}
				continue
			}
			out.Msgs = append(out.Msgs, make(seq))
		}
		return &msg.GetSeqMessageResp{Msgs: map[string]*sdkws.PullMsgs{convID: out}}, nil
	})
}

func (e *cmsgEnv) pulledSeqs() [][]int64 {
	e.t.Helper()
	var out [][]int64
	for _, b := range e.ws.requests(constant.PullMsgBySeqList) {
		var req msg.GetSeqMessageReq
		e.must(proto.Unmarshal(b, &req))
		out = append(out, req.Conversations[0].Seqs)
	}
	return out
}

func cmsgErrCode(err error) int {
	var ce errs.CodeError
	if errors.As(errs.Unwrap(err), &ce) {
		return ce.Code()
	}
	return 0
}

func cmsgEq[T comparable](t testing.TB, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}
