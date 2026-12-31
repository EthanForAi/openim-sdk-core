package open_im_sdk

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/internal/interaction"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// These tests run a whole session against a local server that plays the API and the gateway.

// fakeIM accepts every token except the ones in badTokens.
type fakeIM struct {
	t         *testing.T
	srv       *httptest.Server
	badTokens map[string]int
	requests  chan interaction.GeneralWsReq

	mu      sync.Mutex
	peer    *websocket.Conn
	logins  []map[string]any
	apiBody map[string]string // the last request of every API
	apiErr  int               // error code of every API call
}

func newFakeIM(t *testing.T) *fakeIM {
	f := &fakeIM{t: t, requests: make(chan interaction.GeneralWsReq, 1000), apiBody: map[string]string{},
		badTokens: map[string]int{"expired": errs.TokenExpiredError, "invalid": errs.TokenInvalidError}}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", f.gateway)
	mux.HandleFunc("/", f.api)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeIM) api(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	f.apiBody[r.URL.Path] = string(body)
	data := `{}`
	if r.URL.Path == "/user/get_users_info" {
		data = `{"usersInfo":[{"userID":"alice","nickname":"Alice"}]}`
	}
	_, _ = fmt.Fprintf(w, `{"errCode":%d,"errMsg":"","data":%s}`, f.apiErr, data)
}

func (f *fakeIM) gateway(w http.ResponseWriter, r *http.Request) {
	raw, _ := base64.RawURLEncoding.DecodeString(r.URL.Query().Get("v"))
	var login map[string]any
	_ = json.Unmarshal(raw, &login)
	if code := f.badTokens[fmt.Sprint(login["token"])]; code != 0 {
		_, _ = fmt.Fprintf(w, `{"errCode":%d,"errMsg":"bad token"}`, code)
		return
	}
	f.mu.Lock()
	f.logins = append(f.logins, login) // the client may be connected before Upgrade returns
	f.mu.Unlock()
	conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	f.mu.Lock()
	f.peer = conn
	f.mu.Unlock()
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var req interaction.GeneralWsReq
		if data, err = interaction.NewGzipCompressor().DeCompress(data); err == nil {
			err = interaction.NewGobEncoder().Decode(data, &req)
		}
		if err != nil {
			f.t.Error(err)
			return
		}
		f.requests <- req
		f.send(interaction.GeneralWsResp{ReqIdentifier: req.ReqIdentifier, MsgIncr: req.MsgIncr, OperationID: req.OperationID})
	}
}

// send writes a frame to the current connection.
func (f *fakeIM) send(resp interaction.GeneralWsResp) {
	data, err := interaction.NewGobEncoder().Encode(resp)
	if err == nil {
		data, err = interaction.NewGzipCompressor().Compress(data)
	}
	if err != nil {
		f.t.Error(err)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.peer.WriteMessage(websocket.BinaryMessage, data)
}

func (f *fakeIM) loginCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.logins)
}

// request waits for a websocket request of the given type and skips others.
func (f *fakeIM) request(id int) interaction.GeneralWsReq {
	f.t.Helper()
	for {
		if req := waitFor(f.t, f.requests, fmt.Sprintf("request %d", id)); req.ReqIdentifier == id {
			return req
		}
	}
}

type session struct {
	*fakeIM
	u   *UserContext
	rec *connRecorder
	dir string
}

func newSession(t *testing.T, change func(c *sdk_struct.IMConfig)) *session {
	t.Helper()
	if raceEnabled {
		t.Skip("a running session shares fields between goroutines without a lock, for example LongConnMgr.ctx and closedErr")
	}
	s := &session{fakeIM: newFakeIM(t), u: useContext(t, 0), rec: newConnRecorder(), dir: t.TempDir()}
	raw := initConfig(t, func(c *sdk_struct.IMConfig) {
		c.ApiAddr, c.WsAddr, c.DataDir = s.srv.URL, "ws"+strings.TrimPrefix(s.srv.URL, "http")+"/ws", s.dir
		if change != nil {
			change(c)
		}
	})
	equal(t, "initialized", InitSDK(s.rec, "op", raw), true)
	t.Cleanup(func() {
		if GetLoginStatus("op") == Logged {
			s.logout()
		}
		// A synchronization that is still running uses the data directory, which is removed next.
		s.waitGoroutines("(*UserContext).logoutListener(", "conversation_msg.runSyncFunctions", "conversation_msg.(*Conversation).")
	})
	return s
}

func (s *session) login(user, token string) callResult {
	s.t.Helper()
	cb := newResult()
	Login(cb, "login-op", user, token)
	return cb.wait(s.t)
}

func (s *session) logout() callResult {
	s.t.Helper()
	cb := newResult()
	Logout(cb, "logout-op")
	return cb.wait(s.t)
}

func (s *session) mustLogin(user string) {
	s.t.Helper()
	if r := s.login(user, "test-token"); !r.ok {
		s.t.Fatalf("login = %+v", r)
	}
	s.expect("connecting", "success")
}

// settle waits until the requests that follow a login are answered. An answer lost with a connection blocks all
// further requests for 10 s, see
// TestKnownIssue_LostAnswerBlocksAllLaterRequests.
func (s *session) settle() {
	s.t.Helper()
	for left := map[int]bool{constant.GetNewestSeq: true, constant.GetConvMaxReadSeq: true}; len(left) > 0; {
		delete(left, waitFor(s.t, s.requests, "the requests after the login").ReqIdentifier)
	}
	cb := newResult()
	SetAppBackgroundStatus(cb, "op", true)
	equal(s.t, "round trip", cb.wait(s.t).ok, true)
}

func (s *session) expect(want ...string) {
	s.t.Helper()
	for _, w := range want {
		equal(s.t, "connection callback", waitFor(s.t, s.rec.ch, w), w)
	}
}

func (s *session) waitStatus(want int) {
	s.t.Helper()
	for end := time.Now().Add(time.Minute); GetLoginStatus("op") != want; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			s.t.Fatalf("status = %d, want %d", GetLoginStatus("op"), want)
		}
	}
}

// waitLoggedOut waits for the end of an automatic logout. The status alone is not enough,
// see TestKnownIssue_LoggedOutStatusIsVisibleBeforeTheLogoutIsFinished.
func (s *session) waitLoggedOut() {
	s.t.Helper()
	s.waitStatus(LogoutStatus)
	s.waitGoroutines("(*UserContext).logoutListener(")
}

// waitGoroutines waits until no goroutine runs a function whose name contains one of the texts.
func (s *session) waitGoroutines(texts ...string) {
	s.t.Helper()
	for end := time.Now().Add(time.Minute); ; time.Sleep(5 * time.Millisecond) {
		running := goroutines(texts...)
		if len(running) == 0 {
			return
		}
		if time.Now().After(end) {
			s.t.Fatalf("still running:\n%s", strings.Join(running, "\n\n"))
		}
	}
}

// goroutines returns the stacks that contain one of the texts.
func goroutines(texts ...string) []string {
	buf := make([]byte, 4<<20)
	return slices.DeleteFunc(strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n"), func(stack string) bool {
		return !slices.ContainsFunc(texts, func(text string) bool { return strings.Contains(stack, text) })
	})
}

func (s *session) dbFiles() (names []string) {
	files, err := filepath.Glob(filepath.Join(s.dir, "*.db"))
	if err != nil {
		s.t.Fatal(err)
	}
	for _, f := range files {
		names = append(names, strings.TrimPrefix(filepath.Base(f), "OpenIM_"+constant.BigVersion+"_"))
	}
	slices.Sort(names)
	return names
}

func TestLogin_ConnectsAndLogoutEndsTheSession(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	equal(t, "status", GetLoginStatus("op"), Logged)
	equal(t, "local databases", s.dbFiles(), []string{"alice.db"})
	s.mu.Lock()
	equal(t, "login parameters", []any{s.logins[0]["userID"], s.logins[0]["token"], s.logins[0]["platformID"]}, []any{"alice", "test-token", 1.0})
	s.mu.Unlock()
	var in sdkws.GetMaxSeqReq
	if err := proto.Unmarshal(s.request(constant.GetNewestSeq).Data, &in); err != nil {
		t.Fatal(err)
	}
	equal(t, "messages are synchronized for", in.UserID, "alice")

	equal(t, "second login", s.login("alice", "test-token").code, sdkerrs.LoginRepeatError)
	equal(t, "login of another user", s.login("bob", "test-token").code, sdkerrs.LoginRepeatError)
	equal(t, "status after the repeated login", GetLoginStatus("op"), Logged)

	equal(t, "logout", s.logout(), callResult{ok: true, text: `""`})
	equal(t, "the server is told", s.request(constant.LogoutMsg).SendID, "alice")
	equal(t, "status", GetLoginStatus("op"), LogoutStatus)
	equal(t, "second logout", s.logout().code, sdkerrs.SDKNotLoginError)
	equal(t, "connections", s.loginCount(), 1)
	equal(t, "further callbacks", s.rec.list(), []string(nil))
}

func TestLogin_AnotherUserGetsItsOwnDatabase(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	if err := s.u.db.SetAppSDKVersion(context.Background(), &model_struct.LocalAppSDKVersion{Installed: true}); err != nil {
		t.Fatal(err)
	}
	equal(t, "synchronized user", s.request(constant.GetNewestSeq).SendID, "alice")
	equal(t, "logout", s.logout().ok, true)
	s.mustLogin("bob")
	equal(t, "local databases", s.dbFiles(), []string{"alice.db", "bob.db"})
	s.mu.Lock()
	equal(t, "user of the new connection", s.logins[1]["userID"], any("bob"))
	s.mu.Unlock()
	equal(t, "synchronized user", s.request(constant.GetNewestSeq).SendID, "bob")
}

func TestLogin_RejectedTokenNotifiesTheAppAndLogsOut(t *testing.T) {
	for _, token := range []string{"expired", "invalid"} {
		t.Run(token, func(t *testing.T) {
			s := newSession(t, nil)
			equal(t, "login itself works offline", s.login("alice", token).ok, true)
			s.expect("connecting", token)
			s.waitLoggedOut()
			s.mustLogin("alice") // with a new token, and without initializing again
			equal(t, "status", GetLoginStatus("op"), Logged)
		})
	}
}

func TestLogin_KickedOfflineNotifiesTheAppAndDoesNotReconnect(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	s.request(constant.GetNewestSeq)
	s.send(interaction.GeneralWsResp{ReqIdentifier: constant.KickOnlineMsg})
	s.expect("kicked")
	s.waitLoggedOut()
	equal(t, "connections", s.loginCount(), 1)
	cb := newResult()
	GetSelfUserInfo(cb, "op")
	equal(t, "calls after the kick", cb.wait(t).code, sdkerrs.SDKNotLoginError)
}

func TestLogin_WorksWhileTheServerIsDown(t *testing.T) {
	s := newSession(t, func(c *sdk_struct.IMConfig) { c.WsAddr = "ws://127.0.0.1:1" })
	equal(t, "login", s.login("alice", "test-token").ok, true)
	s.expect("connecting", "failed")
	equal(t, "status", GetLoginStatus("op"), Logged)
	equal(t, "local calls work", syncCall("op", s.u.Conversation().GetAtAllTag), `"AtAllTag"`)
	// A normal logout would wait up to 20 s for the server. The web version uses this operation ID to skip that.
	cb := newResult()
	Logout(cb, LogoutTips)
	equal(t, "logout", cb.wait(t).ok, true)
}

func TestLogin_FailsWithoutAUsableDatabase(t *testing.T) {
	s := newSession(t, func(c *sdk_struct.IMConfig) { c.DataDir += "/missing" })
	equal(t, "missing directory", s.login("alice", "test-token").code, sdkerrs.SdkInternalError)
	equal(t, "no user", s.login("", "test-token").code, sdkerrs.SdkInternalError)
	equal(t, "connections", s.loginCount(), 0)
	if err := os.Mkdir(s.dir+"/missing", 0o755); err != nil {
		t.Fatal(err)
	}
	s.mustLogin("alice")
}

// KNOWN ISSUE, current behavior. After a failed login the status stays "logging in", so an app that waits for the end of
// the login waits forever. Right behavior: LogoutStatus.
func TestKnownIssue_FailedLoginKeepsTheLoggingStatus(t *testing.T) {
	s := newSession(t, func(c *sdk_struct.IMConfig) { c.DataDir += "/missing" })
	equal(t, "login", s.login("alice", "test-token").ok, false)
	equal(t, "status", GetLoginStatus("op"), Logging)
}

// KNOWN ISSUE, current behavior. UserContext.loginUserID is never set. GetLoginUserID always returns an empty string, the
// background status is sent without a user, and the client configuration is requested for the user "".
// Right behavior: the ID of the logged in user in all three places.
func TestKnownIssue_LoginUserIDIsAlwaysEmpty(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	equal(t, "GetLoginUserID", GetLoginUserID(), "")
	cb := newResult()
	SetAppBackgroundStatus(cb, "op", true)
	equal(t, "result", cb.wait(t).ok, true)
	var in sdkws.SetAppBackgroundStatusReq
	if err := proto.Unmarshal(s.request(constant.SetBackgroundStatus).Data, &in); err != nil {
		t.Fatal(err)
	}
	equal(t, "user in the request", in.UserID, "")
	cb = newResult()
	GetUserClientConfig(cb, "op")
	equal(t, "client configuration", cb.wait(t).ok, true)
	s.mu.Lock()
	defer s.mu.Unlock()
	equal(t, "configuration requested for", s.apiBody["/user/get_user_client_config"], `{"userID":""}`)
}

func TestBackground_StatusIsSentAndReturningSynchronizes(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	s.request(constant.GetNewestSeq)
	for _, background := range []bool{true, false} {
		cb := newResult()
		SetAppBackgroundStatus(cb, "op", background)
		equal(t, "result", cb.wait(t).ok, true)
		var in sdkws.SetAppBackgroundStatusReq
		if err := proto.Unmarshal(s.request(constant.SetBackgroundStatus).Data, &in); err != nil {
			t.Fatal(err)
		}
		equal(t, "background", in.IsBackground, background)
		equal(t, "remembered for the next connection", s.u.longConnMgr.GetBackground(), background)
	}
	equal(t, "connections", s.loginCount(), 1)
}

func TestNetworkStatusChanged_Reconnects(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	s.settle()
	cb := newResult()
	NetworkStatusChanged(cb, "op")
	equal(t, "result", cb.wait(t).ok, true)
	s.expect("connecting", "success")
	equal(t, "connections", s.loginCount(), 2)
	equal(t, "status", GetLoginStatus("op"), Logged)
}

// A message that was being sent when the app was killed must not stay in the sending state.
func TestLogin_InterruptedMessagesAreMarkedAsFailed(t *testing.T) {
	s := newSession(t, nil)
	ctx := context.Background()
	d, err := db.NewDataBase(ctx, "alice", s.dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	const conv = "si_alice_bob"
	latest, _ := json.Marshal(sdk_struct.MsgStruct{ClientMsgID: "interrupted", Status: constant.MsgStatusSending})
	steps := []error{
		d.InsertConversation(ctx, &model_struct.LocalConversation{ConversationID: conv, LatestMsg: string(latest)}),
		d.BatchInsertMessageList(ctx, conv, []*model_struct.LocalChatLog{
			{ClientMsgID: "interrupted", Status: constant.MsgStatusSending},
			{ClientMsgID: "sent", Status: constant.MsgStatusSendSuccess}}),
		d.InsertSendingMessage(ctx, &model_struct.LocalSendingMessages{ConversationID: conv, ClientMsgID: "interrupted"}),
		d.InsertSendingMessage(ctx, &model_struct.LocalSendingMessages{ConversationID: conv, ClientMsgID: "sent"}),
		d.InsertSendingMessage(ctx, &model_struct.LocalSendingMessages{ConversationID: conv, ClientMsgID: "unknown"}),
		d.Close(ctx),
	}
	for i, err := range steps {
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	s.mustLogin("alice")
	for id, want := range map[string]int32{"interrupted": constant.MsgStatusSendFailed, "sent": constant.MsgStatusSendSuccess} {
		m, err := s.u.db.GetMessage(ctx, conv, id)
		if err != nil {
			t.Fatal(err)
		}
		equal(t, "status of "+id, m.Status, want)
	}
	c, err := s.u.db.GetConversation(ctx, conv)
	if err != nil {
		t.Fatal(err)
	}
	var last sdk_struct.MsgStruct
	if err := json.Unmarshal([]byte(c.LatestMsg), &last); err != nil {
		t.Fatal(err)
	}
	equal(t, "status in the conversation list", last.Status, int32(constant.MsgStatusSendFailed))
	left, err := s.u.db.GetAllSendingMessages(ctx)
	equal(t, "messages still marked as sending", []any{len(left), err}, []any{0, nil})
}

// KNOWN ISSUE, current behavior. The arguments of every call are logged, so the login token ends up in the log file that
// UploadLogs sends to the server. Right behavior: the token is masked, as InitSDK does for the proxy URL.
func TestKnownIssue_TokenIsWrittenToTheLog(t *testing.T) {
	s := newSession(t, func(c *sdk_struct.IMConfig) { c.LogLevel = 4 })
	equal(t, "login", s.login("alice", "secret-test-token").ok, true)
	s.expect("connecting", "success")
	files, err := filepath.Glob(filepath.Join(logDir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			continue
		}
		data, _ := io.ReadAll(f)
		_ = f.Close()
		if strings.Contains(string(data), "secret-test-token") {
			return
		}
	}
	t.Fatal("the token is not in the log, the issue is fixed")
}

// KNOWN ISSUE, current behavior. initResources sets LogoutStatus before it replaces the modules and their listeners. An
// app that logs in again as soon as it sees the status, for example after OnUserTokenExpired, gets a half built session:
// Login succeeds, but readPump panics on the missing listener and the SDK never connects.
// Right behavior: the status changes after everything is ready.
func TestKnownIssue_LoggedOutStatusIsVisibleBeforeTheLogoutIsFinished(t *testing.T) {
	if raceEnabled {
		t.Skip("the test looks at the modules while they are replaced")
	}
	u := useContext(t, Logged)
	for end := time.Now().Add(time.Minute); time.Now().Before(end); {
		u.setLoginStatus(Logged)
		old, done := u.conversation, make(chan struct{})
		go func() { defer close(done); u.InitResources() }()
		for u.getLoginStatus(context.Background()) != LogoutStatus {
		}
		stale := u.conversation == old
		<-done
		if stale {
			return
		}
	}
	t.Fatal("the modules were always replaced before the status changed, the issue is fixed")
}

// KNOWN ISSUE, current behavior. The first message of a session starts one send worker per CPU core. Nothing closes their
// queue, so they and the objects of the session stay in memory after the logout, again for every login that sends.
// Right behavior: the workers end with the session.
func TestKnownIssue_SendWorkersSurviveTheLogout(t *testing.T) {
	const worker = "conversation_msg.newMessageSender in goroutine" // the creator of the workers
	s := newSession(t, nil)
	s.mustLogin("alice")
	before := len(goroutines(worker))
	cb := newResult()
	SendMessage(cb, "op", `{}`, "", "", `{}`, false)
	equal(t, "sent without a receiver", cb.wait(t).ok, false)
	started := len(goroutines(worker)) - before
	equal(t, "logout", s.logout().ok, true)
	time.Sleep(50 * time.Millisecond)
	if left := len(goroutines(worker)) - before; started == 0 || left != started {
		t.Fatalf("started %d workers, %d left", started, left)
	}
}
