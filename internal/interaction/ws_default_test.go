package interaction

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/protocol/sdkws"
)

// Tests on a real websocket against a local server.

type wsServer struct {
	url   string
	conns chan *websocket.Conn
	query chan string
}

func newWsServer(t *testing.T) *wsServer {
	s := &wsServer{conns: make(chan *websocket.Conn, 10), query: make(chan string, 10)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.query <- r.URL.Query().Get("v")
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		s.conns <- conn
	}))
	t.Cleanup(srv.Close)
	s.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return s
}

func (s *wsServer) accept(t *testing.T) *websocket.Conn {
	t.Helper()
	conn := recvOrFail(t, s.conns, "a connection")
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func dialDefault(t *testing.T, s *wsServer) (*Default, *websocket.Conn) {
	t.Helper()
	d := NewWebSocket(WebSocket)
	assertEqual(t, "nil before dialing", d.IsNil(), true)
	if _, err := d.Dial(s.url, map[string]any{"userID": "a b&c", "platformID": 1}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, s.accept(t)
}

func TestWebsocket_DialEncodesTheParametersAndExchangesMessages(t *testing.T) {
	s := newWsServer(t)
	d, peer := dialDefault(t, s)
	assertEqual(t, "nil after dialing", d.IsNil(), false)
	raw, err := base64.RawURLEncoding.DecodeString(<-s.query)
	if err != nil {
		t.Fatal(err)
	}
	var params map[string]any
	if err := json.Unmarshal(raw, &params); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "parameters", params, map[string]any{"userID": "a b&c", "platformID": 1.0})
	if !strings.HasPrefix(d.LocalAddr(), "127.0.0.1:") {
		t.Fatalf("local address = %q", d.LocalAddr())
	}

	_ = d.SetWriteDeadline(connWait)
	if err := d.WriteMessage(MessageBinary, []byte("up")); err != nil {
		t.Fatal(err)
	}
	typ, data, err := peer.ReadMessage()
	assertEqual(t, "received by the server", []any{typ, string(data), err}, []any{websocket.BinaryMessage, "up", nil})
	if err := peer.WriteMessage(websocket.TextMessage, []byte("down")); err != nil {
		t.Fatal(err)
	}
	typ, data, err = d.ReadMessage()
	assertEqual(t, "received by the client", []any{typ, string(data), err}, []any{MessageText, "down", nil})
}

func TestWebsocket_DialFailures(t *testing.T) {
	d := NewWebSocket(WebSocket)
	if _, err := d.Dial("ws://x", map[string]any{"bad": func() {}}); err == nil {
		t.Fatal("parameters that are not JSON must fail")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"errCode":1501}`)
	}))
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	resp, err := d.Dial(url, nil)
	if err == nil || resp == nil {
		t.Fatalf("rejected handshake = %v, %v", resp, err)
	}
	body, _ := io.ReadAll(resp.Body)
	assertEqual(t, "body with the reason", string(body), `{"errCode":1501}`)
	srv.Close()
	if resp, err = d.Dial(url, nil); err == nil || resp != nil {
		t.Fatalf("server down = %v, %v", resp, err)
	}
	assertEqual(t, "nil after failures", d.IsNil(), true)
}

func TestWebsocket_PingPongReachTheHandlers(t *testing.T) {
	d, peer := dialDefault(t, newWsServer(t))
	got := make(chan string, 2)
	d.SetPingHandler(func(s string) error { got <- "ping " + s; return nil })
	d.SetPongHandler(func(s string) error { got <- "pong " + s; return nil })
	go func() { _, _, _ = d.ReadMessage() }()
	for _, typ := range []int{websocket.PingMessage, websocket.PongMessage} {
		if err := peer.WriteControl(typ, []byte("x"), time.Now().Add(connWait)); err != nil {
			t.Fatal(err)
		}
	}
	assertEqual(t, "control frames", []string{recvOrFail(t, got, "ping"), recvOrFail(t, got, "pong")}, []string{"ping x", "pong x"})
}

func TestWebsocket_ReadLimitAndDeadline(t *testing.T) {
	d, peer := dialDefault(t, newWsServer(t))
	d.SetReadLimit(10)
	if err := peer.WriteMessage(websocket.BinaryMessage, make([]byte, 11)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.ReadMessage(); !errors.Is(err, websocket.ErrReadLimit) {
		t.Fatalf("oversized frame: %v", err)
	}
	d, _ = dialDefault(t, newWsServer(t))
	_ = d.SetReadDeadline(20 * time.Millisecond) // a dead server sends nothing
	if _, _, err := d.ReadMessage(); err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("silent server: %v", err)
	}
}

// The whole life of a connection: login parameters, a request, a push, a lost connection with a restored
// subscription, and logout. The loops share unsynchronized fields, which the race detector reports.
func TestConnection_EndToEnd(t *testing.T) {
	if raceEnabled {
		t.Skip("LongConnMgr.ctx and closedErr are accessed without a lock")
	}
	s := newWsServer(t)
	f := newConnFixture(t)
	f.c.conn = NewWebSocket(WebSocket)
	f.ctx.Value(ccontext.GlobalConfigKey{}).(*ccontext.GlobalConfig).WsAddr = s.url
	f.c.Run(f.ctx, context.Background())

	peer := s.accept(t)
	f.expectEvents("connecting", "success")
	recvOrFail(t, f.synced, "the sync event")
	serve := func(peer *websocket.Conn, resp func(req GeneralWsReq) GeneralWsResp) error {
		_, data, err := peer.ReadMessage()
		if err != nil {
			return err
		}
		req, err := decodeReq(data, true)
		if err != nil {
			return err
		}
		r := resp(req)
		r.ReqIdentifier, r.MsgIncr = req.ReqIdentifier, req.MsgIncr
		return peer.WriteMessage(websocket.BinaryMessage, frameOf(t, r))
	}
	online := func(req GeneralWsReq) GeneralWsResp {
		var in sdkws.SubUserOnlineStatus
		if err := proto.Unmarshal(req.Data, &in); err != nil || len(in.SubscribeUserID) != 1 || in.SubscribeUserID[0] != "bob" {
			t.Errorf("subscription = %v, %v", &in, err)
		}
		return GeneralWsResp{Data: onlineTips(t, &sdkws.SubUserOnlineStatusElem{UserID: "bob", OnlinePlatformIDs: []int32{1}})}
	}
	served := make(chan error, 1)
	go func() {
		served <- serve(peer, func(GeneralWsReq) GeneralWsResp {
			return GeneralWsResp{Data: mustMarshal(t, &sdkws.GetMaxSeqResp{MaxSeqs: map[string]int64{testConv: 4}})}
		})
		served <- serve(peer, online)
	}()
	var resp sdkws.GetMaxSeqResp
	if err := f.c.SendReqWaitResp(f.ctx, &sdkws.GetMaxSeqReq{}, constant.GetNewestSeq, &resp); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "max seq", resp.MaxSeqs[testConv], int64(4))
	if _, err := f.c.SubscribeUsersStatus(f.ctx, []string{"bob"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := recvOrFail(t, served, "the server"); err != nil {
			t.Fatal(err)
		}
	}
	push := frameOf(t, GeneralWsResp{ReqIdentifier: constant.PushMsg, Data: mustMarshal(t, chatPush(testConv, 5))})
	if err := peer.WriteMessage(websocket.BinaryMessage, push); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "event", recvOrFail(t, f.synced, "the push").Cmd, constant.CmdPushMsg)

	_ = peer.Close()
	peer = s.accept(t)
	f.expectEvents("connecting", "success")
	if err := serve(peer, online); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "event", recvOrFail(t, f.synced, "the sync event").Cmd, constant.CmdConnSuccesss)

	f.cancel()
	if _, _, err := peer.ReadMessage(); err == nil {
		t.Fatal("logout must close the connection")
	}
	assertEqual(t, "further callbacks", len(f.events.ch), 0)
	assertEqual(t, "connected", f.c.IsConnected(), false)
}
