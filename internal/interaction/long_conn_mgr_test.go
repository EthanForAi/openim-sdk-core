package interaction

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// These tests drive LongConnMgr with a scripted connection. Tests on a real websocket are in ws_default_test.go.

const connWait = 3 * time.Second

type connFrame struct {
	typ  int
	data []byte
	err  error
}

// scriptedConn implements LongConn. A read blocks until a frame is queued or the connection is closed.
type scriptedConn struct {
	mu        sync.Mutex
	dials     []map[string]any
	dial      func(n int) (*http.Response, error) // n counts from 1
	write     func(typ int, data []byte) error
	writes    []connFrame
	frames    chan connFrame
	closed    chan struct{}
	closes    int
	readLimit int64
	readDL    []time.Duration
	ping      PingPongHandler
	pong      PingPongHandler
}

func newScriptedConn() *scriptedConn {
	return &scriptedConn{frames: make(chan connFrame, 20), closed: make(chan struct{})}
}

func (s *scriptedConn) Dial(_ string, req map[string]any) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dials = append(s.dials, req)
	if s.dial != nil {
		if resp, err := s.dial(len(s.dials)); err != nil {
			return resp, err
		}
	}
	s.closed = make(chan struct{})
	return nil, nil
}

func (s *scriptedConn) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closes++
	select {
	case <-s.closed:
	default:
		close(s.closed)
	}
	return nil
}

func (s *scriptedConn) WriteMessage(typ int, data []byte) error {
	s.mu.Lock()
	write := s.write
	s.mu.Unlock()
	if write != nil {
		if err := write(typ, data); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes = append(s.writes, connFrame{typ: typ, data: data})
	return nil
}

func (s *scriptedConn) ReadMessage() (int, []byte, error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	select {
	case f := <-s.frames:
		return f.typ, f.data, f.err
	case <-closed:
		return 0, nil, errors.New("use of closed connection")
	}
}

func (s *scriptedConn) SetReadDeadline(d time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readDL = append(s.readDL, d)
	return nil
}
func (s *scriptedConn) SetWriteDeadline(time.Duration) error { return nil }
func (s *scriptedConn) IsNil() bool                          { return false }
func (s *scriptedConn) LocalAddr() string                    { return "local:1" }
func (s *scriptedConn) SetReadLimit(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readLimit = n
}
func (s *scriptedConn) SetPingHandler(h PingPongHandler) { s.ping = h }
func (s *scriptedConn) SetPongHandler(h PingPongHandler) { s.pong = h }

func (s *scriptedConn) dialCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.dials)
}

type connEvents struct{ ch chan string }

func (e *connEvents) OnConnecting()     { e.ch <- "connecting" }
func (e *connEvents) OnConnectSuccess() { e.ch <- "success" }
func (e *connEvents) OnConnectFailed(code int32, _ string) {
	e.ch <- fmt.Sprintf("failed %d", code)
}
func (e *connEvents) OnKickedOffline()          { e.ch <- "kicked" }
func (e *connEvents) OnUserTokenExpired()       { e.ch <- "expired" }
func (e *connEvents) OnUserTokenInvalid(string) { e.ch <- "invalid" }

type apiErrRecorder struct {
	mu    sync.Mutex
	codes []int
}

func (a *apiErrRecorder) OnError(_ context.Context, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	code := -1
	if c, ok := errs.Unwrap(err).(errs.CodeError); ok {
		code = c.Code()
	}
	a.codes = append(a.codes, code)
}

func (a *apiErrRecorder) list() []int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.codes)
}

type instantRetry struct {
	mu            sync.Mutex
	sleeps, reset int
	onSleep       func()
}

func (r *instantRetry) GetSleepInterval() time.Duration {
	r.mu.Lock()
	r.sleeps++
	onSleep := r.onSleep
	r.onSleep = nil
	r.mu.Unlock()
	if onSleep != nil {
		onSleep()
	}
	return 0
}
func (r *instantRetry) Reset() { r.mu.Lock(); defer r.mu.Unlock(); r.reset++ }

func (r *instantRetry) counts() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return []int{r.sleeps, r.reset}
}

type connFixture struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	c      *LongConnMgr
	conn   *scriptedConn
	events *connEvents
	apiErr *apiErrRecorder
	retry  *instantRetry
	synced chan common.Cmd2Value
	online chan map[string][]int32
}

func newConnFixture(t *testing.T) *connFixture {
	t.Helper()
	f := &connFixture{
		t:      t,
		conn:   newScriptedConn(),
		events: &connEvents{ch: make(chan string, 100)},
		apiErr: &apiErrRecorder{},
		retry:  &instantRetry{},
		synced: make(chan common.Cmd2Value, 100),
		online: make(chan map[string][]int32, 100),
	}
	ctx := ccontext.WithInfo(context.Background(), &ccontext.GlobalConfig{
		UserID: testUser, Token: "test-token",
		IMConfig: &sdk_struct.IMConfig{PlatformID: 1, WsAddr: "ws://test"},
	})
	ctx = ccontext.WithApiErrCode(ccontext.WithOperationID(ctx, "test-op"), f.apiErr)
	f.ctx, f.cancel = context.WithCancel(ctx)
	f.c = NewLongConnMgr(f.ctx, func(m map[string][]int32) { f.online <- m }, f.synced, nil)
	f.c.SetListener(func() open_im_sdk_callback.OnConnListener { return f.events })
	f.c.conn = f.conn
	f.c.reconnectStrategy = f.retry
	t.Cleanup(f.cancel)
	return f
}

// connected marks the connection as established without dialing.
func (f *connFixture) connected() *connFixture {
	f.c.SetConnectionStatus(Connected)
	return f
}

func (f *connFixture) event() string {
	f.t.Helper()
	return recvOrFail(f.t, f.events.ch, "a connection callback")
}

func (f *connFixture) expectEvents(want ...string) {
	f.t.Helper()
	var got []string
	for range want {
		got = append(got, f.event())
	}
	assertEqual(f.t, "callbacks", got, want)
}

func recvOrFail[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(connWait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// startReading runs readPump and returns a channel that is closed when it ends.
func (f *connFixture) startReading(fgCtx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.c.readPump(f.ctx, fgCtx)
	}()
	f.t.Cleanup(func() {
		f.cancel()
		for { // the loop may be dialing right now, so close until it has noticed
			_ = f.conn.Close()
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
		}
	})
	return done
}

func frameOf(t *testing.T, resp GeneralWsResp) []byte {
	t.Helper()
	data, err := NewGobEncoder().Encode(resp)
	if err != nil {
		t.Fatal(err)
	}
	if data, err = NewGzipCompressor().Compress(data); err != nil {
		t.Fatal(err)
	}
	return data
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func decodeReq(data []byte, compressed bool) (req GeneralWsReq, err error) {
	if compressed {
		if data, err = NewGzipCompressor().DeCompress(data); err != nil {
			return req, err
		}
	}
	err = NewGobEncoder().Decode(data, &req)
	return req, err
}

// answer makes the scripted server reply to every request. A nil reply means no answer.
func (f *connFixture) answer(fn func(req GeneralWsReq) *GeneralWsResp) {
	f.conn.write = func(typ int, data []byte) error {
		if typ != MessageBinary {
			return nil
		}
		req, err := decodeReq(data, f.c.IsCompression)
		if err != nil {
			f.t.Error(err)
			return nil
		}
		if resp := fn(req); resp != nil {
			resp.MsgIncr, resp.ReqIdentifier, resp.OperationID = req.MsgIncr, req.ReqIdentifier, req.OperationID
			if err := f.c.handleMessage(frameOf(f.t, *resp)); err != nil {
				f.t.Error(err)
			}
		}
		return nil
	}
}

func wantCode(t *testing.T, err error, code int) {
	t.Helper()
	c, ok := errs.Unwrap(err).(errs.CodeError)
	if !ok || c.Code() != code {
		t.Fatalf("error = %v, want code %d", err, code)
	}
}

func httpResp(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

// ---- requests ----

func TestSendReqWaitResp_FillsTheRequestAndDecodesTheResponse(t *testing.T) {
	f := newConnFixture(t)
	order := &ccontext.SendOrderInfo{Lane: ccontext.SendOrderLaneText, Ordered: true, Seq: 4}
	go func() {
		m := <-f.c.send
		var in sdkws.GetMaxSeqReq
		if err := proto.Unmarshal(m.Message.Data, &in); err != nil || in.UserID != "u" {
			t.Errorf("request body = %v, %v", &in, err)
		}
		if m.Message.ReqIdentifier != constant.GetNewestSeq || m.Message.SendID != testUser ||
			m.Message.OperationID != "test-op" || m.Order != order {
			t.Errorf("request = %+v, order %v", m.Message, m.Order)
		}
		m.Resp <- &GeneralWsResp{Data: mustMarshal(t, &sdkws.GetMaxSeqResp{MaxSeqs: map[string]int64{testConv: 9}})}
	}()
	var resp sdkws.GetMaxSeqResp
	err := f.c.SendReqWaitResp(ccontext.WithSendOrderInfo(f.ctx, order), &sdkws.GetMaxSeqReq{UserID: "u"}, constant.GetNewestSeq, &resp)
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "max seqs", resp.MaxSeqs, map[string]int64{testConv: 9})
}

func TestSendReqWaitResp_Failures(t *testing.T) {
	for _, c := range []struct {
		name  string
		reply func(ch chan *GeneralWsResp, cancel context.CancelFunc)
		code  int // 0 means an error without a code
	}{
		{"server error keeps its code", func(ch chan *GeneralWsResp, _ context.CancelFunc) {
			ch <- &GeneralWsResp{ErrCode: 1303, ErrMsg: "muted"}
		}, 1303},
		{"unreadable body", func(ch chan *GeneralWsResp, _ context.CancelFunc) {
			ch <- &GeneralWsResp{Data: []byte{0xff, 0xff}}
		}, sdkerrs.ArgsError},
		{"caller gives up", func(_ chan *GeneralWsResp, cancel context.CancelFunc) { cancel() }, sdkerrs.CtxDeadlineExceededError},
		{"response channel closed", func(ch chan *GeneralWsResp, _ context.CancelFunc) { close(ch) }, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newConnFixture(t)
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			go func() { c.reply((<-f.c.send).Resp, cancel) }()
			err := f.c.SendReqWaitResp(ctx, &sdkws.GetMaxSeqReq{}, constant.GetNewestSeq, &sdkws.GetMaxSeqResp{})
			if err == nil {
				t.Fatal("want an error")
			}
			if c.code != 0 {
				wantCode(t, err, c.code)
			}
		})
	}
}

// KNOWN ISSUE, current behavior. The deadline of the caller only covers the wait for the response. While the send
// queue is full (writePump retries for up to 300 s when offline) the caller hangs, for example a logout with its
// 20 s limit. Right behavior: return ErrCtxDeadline when the context ends, also while queueing.
func TestKnownIssue_RequestIgnoresItsDeadlineWhileTheSendQueueIsFull(t *testing.T) {
	f := newConnFixture(t)
	for i := 0; i < cap(f.c.send); i++ {
		f.c.send <- Message{}
	}
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	done := make(chan error, 1)
	go func() {
		done <- f.c.SendReqWaitResp(ctx, &sdkws.GetMaxSeqReq{}, constant.GetNewestSeq, &sdkws.GetMaxSeqResp{})
	}()
	select {
	case err := <-done:
		t.Fatalf("the request returned %v, the issue is fixed", err)
	case <-time.After(80 * time.Millisecond):
	}
	<-f.c.send // room in the queue lets the request notice that it is over
	wantCode(t, recvOrFail(t, done, "the request"), sdkerrs.CtxDeadlineExceededError)
}

// KNOWN ISSUE, current behavior. Logging out closes the send channel, so a request that arrives afterwards panics.
// call_ recovers from it, but the message sending workers do not, and there the panic ends the app.
// Right behavior: return an error such as ErrLoginOut.
func TestKnownIssue_RequestAfterLogoutPanics(t *testing.T) {
	f := newConnFixture(t)
	f.cancel()
	f.c.writePump(f.ctx)
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "closed channel") {
			t.Fatalf("recovered %v, want a send on a closed channel", r)
		}
	}()
	_ = f.c.SendReqWaitResp(context.WithoutCancel(f.ctx), &sdkws.GetMaxSeqReq{}, constant.GetNewestSeq, &sdkws.GetMaxSeqResp{})
}

func (f *connFixture) request(id int) Message {
	return Message{
		Message: GeneralWsReq{ReqIdentifier: id, SendID: testUser, OperationID: "op"},
		Resp:    make(chan *GeneralWsResp, 1),
	}
}

func TestDispatch_RequestIsAnsweredOverTheConnection(t *testing.T) {
	for _, compressed := range []bool{true, false} {
		t.Run(fmt.Sprintf("compression %v", compressed), func(t *testing.T) {
			f := newConnFixture(t).connected()
			f.c.IsCompression = compressed
			var seen GeneralWsReq
			f.conn.write = func(_ int, data []byte) error {
				req, err := decodeReq(data, compressed)
				seen = req
				if err != nil {
					return err
				}
				return f.c.Syncer.NotifyResp(f.ctx, GeneralWsResp{MsgIncr: req.MsgIncr, Data: []byte("ok")})
			}
			m := f.request(constant.SendMsg)
			f.c.dispatchMessage(m)
			assertEqual(t, "response", string((<-m.Resp).Data), "ok")
			assertEqual(t, "sent request", []any{seen.ReqIdentifier, seen.SendID, seen.OperationID}, []any{constant.SendMsg, testUser, "op"})
			assertEqual(t, "requests still pending", len(f.c.Syncer.wsNotification), 0)
		})
	}
}

func TestResponses_InAnyOrderReachTheirRequests(t *testing.T) {
	f := newConnFixture(t).connected()
	a, b := f.request(constant.SendMsg).Message, f.request(constant.SendMsg).Message
	chA, err := f.c.writeBinaryMsgAndNotRetry(&a)
	if err != nil {
		t.Fatal(err)
	}
	chB, err := f.c.writeBinaryMsgAndNotRetry(&b)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []GeneralWsReq{b, a} {
		if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.SendMsg, MsgIncr: r.MsgIncr, Data: []byte(r.MsgIncr)})); err != nil {
			t.Fatal(err)
		}
	}
	assertEqual(t, "answer to a", string((<-chA).Data), a.MsgIncr)
	assertEqual(t, "answer to b", string((<-chB).Data), b.MsgIncr)
}

func TestWriteWithoutRetry_FailureLeavesNothingPending(t *testing.T) {
	f := newConnFixture(t)
	m := f.request(constant.SendMsg).Message
	_, err := f.c.writeBinaryMsgAndNotRetry(&m)
	wantCode(t, err, sdkerrs.NetworkError)
	assertEqual(t, "requests still pending", len(f.c.Syncer.wsNotification), 0)
	assertEqual(t, "writes", len(f.conn.writes), 0)
}

func TestDispatch_MaxSeqRequestFailsAtOnceWhileDisconnected(t *testing.T) {
	f := newConnFixture(t)
	m := f.request(constant.GetNewestSeq)
	f.c.dispatchMessage(m)
	resp := <-m.Resp
	assertEqual(t, "error code", resp.ErrCode, sdkerrs.NetworkError)
	assertEqual(t, "requests still pending", len(f.c.Syncer.wsNotification), 0)
}

// The retry interval of one second is a constant.
func TestDispatch_MessageSentWhileOfflineGoesOutAfterReconnect(t *testing.T) {
	t.Parallel()
	f := newConnFixture(t)
	f.answer(func(GeneralWsReq) *GeneralWsResp { return &GeneralWsResp{Data: []byte("stored")} })
	time.AfterFunc(20*time.Millisecond, func() { f.connected() })
	m := f.request(constant.SendMsg)
	f.c.dispatchMessage(m)
	assertEqual(t, "response", string((<-m.Resp).Data), "stored")
	assertEqual(t, "writes", len(f.conn.writes), 1)
}

func TestDispatch_BrokenConnectionIsClosedAndTheRequestRetried(t *testing.T) {
	t.Parallel()
	f := newConnFixture(t).connected()
	f.conn.write = func(int, []byte) error {
		assertEqual(t, "status before the failure", f.c.GetConnectionStatus(), Connected)
		time.AfterFunc(20*time.Millisecond, func() {
			f.conn.mu.Lock()
			f.conn.write = nil
			f.conn.mu.Unlock()
			f.connected()
		})
		return errors.New("broken pipe")
	}
	m := f.request(constant.SendMsg).Message
	if _, _, err := f.c.writeBinaryMsgAndRetry(&m); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "closes, writes", []int{f.conn.closes, len(f.conn.writes)}, []int{1, 1})
}

// Requests are sent one after another, so a request whose answer is lost must not hold up the others.
func TestDispatch_LostConnectionEndsTheWaitForTheAnswer(t *testing.T) {
	f := newConnFixture(t).connected()
	written := make(chan GeneralWsReq, 2)
	f.conn.write = func(_ int, data []byte) error {
		req, err := decodeReq(data, true)
		written <- req
		return err
	}
	done := make(chan struct{})
	go func() { defer close(done); f.c.writePump(f.ctx) }()
	first, second := f.request(constant.PullMsgByRange), f.request(constant.SendMsg)
	f.c.send <- first
	f.c.send <- second
	recvOrFail(t, written, "the first request")
	_ = f.c.close() // the connection is gone, and its answer with it
	f.connected()   // reconnected
	assertEqual(t, "answer to the first request", recvOrFail(t, first.Resp, "the first answer").ErrCode, sdkerrs.NetworkTimeoutError)
	req := recvOrFail(t, written, "the second request")
	if err := f.c.Syncer.NotifyResp(f.ctx, GeneralWsResp{MsgIncr: req.MsgIncr, Data: []byte("stored")}); err != nil {
		t.Error(err)
	}
	assertEqual(t, "answer to the second request", string(recvOrFail(t, second.Resp, "the second answer").Data), "stored")
	f.cancel()
	recvOrFail(t, done, "the end of the write loop")
}

// The server may have stored the message before the connection was lost. The sender looks for it in the local database
// after the timeout, so it must not be told before the reconnected session had a chance to synchronize.
func TestDispatch_SenderOfALostMessageWaitsWithoutBlockingOthers(t *testing.T) {
	f := newConnFixture(t).connected()
	written := make(chan GeneralWsReq, 2)
	f.conn.write = func(_ int, data []byte) error {
		req, err := decodeReq(data, true)
		written <- req
		return err
	}
	done := make(chan struct{})
	go func() { defer close(done); f.c.writePump(f.ctx) }()
	message, sync := f.request(constant.SendMsg), f.request(constant.GetNewestSeq)
	f.c.send <- message
	recvOrFail(t, written, "the message")
	_ = f.c.close()
	f.connected()
	f.c.send <- sync
	assertEqual(t, "next request", recvOrFail(t, written, "the sync request").ReqIdentifier, constant.GetNewestSeq)
	time.Sleep(50 * time.Millisecond)
	assertEqual(t, "answers to the message", len(message.Resp), 0)
	_ = f.c.close()
	f.cancel()
	recvOrFail(t, done, "the end of the write loop")
}

// ---- ordered sending ----

type laneFixture struct {
	*connFixture
	text, media *laneState
	sent        []string
}

func newLaneFixture(t *testing.T) *laneFixture {
	f := &laneFixture{connFixture: newConnFixture(t).connected(),
		text: newLaneState(ccontext.SendOrderLaneText), media: newLaneState(ccontext.SendOrderLaneMedia)}
	f.answer(func(req GeneralWsReq) *GeneralWsResp {
		f.sent = append(f.sent, req.OperationID)
		return &GeneralWsResp{}
	})
	t.Cleanup(func() { f.text.stopTimer(); f.media.stopTimer() })
	return f
}

func (f *laneFixture) submit(name string, order *ccontext.SendOrderInfo) {
	m := f.request(constant.SendMsg)
	m.Message.OperationID, m.Order = name, order
	f.c.processIncomingMessage(f.text, f.media, m)
}

func inLane(lane ccontext.SendOrderLane, seq int64) *ccontext.SendOrderInfo {
	return &ccontext.SendOrderInfo{Lane: lane, Ordered: true, Seq: seq}
}

func TestSendOrder_MessagesOfALaneLeaveInOrder(t *testing.T) {
	f := newLaneFixture(t)
	f.submit("t3", inLane(ccontext.SendOrderLaneText, 3))
	f.submit("t2", inLane(ccontext.SendOrderLaneText, 2))
	assertEqual(t, "sent before the first message", len(f.sent), 0)
	assertEqual(t, "waiting for the gap", f.text.active, true)
	f.submit("t1", inLane(ccontext.SendOrderLaneText, 1))
	assertEqual(t, "sent", f.sent, []string{"t1", "t2", "t3"})
	assertEqual(t, "still waiting", f.text.active, false)
	f.submit("t4", inLane(ccontext.SendOrderLaneText, 4))
	f.submit("late", inLane(ccontext.SendOrderLaneText, 2)) // already given up on
	assertEqual(t, "sent", f.sent, []string{"t1", "t2", "t3", "t4", "late"})
}

func TestSendOrder_OnlyTheSameLaneWaits(t *testing.T) {
	f := newLaneFixture(t)
	f.submit("t2", inLane(ccontext.SendOrderLaneText, 2))
	f.submit("m1", inLane(ccontext.SendOrderLaneMedia, 1))
	f.submit("big file", &ccontext.SendOrderInfo{Lane: ccontext.SendOrderLaneMedia, Seq: 9})
	f.submit("no order", nil)
	f.submit("unknown lane", inLane(99, 5))
	assertEqual(t, "sent", f.sent, []string{"m1", "big file", "no order", "unknown lane"})
}

func TestSendOrder_MissingMessageIsSkippedAfterTheTimeout(t *testing.T) {
	f := newLaneFixture(t)
	f.submit("t4", inLane(ccontext.SendOrderLaneText, 4))
	f.submit("t5", inLane(ccontext.SendOrderLaneText, 5))
	f.submit("t8", inLane(ccontext.SendOrderLaneText, 8))
	f.c.handleLaneTimeout(f.text)
	assertEqual(t, "sent after the first timeout", f.sent, []string{"t4", "t5"})
	assertEqual(t, "waiting for the second gap", f.text.active, true)
	f.c.handleLaneTimeout(f.text)
	assertEqual(t, "sent after the second timeout", f.sent, []string{"t4", "t5", "t8"})
	assertEqual(t, "still waiting", f.text.active, false)
	f.submit("t9", inLane(ccontext.SendOrderLaneText, 9))
	assertEqual(t, "next message", f.sent[3:], []string{"t9"})
	f.c.handleLaneTimeout(nil)
	f.c.handleLaneTimeout(f.media) // an empty lane must not loop
}

func TestSendOrder_SkippedNumberDoesNotHoldTheLane(t *testing.T) {
	f := newLaneFixture(t)
	f.submit("t2", inLane(ccontext.SendOrderLaneText, 2))
	f.c.SkipSendOrder(f.ctx, inLane(ccontext.SendOrderLaneText, 1))
	f.c.processIncomingMessage(f.text, f.media, recvOrFail(t, f.c.send, "the skip"))
	assertEqual(t, "sent", f.sent, []string{"t2"})
	assertEqual(t, "still waiting", f.text.active, false)
	f.submit("t3", inLane(ccontext.SendOrderLaneText, 3))
	assertEqual(t, "sent", f.sent, []string{"t2", "t3"})
	ended, cancel := context.WithCancel(f.ctx)
	cancel()
	f.c.SkipSendOrder(ended, inLane(ccontext.SendOrderLaneText, 4)) // must not block after the logout
	assertEqual(t, "queued", len(f.c.send), 0)
}

// ---- incoming frames ----

func TestHandleMessage_AnswersReachTheRequestForEveryRequestType(t *testing.T) {
	for _, id := range []int{constant.GetNewestSeq, constant.PullMsgByRange, constant.PullMsgBySeqList, constant.GetConvMaxReadSeq,
		constant.PullConvLastMessage, constant.SendMsg, constant.SendSignalMsg, constant.SetBackgroundStatus} {
		f := newConnFixture(t)
		incr, ch := f.c.Syncer.AddCh(testUser)
		if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: id, MsgIncr: incr, ErrCode: 7})); err != nil {
			t.Fatalf("request type %d: %v", id, err)
		}
		if len(ch) != 1 {
			t.Fatalf("request type %d got no answer", id)
		}
		assertEqual(t, "error code", (<-ch).ErrCode, 7)
	}
}

func TestHandleMessage_AnswerNobodyWaitsForIsIgnored(t *testing.T) {
	f := newConnFixture(t).connected()
	incr, _ := f.c.Syncer.AddCh(testUser)
	f.c.Syncer.DelCh(incr) // the request timed out
	for _, id := range []string{incr, "never sent"} {
		if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.SendMsg, MsgIncr: id})); err != nil {
			t.Fatalf("a late answer must not end the connection: %v", err)
		}
	}
	assertEqual(t, "connected", f.c.IsConnected(), true)
}

func TestHandleMessage_PushGoesToTheSyncer(t *testing.T) {
	f := newConnFixture(t)
	push := &sdkws.PushMessages{Msgs: chatPush(testConv, 3).Msgs, NotificationMsgs: notifPush(testNotif, 4).NotificationMsgs}
	if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.PushMsg, OperationID: "push-op", Data: mustMarshal(t, push)})); err != nil {
		t.Fatal(err)
	}
	cmd := recvOrFail(t, f.synced, "the push")
	assertEqual(t, "command", cmd.Cmd, constant.CmdPushMsg)
	assertEqual(t, "operation ID", cmd.Ctx.Value("operationID"), any("push-op"))
	if got := cmd.Value.(*sdkws.PushMessages); !proto.Equal(got, push) {
		t.Fatalf("push = %v, want %v", got, push)
	}

	if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.PushMsg, Data: []byte{0xff}})); err != nil {
		t.Fatalf("one unreadable push must not end the connection: %v", err)
	}
	assertEqual(t, "pushes", len(f.synced), 0)
}

func TestHandleMessage_LogoutAnswerEndsReading(t *testing.T) {
	f := newConnFixture(t)
	incr, ch := f.c.Syncer.AddCh(testUser)
	f.c.mb.arrivals, f.c.mb.recentTotal = []arrivalRecord{{time.Now(), 300}}, 300
	f.c.mb.Enqueue(f.ctx, chatPush(testConv, 1))
	err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.LogoutMsg, MsgIncr: incr}))
	wantCode(t, err, sdkerrs.LoginOutError)
	assertEqual(t, "answers", len(ch), 1)
	assertEqual(t, "buffered push flushed", len(f.synced), 1)
}

func TestHandleMessage_KickedOfflineIsReportedAsTokenKicked(t *testing.T) {
	f := newConnFixture(t)
	err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.KickOnlineMsg}))
	wantCode(t, err, errs.TokenKickedError)
	assertEqual(t, "reported codes", f.apiErr.list(), []int{errs.TokenKickedError})
	f.c.mb.Enqueue(f.ctx, chatPush(testConv, 1))
	assertEqual(t, "pushes after the kick", len(f.synced), 0)
}

func TestHandleMessage_BrokenFrames(t *testing.T) {
	f := newConnFixture(t)
	gz, _ := NewGzipCompressor().Compress([]byte("not gob"))
	wantCode(t, f.c.handleMessage([]byte("not gzip")), sdkerrs.MsgDeCompressionError)
	wantCode(t, f.c.handleMessage(gz), sdkerrs.MsgDecodeBinaryWsError)
	if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: 9999})); err != nil {
		t.Fatalf("a request type of a newer server must be skipped: %v", err)
	}
	f.c.IsCompression = false
	wantCode(t, f.c.handleMessage([]byte("not gob")), sdkerrs.MsgDecodeBinaryWsError)
}

// ---- connecting ----

func TestConnect_SendsTheLoginParametersAndReportsSuccess(t *testing.T) {
	f := newConnFixture(t)
	f.c.SetBackground(true)
	num := 0
	again, err := f.c.reConn(f.ctx, &num)
	if !again || err != nil {
		t.Fatalf("reConn = %v, %v", again, err)
	}
	f.expectEvents("connecting", "success")
	assertEqual(t, "status", f.c.GetConnectionStatus(), Connected)
	assertEqual(t, "parameters", f.conn.dials[0], map[string]any{
		"userID": testUser, "token": "test-token", "platformID": int32(1), "operationID": "test-op",
		"background": true, "groupNotificationPrune": true, "compression": "gzip"})
	assertEqual(t, "sync event", recvOrFail(t, f.synced, "the sync event").Cmd, constant.CmdConnSuccesss)
	assertEqual(t, "backoff resets, connections", []int{f.retry.reset, num}, []int{1, 1})
	if f.conn.ping == nil || f.conn.pong == nil {
		t.Fatal("no handlers for ping and pong")
	}

	if again, err = f.c.reConn(f.ctx, &num); !again || err != nil {
		t.Fatalf("reConn while connected = %v, %v", again, err)
	}
	assertEqual(t, "dials, callbacks, sync events", []int{f.conn.dialCount(), len(f.events.ch), len(f.synced)}, []int{1, 0, 0})
}

func TestConnect_WithoutCompressionDoesNotAskForIt(t *testing.T) {
	f := newConnFixture(t)
	f.c.IsCompression = false
	if _, err := f.c.reConn(f.ctx, new(int)); err != nil {
		t.Fatal(err)
	}
	if v, ok := f.conn.dials[0]["compression"]; ok {
		t.Fatalf("compression = %v", v)
	}
	assertEqual(t, "background", f.conn.dials[0]["background"], any(false))
}

func TestConnect_NetworkFailureIsReportedAndRetried(t *testing.T) {
	f := newConnFixture(t)
	f.conn.dial = func(int) (*http.Response, error) { return nil, errors.New("connection refused") }
	again, err := f.c.reConn(f.ctx, new(int))
	if !again || err == nil {
		t.Fatalf("reConn = %v, %v, want a retry", again, err)
	}
	f.expectEvents("connecting", fmt.Sprintf("failed %d", sdkerrs.NetworkError))
	assertEqual(t, "status", f.c.GetConnectionStatus(), Closed)
	assertEqual(t, "sync events, resets, token errors", []int{len(f.synced), f.retry.reset, len(f.apiErr.list())}, []int{0, 0, 0})
}

func TestConnect_TokenErrorsStopReconnecting(t *testing.T) {
	for name, code := range map[string]int{
		"expired": errs.TokenExpiredError, "invalid": errs.TokenInvalidError, "malformed": errs.TokenMalformedError,
		"not valid yet": errs.TokenNotValidYetError, "unknown": errs.TokenUnknownError,
		"not exist": errs.TokenNotExistError, "kicked": errs.TokenKickedError,
	} {
		t.Run(name, func(t *testing.T) {
			f := newConnFixture(t)
			f.conn.dial = func(int) (*http.Response, error) {
				return httpResp(200, fmt.Sprintf(`{"errCode":%d,"errMsg":"bad token","errDlt":"d"}`, code)), errors.New("bad handshake")
			}
			again, err := f.c.reConn(f.ctx, new(int))
			assertEqual(t, "retry", again, false)
			wantCode(t, err, code)
			assertEqual(t, "reported codes", f.apiErr.list(), []int{code})
			assertEqual(t, "status", f.c.GetConnectionStatus(), Closed)
			f.expectEvents("connecting")
			assertEqual(t, "further callbacks", len(f.events.ch), 0) // the token callbacks report it
		})
	}
}

func TestConnect_OtherServerErrorsAreRetried(t *testing.T) {
	for name, body := range map[string]string{"too many connections": `{"errCode":1602,"errMsg":"limit"}`, "proxy page": "<html>502</html>", "empty": ""} {
		t.Run(name, func(t *testing.T) {
			f := newConnFixture(t)
			f.conn.dial = func(int) (*http.Response, error) { return httpResp(502, body), errors.New("bad handshake") }
			again, err := f.c.reConn(f.ctx, new(int))
			if !again || err == nil {
				t.Fatalf("reConn = %v, %v, want a retry", again, err)
			}
			assertEqual(t, "status", f.c.GetConnectionStatus(), Closed)
		})
	}
}

func TestConnect_RejectedHandshakeIsReportedToTheApp(t *testing.T) {
	for body, code := range map[string]int{
		`{"errCode":1602,"errMsg":"limit"}`: 1602, "<html>502</html>": sdkerrs.NetworkError, "": sdkerrs.NetworkError, "{}": sdkerrs.NetworkError,
	} {
		t.Run(body, func(t *testing.T) {
			f := newConnFixture(t)
			f.conn.dial = func(int) (*http.Response, error) { return httpResp(200, body), errors.New("bad handshake") }
			if again, err := f.c.reConn(f.ctx, new(int)); !again || err == nil {
				t.Fatalf("reConn = %v, %v, want a retry", again, err)
			}
			f.expectEvents("connecting", fmt.Sprintf("failed %d", code))
			assertEqual(t, "further callbacks", len(f.events.ch), 0)
		})
	}
}

func TestConnect_RestoresSubscriptionsBeforeReportingSuccess(t *testing.T) {
	f := newConnFixture(t)
	f.c.sub.getUserOnline([]string{"bob"})
	f.c.sub.onConnClosed(nil)
	f.conn.write = func(_ int, data []byte) error {
		assertEqual(t, "callbacks before the subscription", len(f.events.ch), 1)
		req, err := decodeReq(data, true)
		if err != nil {
			t.Error(err)
		}
		assertEqual(t, "request type", req.ReqIdentifier, constant.WsSubUserOnlineStatus)
		var sub sdkws.SubUserOnlineStatus
		if err := proto.Unmarshal(req.Data, &sub); err != nil {
			t.Error(err)
		}
		assertEqual(t, "subscribed", sub.SubscribeUserID, []string{"bob"})
		return nil
	}
	if _, err := f.c.reConn(f.ctx, new(int)); err != nil {
		t.Fatal(err)
	}
	f.expectEvents("connecting", "success")
	assertEqual(t, "writes", len(f.conn.writes), 1)
}

func TestConnect_FailedSubscriptionCountsAsFailedConnection(t *testing.T) {
	f := newConnFixture(t)
	f.c.sub.getUserOnline([]string{"bob"})
	f.conn.write = func(int, []byte) error { return errors.New("broken pipe") }
	again, err := f.c.reConn(f.ctx, new(int))
	if !again || err == nil {
		t.Fatalf("reConn = %v, %v, want a retry", again, err)
	}
	f.expectEvents("connecting", fmt.Sprintf("failed %d", sdkerrs.NetworkError))
	assertEqual(t, "status", f.c.GetConnectionStatus(), Closed)
	assertEqual(t, "closes, sync events", []int{f.conn.closes, len(f.synced)}, []int{1, 0})
}

// ---- read loop ----

func TestReadLoop_ReconnectsAfterFailuresAndLostConnections(t *testing.T) {
	f := newConnFixture(t)
	f.conn.dial = func(n int) (*http.Response, error) {
		if n <= 3 {
			return nil, errors.New("connection refused")
		}
		return nil, nil
	}
	_, wait, _, _ := f.c.sub.getUserOnline([]string{"bob"})
	f.startReading(context.Background())
	failed := fmt.Sprintf("failed %d", sdkerrs.NetworkError)
	f.expectEvents("connecting", failed, "connecting", failed, "connecting", failed, "connecting", "success")
	assertEqual(t, "sync event", recvOrFail(t, f.synced, "sync").Cmd, constant.CmdConnSuccesss)
	assertEqual(t, "waits, resets", f.retry.counts(), []int{3, 1})

	f.conn.frames <- connFrame{err: errors.New("connection reset by peer")}
	f.expectEvents("connecting", "success")
	recvOrFail(t, wait["bob"].Done(), "the end of the pending online query")
	if _, err := wait["bob"].Result(); err == nil {
		t.Fatal("an online query must fail when the connection is lost")
	}
	assertEqual(t, "dials", f.conn.dialCount(), 5)
	assertEqual(t, "sync event", recvOrFail(t, f.synced, "sync").Cmd, constant.CmdConnSuccesss)
	f.conn.mu.Lock()
	defer f.conn.mu.Unlock()
	assertEqual(t, "read limit", f.conn.readLimit, int64(1024*1024))
}

func TestReadLoop_StopsWithoutReconnecting(t *testing.T) {
	kick := GeneralWsResp{ReqIdentifier: constant.KickOnlineMsg}
	for name, c := range map[string]struct {
		dial    func(int) (*http.Response, error)
		frame   *connFrame
		stopped func(error) bool
	}{
		"token expired": {dial: func(int) (*http.Response, error) {
			return httpResp(200, `{"errCode":1501}`), errors.New("bad handshake")
		}, stopped: func(err error) bool { return errs.ErrTokenExpired.Is(err) }},
		"kicked offline": {frame: &connFrame{typ: MessageBinary, data: frameOf(t, kick)}, stopped: func(err error) bool { return errs.ErrTokenKicked.Is(err) }},
		"text frame":     {frame: &connFrame{typ: MessageText}, stopped: func(err error) bool { return errors.Is(err, ErrNotSupportMessageProtocol) }},
		"close frame":    {frame: &connFrame{typ: CloseMessage}, stopped: func(err error) bool { return errors.Is(err, ErrClientClosed) }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newConnFixture(t)
			f.conn.dial = c.dial
			if c.frame != nil {
				f.conn.frames <- *c.frame
			}
			recvOrFail(t, f.startReading(context.Background()), "the end of the read loop")
			if !c.stopped(f.c.closedErr) {
				t.Fatalf("reason = %v", f.c.closedErr)
			}
			assertEqual(t, "dials", f.conn.dialCount(), 1)
			assertEqual(t, "status", f.c.GetConnectionStatus(), Closed)
		})
	}
}

func TestReadLoop_UnknownFrameTypeIsSkipped(t *testing.T) {
	f := newConnFixture(t)
	f.startReading(context.Background())
	f.conn.frames <- connFrame{typ: 77}
	f.conn.frames <- connFrame{typ: MessageBinary, data: frameOf(t, GeneralWsResp{ReqIdentifier: constant.PushMsg, Data: mustMarshal(t, chatPush(testConv, 1))})}
	assertEqual(t, "first event", recvOrFail(t, f.synced, "sync").Cmd, constant.CmdConnSuccesss)
	assertEqual(t, "second event", recvOrFail(t, f.synced, "push").Cmd, constant.CmdPushMsg)
}

// A newer server may send a request type this SDK version does not know.
func TestReadLoop_GoesOnAfterAnUnexpectedFrame(t *testing.T) {
	push := frameOf(t, GeneralWsResp{ReqIdentifier: constant.PushMsg, Data: mustMarshal(t, chatPush(testConv, 1))})
	t.Run("unknown type is skipped", func(t *testing.T) {
		f := newConnFixture(t)
		f.startReading(context.Background())
		f.conn.frames <- connFrame{typ: MessageBinary, data: frameOf(t, GeneralWsResp{ReqIdentifier: 3001})}
		f.conn.frames <- connFrame{typ: MessageBinary, data: push}
		f.expectEvents("connecting", "success")
		assertEqual(t, "sync event", recvOrFail(t, f.synced, "sync").Cmd, constant.CmdConnSuccesss)
		assertEqual(t, "push", recvOrFail(t, f.synced, "push").Cmd, constant.CmdPushMsg)
		assertEqual(t, "dials", f.conn.dialCount(), 1)
	})
	t.Run("broken frame reconnects", func(t *testing.T) {
		f := newConnFixture(t)
		_, wait, _, _ := f.c.sub.getUserOnline([]string{"bob"})
		f.startReading(context.Background())
		f.conn.frames <- connFrame{typ: MessageBinary, data: []byte("garbage")}
		f.expectEvents("connecting", "success", "connecting", "success")
		assertEqual(t, "sync event", recvOrFail(t, f.synced, "sync").Cmd, constant.CmdConnSuccesss)
		assertEqual(t, "sync event", recvOrFail(t, f.synced, "sync").Cmd, constant.CmdConnSuccesss)
		f.conn.frames <- connFrame{typ: MessageBinary, data: push}
		assertEqual(t, "push", recvOrFail(t, f.synced, "push").Cmd, constant.CmdPushMsg)
		assertEqual(t, "dials, closes", []int{f.conn.dialCount(), f.conn.closes}, []int{2, 1})
		assertEqual(t, "waits", f.retry.counts()[0], 1) // no reconnect loop without a pause
		recvOrFail(t, wait["bob"].Done(), "the end of the pending online query")
	})
}

func TestReadLoop_LogoutEndsIt(t *testing.T) {
	f := newConnFixture(t)
	done := f.startReading(context.Background())
	f.expectEvents("connecting", "success")
	recvOrFail(t, f.synced, "sync") // the connection is complete
	f.cancel()
	_ = f.c.close()
	recvOrFail(t, done, "the end of the read loop")
	assertEqual(t, "dials", f.conn.dialCount(), 1)
	if !errors.Is(f.c.closedErr, context.Canceled) {
		t.Fatalf("reason = %v", f.c.closedErr)
	}
}

func TestNetworkChange_ClosesTheConnectionAndReconnects(t *testing.T) {
	f := newConnFixture(t)
	f.startReading(context.Background())
	f.expectEvents("connecting", "success")
	recvOrFail(t, f.synced, "sync") // the connection is complete
	f.c.Close(f.ctx)
	f.expectEvents("connecting", "success")
	assertEqual(t, "dials", f.conn.dialCount(), 2)
}

func TestClose_OnlyActsOnAnOpenConnection(t *testing.T) {
	for status, closes := range map[int]int{DefaultNotConnect: 0, Closed: 0, Connecting: 0, Connected: 1} {
		f := newConnFixture(t)
		f.c.SetConnectionStatus(status)
		f.c.Close(f.ctx)
		f.c.Close(f.ctx)
		assertEqual(t, fmt.Sprintf("closes in status %d", status), f.conn.closes, closes)
		assertEqual(t, "connected", f.c.IsConnected(), false)
	}
}

func TestBackground_StopsReadingUntilTheAppReturns(t *testing.T) {
	f := newConnFixture(t)
	fgCtx, toBackground := context.WithCancelCause(context.Background())
	done := f.startReading(fgCtx)
	f.expectEvents("connecting", "success")
	recvOrFail(t, f.synced, "sync") // the connection is complete
	reason := errors.New("app in background")
	toBackground(reason)
	_ = f.c.close()
	recvOrFail(t, done, "the end of the read loop")
	assertEqual(t, "reason", f.c.closedErr, reason)
	assertEqual(t, "dials in background", f.conn.dialCount(), 1)

	f.startReading(context.Background())
	f.expectEvents("connecting", "success")
	assertEqual(t, "dials after returning", f.conn.dialCount(), 2)
}

// The app goes to the background and returns while the old read loop waits for its next attempt.
func TestReadLoop_StaleLoopLeavesTheNewConnectionAlone(t *testing.T) {
	f := newConnFixture(t)
	f.conn.dial = func(n int) (*http.Response, error) {
		if n == 1 {
			return nil, errors.New("connection refused")
		}
		return nil, nil
	}
	fgCtx, toBackground := context.WithCancel(context.Background())
	f.retry.onSleep = func() {
		toBackground()
		// The app is back before the wait is over. This is what the new loop does first.
		if _, err := f.c.reConn(f.ctx, new(int)); err != nil {
			t.Error(err)
		}
		assertEqual(t, "connected", f.c.IsConnected(), true)
	}
	recvOrFail(t, f.startReading(fgCtx), "the end of the old read loop")
	assertEqual(t, "dials", f.conn.dialCount(), 2)
	assertEqual(t, "connected after the old loop ended", f.c.IsConnected(), true)
}

type slowRetry struct{ waiting chan struct{} }

func (r slowRetry) GetSleepInterval() time.Duration { close(r.waiting); return time.Hour }
func (r slowRetry) Reset()                          {}

func TestReadLoop_WaitForTheNextAttemptCanBeInterrupted(t *testing.T) {
	for _, name := range []string{"logout", "background"} {
		t.Run(name, func(t *testing.T) {
			f := newConnFixture(t)
			f.conn.dial = func(int) (*http.Response, error) { return nil, errors.New("connection refused") }
			retry := slowRetry{waiting: make(chan struct{})}
			f.c.reconnectStrategy = retry
			fgCtx, toBackground := context.WithCancel(context.Background())
			defer toBackground()
			done := f.startReading(fgCtx)
			recvOrFail(t, retry.waiting, "the wait")
			if name == "logout" {
				f.cancel()
			} else {
				toBackground()
			}
			recvOrFail(t, done, "the end of the read loop")
		})
	}
}

// ---- write loop, heartbeat ----

func TestWriteLoop_SendsQueuedRequestsAndClosesOnLogout(t *testing.T) {
	f := newConnFixture(t).connected()
	f.answer(func(GeneralWsReq) *GeneralWsResp { return &GeneralWsResp{} })
	done := make(chan struct{})
	go func() { defer close(done); f.c.writePump(f.ctx) }()
	m := f.request(constant.SendMsg)
	f.c.send <- m
	recvOrFail(t, m.Resp, "the response")
	f.cancel()
	recvOrFail(t, done, "the end of the write loop")
	assertEqual(t, "status", f.c.GetConnectionStatus(), Closed)
	assertEqual(t, "closes", f.conn.closes, 1)
}

func TestWriteLoop_ClosedQueueSendsACloseFrame(t *testing.T) {
	f := newConnFixture(t).connected()
	close(f.c.send)
	f.c.writePump(f.ctx) // closing the queue twice panics, the loop recovers
	assertEqual(t, "frames", []int{len(f.conn.writes), f.conn.writes[0].typ}, []int{1, CloseMessage})
	assertEqual(t, "reason", f.c.closedErr, ErrChanClosed)
}

func TestHeartbeat_PingOnlyWhileConnected(t *testing.T) {
	f := newConnFixture(t)
	f.c.sendPingMessage(f.ctx)
	assertEqual(t, "pings while disconnected", len(f.conn.writes), 0)
	f.connected()
	f.c.sendPingMessage(f.ctx)
	assertEqual(t, "frame type", f.conn.writes[0].typ, PingMessage)
	if len(f.conn.writes[0].data) == 0 {
		t.Fatal("a ping carries an operation ID")
	}
	f.conn.write = func(int, []byte) error { return errors.New("broken pipe") }
	f.c.sendPingMessage(f.ctx)
	assertEqual(t, "pings", len(f.conn.writes), 1)
	f.conn.write = nil
	f.c.sendPingMessage(f.ctx) // the write lock was released after the failure
	assertEqual(t, "pings", len(f.conn.writes), 2)
	if pingPeriod >= pongWait {
		t.Fatal("pings must be more frequent than the read deadline")
	}
}

func TestHeartbeat_EndsOnLogoutAndInBackground(t *testing.T) {
	for _, name := range []string{"logout", "background"} {
		t.Run(name, func(t *testing.T) {
			f := newConnFixture(t)
			fgCtx, toBackground := context.WithCancel(context.Background())
			defer toBackground()
			done := make(chan struct{})
			go func() { defer close(done); f.c.heartbeat(f.ctx, fgCtx) }()
			if name == "logout" {
				f.cancel()
			} else {
				toBackground()
			}
			recvOrFail(t, done, "the end of the heartbeat")
		})
	}
}

func TestPingAndPong_ExtendTheReadDeadline(t *testing.T) {
	f := newConnFixture(t).connected()
	if err := f.c.pingHandler("x"); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "answer to a ping", f.conn.writes[0].typ, PongMessage)
	if err := f.c.pongHandler("x"); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "answers", len(f.conn.writes), 1)
	assertEqual(t, "read deadlines", f.conn.readDL, []time.Duration{pongWait, pongWait})
}

func TestBackgroundFlag(t *testing.T) {
	f := newConnFixture(t)
	assertEqual(t, "initially", f.c.GetBackground(), false)
	f.c.SetBackground(true)
	assertEqual(t, "after leaving", f.c.GetBackground(), true)
}

// ---- online status ----

func onlineTips(t *testing.T, elems ...*sdkws.SubUserOnlineStatusElem) []byte {
	return mustMarshal(t, &sdkws.SubUserOnlineStatusTips{Subscribers: elems})
}

func TestSubscribe_QueriesTheServerOnceAndThenUsesTheCache(t *testing.T) {
	f := newConnFixture(t).connected()
	var subs []*sdkws.SubUserOnlineStatus
	f.answer(func(req GeneralWsReq) *GeneralWsResp {
		var in sdkws.SubUserOnlineStatus
		if err := proto.Unmarshal(req.Data, &in); err != nil {
			t.Error(err)
		}
		subs = append(subs, &in)
		var elems []*sdkws.SubUserOnlineStatusElem
		for _, id := range in.SubscribeUserID {
			e := &sdkws.SubUserOnlineStatusElem{UserID: id}
			if id == "bob" {
				e.OnlinePlatformIDs = []int32{2, 5}
			}
			elems = append(elems, e)
		}
		return &GeneralWsResp{Data: onlineTips(t, elems...)}
	})
	for i := 0; i < 2; i++ {
		got, err := f.c.SubscribeUsersStatus(f.ctx, []string{"bob", "carol", "bob"})
		if err != nil || len(got) != 2 {
			t.Fatalf("statuses = %v, %v", got, err)
		}
		for _, s := range got {
			want := []any{int32(constant.Offline), 0}
			if s.UserID == "bob" {
				want = []any{int32(constant.Online), 2}
			}
			assertEqual(t, s.UserID, []any{s.Status, len(s.PlatformIDs)}, want)
		}
	}
	assertEqual(t, "requests", len(subs), 1)
	assertEqual(t, "callback", recvOrFail(t, f.online, "online change"), map[string][]int32{"bob": {2, 5}})

	if err := f.c.UnsubscribeUsersStatus(f.ctx, []string{"bob"}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "requests after unsubscribing", len(subs), 1)
	if _, err := f.c.SubscribeUsersStatus(f.ctx, []string{"dave"}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "next request", [][]string{subs[1].SubscribeUserID, subs[1].UnsubscribeUserID}, [][]string{{"dave"}, {"bob"}})
}

func TestSubscribe_EmptyListsDoNothing(t *testing.T) {
	f := newConnFixture(t) // not connected, a request would fail
	got, err := f.c.SubscribeUsersStatus(f.ctx, nil)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %v, %v, want an empty list", got, err)
	}
	if err := f.c.UnsubscribeUsersStatus(f.ctx, nil); err != nil {
		t.Fatal(err)
	}
}

func TestSubscribe_FailedRequestCanBeRepeated(t *testing.T) {
	f := newConnFixture(t)
	_, err := f.c.SubscribeUsersStatus(f.ctx, []string{"bob"})
	wantCode(t, err, sdkerrs.NetworkError)
	f.connected()
	f.answer(func(GeneralWsReq) *GeneralWsResp {
		return &GeneralWsResp{Data: onlineTips(t, &sdkws.SubUserOnlineStatusElem{UserID: "bob", OnlinePlatformIDs: []int32{1}})}
	})
	got, err := f.c.SubscribeUsersStatus(f.ctx, []string{"bob"})
	if err != nil || len(got) != 1 || got[0].Status != constant.Online {
		t.Fatalf("second attempt = %v, %v", got, err)
	}
}

func TestSubscribe_WaitEndsWithTheCallerOrAnUnsubscribe(t *testing.T) {
	f := newConnFixture(t).connected()
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	if _, err := f.c.GetUserOnlinePlatformIDs(ctx, []string{"bob"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	time.AfterFunc(10*time.Millisecond, func() { _ = f.c.UnsubscribeUsersStatus(f.ctx, []string{"carol"}) })
	if _, err := f.c.GetUserOnlinePlatformIDs(f.ctx, []string{"carol"}); err == nil {
		t.Fatal("the query must end when the user is unsubscribed")
	}
}

func TestSubscribe_RejectedRequestFailsAtOnceAndIsSentAgain(t *testing.T) {
	f := newConnFixture(t).connected()
	requests := 0
	f.answer(func(req GeneralWsReq) *GeneralWsResp {
		requests++
		var in sdkws.SubUserOnlineStatus
		if err := proto.Unmarshal(req.Data, &in); err != nil {
			t.Error(err)
		}
		if requests == 2 || requests == 3 {
			return &GeneralWsResp{ErrCode: 500, ErrMsg: "redis is down"}
		}
		return &GeneralWsResp{Data: onlineTips(t, &sdkws.SubUserOnlineStatusElem{UserID: in.SubscribeUserID[0], OnlinePlatformIDs: []int32{1}})}
	})
	if _, err := f.c.GetUserOnlinePlatformIDs(f.ctx, []string{"known"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		_, err := f.c.GetUserOnlinePlatformIDs(f.ctx, []string{"bob"})
		wantCode(t, err, 500)
	}
	got, err := f.c.GetUserOnlinePlatformIDs(f.ctx, []string{"bob", "known"}) // the known status survives the errors
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "statuses", got, map[string][]int32{"bob": {1}, "known": {1}})
	assertEqual(t, "requests", requests, 4)
}

func TestOnlinePush_OnlyChangesAreReported(t *testing.T) {
	f := newConnFixture(t)
	f.c.sub.getUserOnline([]string{"bob"})
	push := func(id string, platforms ...int32) {
		t.Helper()
		if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.WsSubUserOnlineStatus,
			Data: onlineTips(t, &sdkws.SubUserOnlineStatusElem{UserID: id, OnlinePlatformIDs: platforms})})); err != nil {
			t.Fatal(err)
		}
	}
	push("bob", 1)
	push("bob", 1)
	push("stranger", 1)
	push("bob")
	var got []map[string][]int32
	for len(f.online) > 0 {
		got = append(got, <-f.online)
	}
	assertEqual(t, "changes", got, []map[string][]int32{{"bob": {1}}, {"bob": {}}})
	// A user we did not ask for is unsubscribed together with the next request.
	_, _, _, unsub := f.c.sub.getUserOnline([]string{"new"})
	assertEqual(t, "unsubscribed", unsub, []string{"stranger"})

	if err := f.c.handleMessage(frameOf(t, GeneralWsResp{ReqIdentifier: constant.WsSubUserOnlineStatus, Data: []byte{0xff}})); err != nil {
		t.Fatalf("an unreadable status must not end the connection: %v", err)
	}
	f.c.callbackUserOnlineChange(nil)
	assertEqual(t, "callbacks", len(f.online), 0)
}

func TestSubscription_LateFailureDoesNotTouchANewerQuery(t *testing.T) {
	s := newSubscription()
	_, first, _, _ := s.getUserOnline([]string{"bob"})
	_, joined, again, _ := s.getUserOnline([]string{"bob"})
	assertEqual(t, "a second caller joins the running query", []any{len(again), joined["bob"].first}, []any{0, false})
	s.writeFailed(joined, errors.New("x")) // only the caller that sent the request may end it
	select {
	case <-first["bob"].Done():
		t.Fatal("the running query was ended by a caller that only joined it")
	default:
	}
	s.unsubscribe([]string{"bob"})
	_, newer, _, _ := s.getUserOnline([]string{"bob"})
	s.writeFailed(first, errors.New("late"))
	select {
	case <-newer["bob"].Done():
		t.Fatal("the newer query was ended by the failure of the old one")
	default:
	}
	s.writeFailed(nil, errors.New("x"))
	if s.setUserState(nil) != nil {
		t.Fatal("no change expected")
	}
}

func TestLoginParameters_AreValidJSON(t *testing.T) {
	f := newConnFixture(t)
	if _, err := f.c.reConn(f.ctx, new(int)); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(f.conn.dials[0])
	if err != nil || !bytes.Contains(data, []byte(`"platformID":1`)) {
		t.Fatalf("parameters = %s, %v", data, err)
	}
}
