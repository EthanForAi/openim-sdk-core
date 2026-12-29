package common

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
)

func TestDispatch_CommandsAndValues(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "ctx")
	newMsg := sdk_struct.CmdNewMsgComeToConversation{Msgs: map[string]*sdkws.PullMsgs{"si_a": {}}}
	reinstall := sdk_struct.CmdMsgSyncInReinstall{Msgs: newMsg.Msgs, Total: 3}
	push := &sdkws.PushMessages{}
	con := UpdateConNode{ConID: "si_a", Action: 2}
	upd := UpdateMessageNode{Action: 1}
	for _, c := range []struct {
		cmd   string
		value any
		send  func(ch chan Cmd2Value) error
	}{
		{"custom", 5, func(ch chan Cmd2Value) error { return DispatchCmd(ctx, "custom", 5, ch) }},
		{constant.CmdUpdateConversation, con, func(ch chan Cmd2Value) error { return DispatchUpdateConversation(ctx, con, ch) }},
		{constant.CmdUpdateMessage, upd, func(ch chan Cmd2Value) error { return DispatchUpdateMessage(ctx, upd, ch) }},
		{constant.CmdNewMsgCome, newMsg, func(ch chan Cmd2Value) error { return DispatchNewMessage(ctx, newMsg, ch) }},
		{constant.CmdMsgSyncInReinstall, reinstall, func(ch chan Cmd2Value) error { return DispatchMsgSyncInReinstall(ctx, reinstall, ch) }},
		{constant.CmdNotification, newMsg, func(ch chan Cmd2Value) error { DispatchNotification(ctx, newMsg, ch); return nil }},
		{constant.CmdSyncFlag, sdk_struct.CmdNewMsgComeToConversation{SyncFlag: constant.MsgSyncEnd}, func(ch chan Cmd2Value) error {
			DispatchSyncFlag(ctx, constant.MsgSyncEnd, ch)
			return nil
		}},
		{constant.CmdSyncData, nil, func(ch chan Cmd2Value) error { DispatchSyncData(ctx, ch); return nil }},
		{constant.CmdPushMsg, push, func(ch chan Cmd2Value) error { return DispatchPushMsg(ctx, push, ch) }},
		{constant.CmdLogOut, nil, func(ch chan Cmd2Value) error { return DispatchLogout(ctx, ch) }},
		{constant.CmdConnSuccesss, nil, func(ch chan Cmd2Value) error { return DispatchConnected(ctx, ch) }},
		{constant.CmdWakeUpDataSync, nil, func(ch chan Cmd2Value) error { return DispatchWakeUp(ctx, ch) }},
		{constant.CmdIMMessageSync, []string{"si_a"}, func(ch chan Cmd2Value) error { return DispatchIMSync(ctx, []string{"si_a"}, ch) }},
	} {
		t.Run(c.cmd, func(t *testing.T) {
			ch := make(chan Cmd2Value, 1)
			if err := c.send(ch); err != nil {
				t.Fatal(err)
			}
			got := <-ch
			if got.Cmd != c.cmd || !reflect.DeepEqual(got.Value, c.value) || got.Ctx.Value(key{}) != "ctx" {
				t.Fatalf("command = %+v", got)
			}
			if got.Caller == "" {
				t.Fatal("the caller is missing")
			}
		})
	}
}

func TestDispatch_FullQueueTimesOut(t *testing.T) {
	ch := make(chan Cmd2Value, 1)
	v := Cmd2Value{Cmd: "x", Ctx: context.Background(), Caller: "me"}
	if err := sendCmdToChan(ch, v, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := sendCmdToChan(ch, v, 10*time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Fatalf("error = %v, want %v", err, ErrTimeout)
	}
	if got := <-ch; got.Caller != "me" || len(ch) != 0 {
		t.Fatalf("queue content %+v and %d more", got, len(ch))
	}
}

func TestDispatch_WaitsUntilThereIsRoom(t *testing.T) {
	ch := make(chan Cmd2Value)
	res := make(chan error, 1)
	go func() { res <- DispatchCmd(context.Background(), "late", nil, ch) }()
	if got := <-ch; got.Cmd != "late" {
		t.Fatalf("command = %q", got.Cmd)
	}
	if err := <-res; err != nil {
		t.Fatal(err)
	}
}

func TestGetCaller(t *testing.T) {
	if got := GetCaller(1); !strings.Contains(got, "common.TestGetCaller:") {
		t.Fatalf("caller = %q", got)
	}
	if got := GetCaller(1000); got != "runtime.caller.failed" {
		t.Fatalf("caller = %q", got)
	}
}

type recordingWorker struct {
	ch   chan Cmd2Value
	seen chan string
}

func (w *recordingWorker) GetCh() chan Cmd2Value { return w.ch }
func (w *recordingWorker) Work(c Cmd2Value) {
	if c.Cmd == "panic" {
		panic("bad command")
	}
	w.seen <- c.Cmd
}

func runWorker(ctx context.Context) (*recordingWorker, chan struct{}) {
	w := &recordingWorker{ch: make(chan Cmd2Value, 10), seen: make(chan string, 10)}
	done := make(chan struct{})
	go func() { defer close(done); DoListener(ctx, w) }()
	return w, done
}

func waitFor[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

func TestDoListener_HandlesCommandsInOrderUntilLogout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	w, done := runWorker(ctx)
	for _, c := range []string{"a", "b", "c"} {
		w.ch <- Cmd2Value{Cmd: c, Ctx: ctx}
	}
	if got := []string{waitFor(t, w.seen), waitFor(t, w.seen), waitFor(t, w.seen)}; !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("handled %v", got)
	}
	cancel()
	waitFor(t, done)
}

// KNOWN ISSUE, current behavior. A panic while handling one command ends the listener. All later messages, conversation
// changes and notifications stay in the queue until the app logs in again, without any callback.
// Right behavior: drop the bad command and continue with the next one.
func TestKnownIssue_PanicInOneCommandStopsTheListener(t *testing.T) {
	w, done := runWorker(context.Background())
	w.ch <- Cmd2Value{Cmd: "panic", Ctx: context.Background()}
	waitFor(t, done)
	w.ch <- Cmd2Value{Cmd: "next", Ctx: context.Background()}
	if len(w.ch) != 1 || len(w.seen) != 0 {
		t.Fatalf("%d queued, %d handled", len(w.ch), len(w.seen))
	}
}
