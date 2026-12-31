package interaction

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/mcontext"
)

type flushedBatch struct {
	ops  []string
	msgs *sdkws.PushMessages
}

type batcherFixture struct {
	t   *testing.T
	b   *MessageBatcher
	out chan flushedBatch
}

func newBatcherFixture(t *testing.T) *batcherFixture {
	f := &batcherFixture{t: t, out: make(chan flushedBatch, 100)}
	f.b = NewMessageBatcher(func(ctxs []context.Context, msgs *sdkws.PushMessages) {
		var ops []string
		for _, ctx := range ctxs {
			ops = append(ops, mcontext.GetOperationID(ctx))
		}
		f.out <- flushedBatch{ops, msgs}
	})
	t.Cleanup(f.b.Close)
	return f
}

// setLoad pretends that n messages arrived age ago.
func (f *batcherFixture) setLoad(n int, age time.Duration) {
	f.b.mutex.Lock()
	defer f.b.mutex.Unlock()
	f.b.arrivals = []arrivalRecord{{ts: time.Now().Add(-age), count: n}}
	f.b.recentTotal = n
}

func (f *batcherFixture) enqueue(op string, msgs *sdkws.PushMessages) {
	f.b.Enqueue(ccontext.WithOperationID(context.Background(), op), msgs)
}

func (f *batcherFixture) next() flushedBatch {
	f.t.Helper()
	select {
	case b := <-f.out:
		return b
	case <-time.After(3 * time.Second):
		f.t.Fatal("nothing was flushed")
		return flushedBatch{}
	}
}

func (f *batcherFixture) assertNothing() {
	f.t.Helper()
	select {
	case b := <-f.out:
		f.t.Fatalf("unexpected flush %v", b)
	default:
	}
}

func chatPush(conversationID string, seqs ...int64) *sdkws.PushMessages {
	return &sdkws.PushMessages{Msgs: map[string]*sdkws.PullMsgs{conversationID: seqMsgs(seqs...)}}
}

func notifPush(conversationID string, seqs ...int64) *sdkws.PushMessages {
	return &sdkws.PushMessages{NotificationMsgs: map[string]*sdkws.PullMsgs{conversationID: seqMsgs(seqs...)}}
}

func pushedSeqs(p map[string]*sdkws.PullMsgs) map[string][]int64 {
	res := make(map[string][]int64)
	for id, pull := range p {
		for _, m := range pull.Msgs {
			res[id] = append(res[id], m.Seq)
		}
	}
	return res
}

func TestBatcher_LowLoadIsDeliveredImmediately(t *testing.T) {
	f := newBatcherFixture(t)
	f.enqueue("op1", chatPush(testConv, 1))
	f.enqueue("op2", chatPush(testConv, 2))
	for i, op := range []string{"op1", "op2"} {
		f.b.mutex.Lock()
		timer := f.b.flushTimer
		f.b.mutex.Unlock()
		if timer != nil || len(f.out) == 0 {
			t.Fatal("a message under low load must not wait")
		}
		got := f.next()
		assertEqual(t, "operation", got.ops, []string{op})
		assertEqual(t, "seqs", pushedSeqs(got.msgs.Msgs), map[string][]int64{testConv: {int64(i + 1)}})
	}
}

func TestBatcher_LoadThreshold(t *testing.T) {
	f := newBatcherFixture(t)
	f.setLoad(lowLoadMessageLimit-2, 0)
	f.enqueue("19th", chatPush(testConv, 1))
	assertEqual(t, "19th message", f.next().ops, []string{"19th"})
	f.enqueue("20th", chatPush(testConv, 2))
	f.assertNothing()
	assertEqual(t, "20th message", f.next().ops, []string{"20th"})
}

func TestBatcher_BurstIsMergedInOrder(t *testing.T) {
	f := newBatcherFixture(t)
	f.setLoad(100, 0)
	f.enqueue("a", chatPush(testConv, 1, 2))
	f.enqueue("b", chatPush("si_other", 7))
	f.enqueue("c", notifPush(testNotif, 5))
	last := chatPush(testConv, 3)
	last.Msgs[testConv].IsEnd, last.Msgs[testConv].EndSeq = true, 3
	f.enqueue("d", last)
	f.assertNothing()

	got := f.next()
	assertEqual(t, "operations", got.ops, []string{"a", "b", "c", "d"})
	assertEqual(t, "messages", pushedSeqs(got.msgs.Msgs), map[string][]int64{testConv: {1, 2, 3}, "si_other": {7}})
	assertEqual(t, "notifications", pushedSeqs(got.msgs.NotificationMsgs), map[string][]int64{testNotif: {5}})
	assertEqual(t, "end marker", got.msgs.Msgs[testConv].EndSeq, int64(3))
	assertEqual(t, "is end", got.msgs.Msgs[testConv].IsEnd, true)
	f.assertNothing()
}

func TestBatcher_BufferedMessagesAreDeliveredBeforeNewerOnes(t *testing.T) {
	f := newBatcherFixture(t)
	f.setLoad(300, 0)
	f.enqueue("old", chatPush(testConv, 1))
	f.setLoad(300, 2*lowLoadWindow) // the burst is over
	f.enqueue("new", chatPush(testConv, 2))
	assertEqual(t, "first", f.next().ops, []string{"old"})
	assertEqual(t, "second", f.next().ops, []string{"new"})
}

func TestBatcher_MessageNeverWaitsLongerThanTheMaximumDelay(t *testing.T) {
	f := newBatcherFixture(t)
	f.setLoad(300, 0)
	f.enqueue("a", chatPush(testConv, 1))
	f.b.mutex.Lock()
	f.b.firstBuffered = time.Now().Add(-maxAggregationDelay)
	f.b.mutex.Unlock()
	f.enqueue("b", chatPush(testConv, 2))
	if len(f.out) != 1 {
		t.Fatal("a batch that waited for the maximum delay must be flushed by the next push")
	}
	assertEqual(t, "seqs", pushedSeqs(f.next().msgs.Msgs), map[string][]int64{testConv: {1, 2}})
}

func TestBatcher_DelayGrowsWithLoad(t *testing.T) {
	b := NewMessageBatcher(nil)
	for _, c := range []struct {
		recent int
		want   time.Duration
	}{
		{0, 50 * time.Millisecond}, {20, 50 * time.Millisecond}, {110, 525 * time.Millisecond},
		{200, time.Second}, {5000, time.Second},
	} {
		assertEqual(t, "delay", b.computeDelayLocked(c.recent), c.want)
	}
	assertEqual(t, "clamped low", clampDuration(1, 5, 9), time.Duration(5))
	assertEqual(t, "clamped high", clampDuration(10, 5, 9), time.Duration(9))
}

func TestBatcher_ArrivalsOutsideTheWindowAreForgotten(t *testing.T) {
	b := NewMessageBatcher(nil)
	now := time.Now()
	assertEqual(t, "first", b.recordArrivalLocked(now, 5), 5)
	assertEqual(t, "inside the window", b.recordArrivalLocked(now.Add(lowLoadWindow), 3), 8)
	assertEqual(t, "outside the window", b.recordArrivalLocked(now.Add(lowLoadWindow+1), 1), 4)
	assertEqual(t, "empty push", b.recordArrivalLocked(now.Add(lowLoadWindow+1), 0), 4)
}

func TestBatcher_EmptyPushesAreNotForwarded(t *testing.T) {
	f := newBatcherFixture(t)
	f.enqueue("nil", nil)
	f.enqueue("empty", &sdkws.PushMessages{})
	f.setLoad(300, 0)
	f.enqueue("nil", nil)
	f.b.Close()
	f.assertNothing()
}

func TestBatcher_CloseFlushesOnceAndStopsDelivery(t *testing.T) {
	f := newBatcherFixture(t)
	f.setLoad(20, 0)
	f.enqueue("a", chatPush(testConv, 1))
	f.b.Close()
	assertEqual(t, "flushed by close", f.next().ops, []string{"a"})
	f.b.Close()
	f.setLoad(0, 0)
	f.enqueue("b", chatPush(testConv, 2))
	time.Sleep(80 * time.Millisecond) // longer than the timer of the first message
	f.assertNothing()
}

func TestPushFrames_AreForwardedToTheSyncerWithMergedOperationID(t *testing.T) {
	ch := make(chan common.Cmd2Value, 5)
	c := NewLongConnMgr(context.Background(), nil, ch, nil)
	op := func(s string) context.Context { return ccontext.WithOperationID(context.Background(), s) }
	msgs := chatPush(testConv, 1)

	c.doBatch(nil, msgs)
	assertEqual(t, "forwarded without a context", len(ch), 0)

	for want, ctxs := range map[string][]context.Context{
		"one":                  {op("one")},
		"Batch_one$two":        {op("one"), op("two")},
		"Batch_one$" + "three": {op("one"), op(""), op("three")},
	} {
		c.doBatch(ctxs, msgs)
		cmd := <-ch
		assertEqual(t, "command", cmd.Cmd, constant.CmdPushMsg)
		assertEqual(t, "operation ID", mcontext.GetOperationID(cmd.Ctx), want)
		if !proto.Equal(cmd.Value.(*sdkws.PushMessages), msgs) {
			t.Fatalf("forwarded %v", cmd.Value)
		}
	}
}
