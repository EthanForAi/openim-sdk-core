package interaction

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/protocol/sdkws"
)

// The read, write and heartbeat loops and the callers from outside share the state of the connection. These tests have
// little to assert, the race detector reports unguarded access.

// Logout ends all loops at the same moment, and each of them notes the reason.
func TestConnectionRace_AllLoopsEndTogether(t *testing.T) {
	for range 50 {
		f := newConnFixture(t)
		fgCtx, toBackground := context.WithCancelCause(f.ctx)
		f.c.Run(f.ctx, fgCtx)
		f.expectEvents("connecting", "success")
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); f.cancel() }()
		go func() { defer wg.Done(); toBackground(errors.New("background")) }()
		go func() { defer wg.Done(); f.c.Close(f.ctx) }()
		wg.Wait()
		recvOrFail(t, f.c.done, "the end of the write loop")
	}
}

// The connection is lost again and again while requests are sent, pushes arrive and the app changes its state.
func TestConnectionRace_ReconnectsDuringUse(t *testing.T) {
	f := newConnFixture(t)
	f.events.ch = make(chan string, 10000)
	f.conn.frames = make(chan connFrame, 10000)
	f.conn.write = func(typ int, data []byte) error { // a server that answers at once
		if typ != MessageBinary {
			return nil
		}
		req, err := decodeReq(data, true)
		if err != nil {
			return err
		}
		f.conn.frames <- connFrame{typ: MessageBinary, data: frameOf(t, GeneralWsResp{
			ReqIdentifier: req.ReqIdentifier, MsgIncr: req.MsgIncr, Data: mustMarshal(t, &sdkws.GetMaxSeqResp{})})}
		return nil
	}
	fgCtx, toBackground := context.WithCancelCause(f.ctx)
	f.c.Run(f.ctx, fgCtx)
	f.expectEvents("connecting", "success")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	loop := func(fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					fn()
				}
			}
		}()
	}
	loop(func() { f.c.Close(f.ctx); time.Sleep(time.Millisecond) })
	loop(func() {
		ctx, cancel := context.WithTimeout(f.ctx, 2*time.Millisecond)
		defer cancel()
		_ = f.c.SendReqWaitResp(ctx, &sdkws.GetMaxSeqReq{}, constant.GetNewestSeq, &sdkws.GetMaxSeqResp{})
	})
	loop(func() { f.c.sendPingMessage(f.ctx); time.Sleep(time.Millisecond) })
	loop(func() {
		f.conn.frames <- connFrame{typ: MessageBinary, data: frameOf(t, GeneralWsResp{
			ReqIdentifier: constant.PushMsg, Data: mustMarshal(t, chatPush(testConv, 5))})}
		time.Sleep(time.Millisecond)
	})
	loop(func() {
		select {
		case <-f.synced:
		case <-stop:
		}
	})
	time.Sleep(500 * time.Millisecond)
	toBackground(errors.New("background"))
	f.c.ResumeForegroundTasks(f.ctx, f.ctx)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	// The connection still works. This also waits for the requests in the queue, which the write loop would otherwise
	// keep retrying after the logout.
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	if err := f.c.SendReqWaitResp(ctx, &sdkws.GetMaxSeqReq{}, constant.SendMsg, &sdkws.GetMaxSeqResp{}); err != nil {
		t.Fatal(err)
	}
	f.cancel()
	recvOrFail(t, f.c.done, "the end of the write loop")
	if f.conn.dialCount() < 10 {
		t.Fatalf("%d connections, the test needs many", f.conn.dialCount())
	}
}

// The heartbeat reads the address of the connection while the read loop replaces it.
func TestConnectionRace_AddressDuringDial(t *testing.T) {
	s := newWsServer(t)
	d, _ := dialDefault(t, s)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 5 {
			if _, err := d.Dial(s.url, nil); err != nil {
				t.Error(err)
				return
			}
			s.accept(t)
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
			_ = d.LocalAddr()
		}
	}
}

// Close detaches the handler while pushes still arrive.
func TestConnectionRace_BatcherClosesDuringPushes(t *testing.T) {
	for range 50 {
		pushed := make(chan struct{}, 20)
		b := NewMessageBatcher(func([]context.Context, *sdkws.PushMessages) { pushed <- struct{}{} })
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range cap(pushed) {
				b.Enqueue(context.Background(), chatPush(testConv, 1))
			}
		}()
		recvOrFail(t, pushed, "the first push")
		b.Close()
		recvOrFail(t, done, "the end of the pushes")
	}
}
