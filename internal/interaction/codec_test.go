package interaction

import (
	"bytes"
	"context"
	"crypto/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
)

func TestGobEncoder_RequestAndResponseRoundTrip(t *testing.T) {
	enc := NewGobEncoder()

	req := GeneralWsReq{ReqIdentifier: 1003, Token: "tk", SendID: "alice", OperationID: "op", MsgIncr: "alice_1", Data: []byte{0, 1, 0xff}}
	data, err := enc.Encode(req)
	if err != nil {
		t.Fatal(err)
	}
	var gotReq GeneralWsReq
	if err := enc.Decode(data, &gotReq); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "request", gotReq, req)

	resp := GeneralWsResp{ReqIdentifier: 1003, ErrCode: 1301, ErrMsg: "blocked", MsgIncr: "alice_1", OperationID: "op", Data: []byte("x")}
	if data, err = enc.Encode(resp); err != nil {
		t.Fatal(err)
	}
	var gotResp GeneralWsResp
	if err := enc.Decode(data, &gotResp); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "response", gotResp, resp)
}

func TestGobEncoder_BrokenInputIsAnError(t *testing.T) {
	enc := NewGobEncoder()
	valid, err := enc.Encode(GeneralWsResp{ReqIdentifier: 1, MsgIncr: "a"})
	if err != nil {
		t.Fatal(err)
	}
	for name, in := range map[string][]byte{
		"empty": nil, "text": []byte("not gob"), "truncated": valid[:len(valid)-3],
	} {
		t.Run(name, func(t *testing.T) {
			if err := enc.Decode(in, &GeneralWsResp{}); err == nil {
				t.Fatal("broken input was decoded without an error")
			}
		})
	}
	if _, err := enc.Encode(func() {}); err == nil {
		t.Fatal("a function must not be encodable")
	}
}

func TestGzip_PooledAndPlainVariantsAreCompatible(t *testing.T) {
	c := NewGzipCompressor()
	random := make([]byte, 300*1024)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	inputs := map[string][]byte{"empty": {}, "one byte": {7}, "repetitive": bytes.Repeat([]byte("abc"), 5000), "random": random}
	compress := map[string]func([]byte) ([]byte, error){"plain": c.Compress, "pool": c.CompressWithPool}
	decompress := map[string]func([]byte) ([]byte, error){"plain": c.DeCompress, "pool": c.DecompressWithPool}
	for name, in := range inputs {
		for cn, cf := range compress {
			for dn, df := range decompress {
				t.Run(name+"/"+cn+" to "+dn, func(t *testing.T) {
					packed, err := cf(in)
					if err != nil {
						t.Fatal(err)
					}
					out, err := df(packed)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(out, in) {
						t.Fatalf("got %d bytes, want %d", len(out), len(in))
					}
				})
			}
		}
	}
}

func TestGzip_BrokenInputIsAnErrorAndDoesNotPoisonThePool(t *testing.T) {
	c := NewGzipCompressor()
	valid, err := c.CompressWithPool([]byte("hello hello hello"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		for name, in := range map[string][]byte{"empty": nil, "text": []byte("not gzip"), "truncated": valid[:len(valid)-6]} {
			if _, err := c.DecompressWithPool(in); err == nil {
				t.Fatalf("%s: pooled reader accepted broken input", name)
			}
			if _, err := c.DeCompress(in); err == nil {
				t.Fatalf("%s: plain reader accepted broken input", name)
			}
		}
		out, err := c.DecompressWithPool(valid)
		if err != nil || string(out) != "hello hello hello" {
			t.Fatalf("after broken input: %q, %v", out, err)
		}
	}
}

func TestGzip_ConcurrentUseDoesNotMixMessages(t *testing.T) {
	c := NewGzipCompressor()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(b byte) {
			defer wg.Done()
			in := bytes.Repeat([]byte{b}, 1000+int(b))
			for j := 0; j < 30; j++ {
				packed, err := c.CompressWithPool(in)
				if err != nil {
					t.Error(err)
					return
				}
				if out, err := c.DecompressWithPool(packed); err != nil || !bytes.Equal(out, in) {
					t.Errorf("message %d was corrupted, err %v", b, err)
					return
				}
			}
		}(byte(i))
	}
	wg.Wait()
}

func TestReconnectBackoff_GrowsWrapsAndResets(t *testing.T) {
	rs := NewExponentialRetry()
	var got []time.Duration
	for i := 0; i < 6; i++ {
		got = append(got, rs.GetSleepInterval()/time.Second)
	}
	assertEqual(t, "intervals in seconds", got, []time.Duration{1, 2, 4, 8, 16, 1})
	rs.GetSleepInterval()
	rs.Reset()
	assertEqual(t, "interval after a successful connection", rs.GetSleepInterval(), time.Second)
}

func TestConnContext_OnlyExposesRemoteAddr(t *testing.T) {
	ctx := newContext("127.0.0.1:5000")
	assertEqual(t, "remote addr", ctx.Value(constant.RemoteAddr), any("127.0.0.1:5000"))
	assertEqual(t, "other key", ctx.Value("other"), any(""))
	if _, ok := ctx.Deadline(); ok || ctx.Done() != nil || ctx.Err() != nil {
		t.Fatal("a connection context never expires")
	}
}

func TestPendingRequests_ResponseReachesOnlyItsRequest(t *testing.T) {
	p := NewWsRespAsyn()
	idA, chA := p.AddCh("alice")
	idB, chB := p.AddCh("alice")
	if idA == idB || !strings.HasPrefix(idA, "alice_") {
		t.Fatalf("request IDs %q and %q must differ and start with the user", idA, idB)
	}
	if err := p.NotifyResp(context.Background(), GeneralWsResp{MsgIncr: idB, OperationID: "b"}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "response for b", (<-chB).OperationID, "b")
	assertEqual(t, "responses for a", len(chA), 0)
}

func TestPendingRequests_UnknownAndLateResponsesAreRejected(t *testing.T) {
	p := NewWsRespAsyn()
	if err := p.NotifyResp(context.Background(), GeneralWsResp{MsgIncr: "never sent"}); err == nil {
		t.Fatal("a response to an unknown request must be reported")
	}
	id, ch := p.AddCh("alice")
	p.DelCh(id)
	p.DelCh(id) // the second removal must not close the channel again
	if err := p.NotifyResp(context.Background(), GeneralWsResp{MsgIncr: id}); err == nil {
		t.Fatal("a response after the request ended must be reported")
	}
	if _, open := <-ch; open {
		t.Fatal("nothing may be delivered to an ended request")
	}
	if p.GetCh(id) != nil {
		t.Fatal("the ended request is still registered")
	}
}

func TestPendingRequests_ExplicitID(t *testing.T) {
	p := NewWsRespAsyn()
	old := p.AddChByIncr("id")
	cur := p.AddChByIncr("id")
	if err := p.NotifyResp(context.Background(), GeneralWsResp{MsgIncr: "id"}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "old, new", []int{len(old), len(cur)}, []int{0, 1})
}

func TestPendingRequests_NotifyGivesUpWhenNobodyReads(t *testing.T) {
	p := NewWsRespAsyn()
	if err := p.notifyCh(make(chan *GeneralWsResp), &GeneralWsResp{}, 0); err == nil {
		t.Fatal("want a timeout error")
	}
}

func TestWaitResp(t *testing.T) {
	p := NewWsRespAsyn()
	filled := func(r *GeneralWsResp) chan *GeneralWsResp {
		ch := make(chan *GeneralWsResp, 1)
		ch <- r
		return ch
	}
	closed := make(chan *GeneralWsResp)
	close(closed)
	ok := &GeneralWsResp{OperationID: "x"}
	for name, c := range map[string]struct {
		ch      chan *GeneralWsResp
		timeout int
		want    *GeneralWsResp
	}{
		"success":        {filled(ok), 5, ok},
		"server error":   {filled(&GeneralWsResp{ErrCode: 500}), 5, nil},
		"closed channel": {closed, 5, nil},
		"timeout":        {make(chan *GeneralWsResp), 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := p.WaitResp(context.Background(), c.ch, c.timeout)
			if err != nil || got != c.want {
				t.Fatalf("got %v, %v, want %v", got, err, c.want)
			}
		})
	}
}
