package ccontext

import (
	"context"
	"errors"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
)

func TestInfo_ReadsTheConfiguration(t *testing.T) {
	conf := &GlobalConfig{UserID: "alice", Token: "test-token", IMConfig: &sdk_struct.IMConfig{
		PlatformID: 3, ApiAddr: "http://api", WsAddr: "ws://gw", DataDir: "/data", LogLevel: 5, ProxyURL: "http://proxy"}}
	ctx := WithInfo(context.Background(), conf)
	i := Info(ctx)
	got := []any{i.UserID(), i.Token(), i.PlatformID(), i.ApiAddr(), i.WsAddr(), i.DataDir(), i.LogLevel(), i.ProxyURL(), i.OperationID()}
	want := []any{"alice", "test-token", int32(3), "http://api", "ws://gw", "/data", uint32(5), "http://proxy", ""}
	for n := range want {
		if got[n] != want[n] {
			t.Fatalf("field %d = %v, want %v", n, got[n], want[n])
		}
	}
	conf.UserID = "bob" // a login changes the shared configuration
	if Info(ctx).UserID() != "bob" {
		t.Fatal("a context must follow the current login")
	}
	if Info(WithOperationID(WithOperationID(ctx, "a"), "b")).OperationID() != "b" {
		t.Fatal("the innermost operation ID wins")
	}
}

type errRecorder struct{ got error }

func (r *errRecorder) OnError(_ context.Context, err error) { r.got = err }

func TestApiErrCodeCallback(t *testing.T) {
	boom := errors.New("boom")
	GetApiErrCodeCallback(context.Background()).OnError(context.Background(), boom) // no callback, no panic
	r := &errRecorder{}
	GetApiErrCodeCallback(WithApiErrCode(context.Background(), r)).OnError(context.Background(), boom)
	if r.got != boom {
		t.Fatalf("reported %v", r.got)
	}
}

type sendCallback struct{}

func (sendCallback) OnError(int32, string) {}
func (sendCallback) OnSuccess(string)      {}
func (sendCallback) OnProgress(int)        {}

func TestSendMessageCallback(t *testing.T) {
	if WithSendMessageCallback(context.Background(), sendCallback{}).Value(CtxCallback) != (sendCallback{}) {
		t.Fatal("the callback is not in the context")
	}
}

func TestSendOrderInfo(t *testing.T) {
	ctx := context.Background()
	if info, ok := GetSendOrderInfo(ctx); ok || info != nil {
		t.Fatalf("without an order: %v, %v", info, ok)
	}
	if WithSendOrderInfo(ctx, nil) != ctx {
		t.Fatal("a missing order must not change the context")
	}
	want := &SendOrderInfo{Lane: SendOrderLaneMedia, Ordered: true, Seq: 2}
	if info, ok := GetSendOrderInfo(WithSendOrderInfo(ctx, want)); !ok || info != want {
		t.Fatalf("order = %v, %v", info, ok)
	}
}
