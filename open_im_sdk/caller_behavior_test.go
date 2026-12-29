package open_im_sdk

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
)

// useContext replaces the global SDK context for one test. status 0 means not initialized.
func useContext(t *testing.T, status int) *UserContext {
	t.Helper()
	old := IMUserContext
	u := NewLoginMgr()
	u.initResources()
	if status != 0 {
		u.info.IMConfig = &sdk_struct.IMConfig{PlatformID: 1}
	}
	u.setLoginStatus(status)
	IMUserContext = u
	t.Cleanup(func() {
		u.cancel()
		IMUserContext = old
	})
	return u
}

type callResult struct {
	ok   bool
	code int
	text string
}

// resultCallback implements Base and SendMsgCallBack.
type resultCallback struct{ ch chan callResult }

func newResult() *resultCallback { return &resultCallback{ch: make(chan callResult, 10)} }

func (r *resultCallback) OnError(code int32, msg string) { r.ch <- callResult{false, int(code), msg} }
func (r *resultCallback) OnSuccess(data string)          { r.ch <- callResult{true, 0, data} }
func (r *resultCallback) OnProgress(int)                 {}

func (r *resultCallback) wait(t *testing.T) callResult {
	t.Helper()
	return waitFor(t, r.ch, "the callback")
}

func waitFor[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(time.Minute):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

type point struct {
	X int `json:"x"`
}

// callCases describe what every way of calling has in common.
type callCase struct {
	name string
	fn   any
	args []any
	want string
	code int
}

func TestCall_ArgumentsAndResults(t *testing.T) {
	useContext(t, Logged)
	two := 2
	for _, c := range []callCase{
		{name: "same types", fn: func(_ context.Context, a string, b int32, c bool) (string, error) {
			return fmt.Sprint(a, b, c), nil
		}, args: []any{"a", int32(3), true}, want: `"a3 true"`},
		{name: "json to struct", fn: func(_ context.Context, p point) (point, error) { return p, nil }, args: []any{`{"x":2}`}, want: `{"x":2}`},
		{name: "json to pointer", fn: func(_ context.Context, p *point) (int, error) { return p.X, nil }, args: []any{`{"x":2}`}, want: `2`},
		{name: "json to pointer to pointer", fn: func(_ context.Context, p **point) (int, error) { return (*p).X, nil }, args: []any{`{"x":2}`}, want: `2`},
		{name: "json to slice", fn: func(_ context.Context, p []string) (int, error) { return len(p), nil }, args: []any{`["a","b"]`}, want: `2`},
		{name: "json to map", fn: func(_ context.Context, p map[string]int) (int, error) { return p["a"], nil }, args: []any{`{"a":2}`}, want: `2`},
		{name: "interface parameter", fn: func(_ context.Context, p any) (any, error) { return p, nil }, args: []any{&two}, want: `2`},
		{name: "nil slice", fn: func(context.Context) ([]string, error) { return nil, nil }, want: `[]`},
		{name: "nil map", fn: func(context.Context) (map[string]int, error) { return nil, nil }, want: `{}`},
		{name: "several results", fn: func(context.Context) (int, []int, error) { return 1, nil, nil }, want: `[1,[]]`},
		{name: "no error result", fn: func(context.Context) int { return 5 }, want: `5`},
		{name: "only an error", fn: func(context.Context) error { return nil }, want: `""`},
		{name: "no result", fn: func(context.Context) {}, want: `""`},

		{name: "invalid json", fn: func(context.Context, *point) error { return nil }, args: []any{`{x`}, code: sdkerrs.SdkInternalError},
		{name: "json of the wrong type", fn: func(context.Context, []string) error { return nil }, args: []any{`{}`}, code: sdkerrs.SdkInternalError},
		{name: "empty string for json", fn: func(context.Context, *point) error { return nil }, args: []any{``}, code: sdkerrs.SdkInternalError},
		{name: "too few arguments", fn: func(context.Context, string) error { return nil }, code: sdkerrs.SdkInternalError},
		{name: "too many arguments", fn: func(context.Context) error { return nil }, args: []any{"a"}, code: sdkerrs.SdkInternalError},
		{name: "wrong argument type", fn: func(context.Context, int64) error { return nil }, args: []any{int32(1)}, code: sdkerrs.SdkInternalError},
		{name: "error with a code", fn: func(context.Context) (int, error) { return 1, errs.ErrTokenExpired.WrapMsg("x") }, code: errs.TokenExpiredError},
		{name: "error without a code", fn: func(context.Context) error { return errors.New("plain") }, code: sdkerrs.UnknownCode},
		{name: "panic", fn: func(context.Context) error { panic("bug") }, code: sdkerrs.UnknownCode},
		{name: "result that is not json", fn: func(context.Context) (func(), error) { return func() {}, nil }, code: sdkerrs.SdkInternalError},
	} {
		t.Run(c.name, func(t *testing.T) {
			cb := newResult()
			call(cb, "op", c.fn, c.args...)
			got := cb.wait(t)
			if got.ok != (c.code == 0) || got.code != c.code || (got.ok && got.text != c.want) {
				t.Fatalf("got %+v, want %q or code %d", got, c.want, c.code)
			}
		})
	}
}

func TestCall_PassesTheOperationIDAndTheSessionContext(t *testing.T) {
	u := useContext(t, Logged)
	u.info.UserID = "alice"
	cb := newResult()
	call(cb, "op-7", func(ctx context.Context) []string {
		return []string{mcontext.GetOperationID(ctx), ccontext.Info(ctx).UserID()}
	})
	equal(t, "context", cb.wait(t).text, `["op-7","alice"]`)
}

func TestCall_WithoutCallbackDoesNothing(t *testing.T) {
	useContext(t, Logged)
	called := false
	call(nil, "op", func(context.Context) { called = true })
	messageCall(nil, "op", func(context.Context) { called = true })
	equal(t, "called", called, false)
}

func TestCall_RequiresOperationIDInitializationAndLogin(t *testing.T) {
	fn := func(context.Context) string { return "done" }
	for _, c := range []struct {
		name, op string
		status   int
		code     int
	}{
		{"no operation ID", "", Logged, sdkerrs.ArgsError},
		{"not initialized", "op", 0, sdkerrs.SDKNotInitError},
		{"not logged in", "op", LogoutStatus, sdkerrs.SDKNotLoginError},
		{"login is running", "op", Logging, sdkerrs.SDKNotLoginError},
		{"logged in", "op", Logged, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			useContext(t, c.status)
			cb := newResult()
			call(cb, c.op, fn)
			equal(t, "code", cb.wait(t).code, c.code)
			want := ""
			if c.code == 0 {
				want = `"done"`
			}
			equal(t, "synchronous result", syncCall(c.op, fn), want)
		})
	}
}

func TestCheckResourceLoad_LoginAndLogAreAllowedBeforeLogin(t *testing.T) {
	u := useContext(t, LogoutStatus)
	for _, name := range []string{"pkg.(*UserContext).Login-fm", "pkg.(*Third).Log-fm", ""} {
		if err := CheckResourceLoad(u, name); err != nil {
			t.Fatalf("%q: %v", name, err)
		}
	}
	for _, name := range []string{"pkg.(*UserContext).Logout-fm", "pkg.(*Third).UploadLogs-fm", "Login"} {
		if err := CheckResourceLoad(u, name); !errors.Is(err, sdkerrs.ErrSDKNotLogin) {
			t.Fatalf("%q: %v", name, err)
		}
	}
	u.info.IMConfig = nil
	if err := CheckResourceLoad(u, "pkg.(*UserContext).Login-fm"); !errors.Is(err, sdkerrs.ErrSDKNotInit) {
		t.Fatalf("not initialized: %v", err)
	}
}

func TestSyncCall_ArgumentsAndResults(t *testing.T) {
	useContext(t, Logged)
	for _, c := range []callCase{
		{name: "same types", fn: func(_ context.Context, a string, b float64) string { return fmt.Sprint(a, b) }, args: []any{"a", 1.5}, want: `"a1.5"`},
		{name: "json to pointer", fn: func(_ context.Context, p *point) (int, error) { return p.X, nil }, args: []any{`{"x":2}`}, want: `2`},
		{name: "empty string is a nil pointer", fn: func(_ context.Context, p *point) bool { return p == nil }, args: []any{""}, want: `true`},
		{name: "json to slice", fn: func(_ context.Context, p []int) int { return len(p) }, args: []any{`[1]`}, want: `1`},
		{name: "nil slice", fn: func(context.Context) ([]string, error) { return nil, nil }, want: `[]`},
		{name: "nil map", fn: func(context.Context) map[string]int { return nil }, want: `{}`},
		{name: "several results", fn: func(context.Context) (int, string) { return 1, "b" }, want: `[1,"b"]`},
		// Failures cannot be told apart, they all give an empty string.
		{name: "only a nil error", fn: func(context.Context) error { return nil }},
		{name: "error", fn: func(context.Context) (int, error) { return 1, errors.New("x") }},
		{name: "invalid json", fn: func(context.Context, *point) int { return 1 }, args: []any{`{x`}},
		{name: "argument count", fn: func(context.Context, string) int { return 1 }},
		{name: "argument type", fn: func(context.Context, bool) int { return 1 }, args: []any{5}},
		{name: "no result", fn: func(context.Context) {}},
		{name: "not a function", fn: 5},
		{name: "panic", fn: func(context.Context) int { panic("bug") }},
		{name: "result that is not json", fn: func(context.Context) func() { return func() {} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			equal(t, "result", syncCall("op", c.fn, c.args...), c.want)
		})
	}
}

func TestMessageCall_Failures(t *testing.T) {
	useContext(t, Logged)
	for _, c := range []callCase{
		{name: "invalid json", fn: func(context.Context, *point) error { return nil }, args: []any{`{x`}, code: sdkerrs.ArgsError},
		{name: "argument count", fn: func(context.Context, string) error { return nil }, code: sdkerrs.SdkInternalError},
		{name: "argument type", fn: func(context.Context, bool) error { return nil }, args: []any{5}, code: sdkerrs.ArgsError},
		{name: "not a function", fn: 5, code: sdkerrs.SdkInternalError},
		{name: "error with a code", fn: func(context.Context) error { return errs.ErrTokenExpired.Wrap() }, code: errs.TokenExpiredError},
		{name: "error without a code", fn: func(context.Context) error { return errors.New("plain") }, code: sdkerrs.UnknownCode},
		{name: "panic", fn: func(context.Context) error { panic("bug") }, code: sdkerrs.SdkInternalError},
	} {
		t.Run(c.name, func(t *testing.T) {
			cb := newResult()
			messageCall(cb, "op", c.fn, c.args...)
			equal(t, "code", cb.wait(t).code, c.code)
		})
	}
	cb := newResult()
	messageCall(cb, "", func(context.Context) {})
	equal(t, "without an operation ID", cb.wait(t).code, sdkerrs.ArgsError)
	IMUserContext.info.IMConfig = nil
	messageCall(cb, "op", func(context.Context) {})
	equal(t, "not initialized", cb.wait(t).code, sdkerrs.SDKNotInitError)
}

// The function reports its own result through the callback in the context, messageCall only reports early failures.
func TestMessageCall_HandsTheCallbackToTheFunction(t *testing.T) {
	useContext(t, Logged)
	cb := newResult()
	messageCall(cb, "op", func(ctx context.Context, p *point, online bool) (*point, error) {
		ctx.Value(ccontext.CtxCallback).(open_im_sdk_callback.SendMsgCallBack).OnSuccess(fmt.Sprint(p.X, online))
		return nil, nil
	}, `{"x":4}`, true)
	equal(t, "result", cb.wait(t).text, "4 true")
	equal(t, "further callbacks", len(cb.ch), 0)
}

func TestCalls_ConvertNumbers(t *testing.T) {
	useContext(t, Logged)
	equal(t, "syncCall", syncCall("op", func(_ context.Context, n int64) int64 { return n }, int32(5)), "5")
	equal(t, "syncCall with a named type", syncCall("op", func(_ context.Context, d time.Duration) int64 { return int64(d) }, 5), "5")
	var got float64 = -1
	messageCall(newResult(), "op", func(_ context.Context, n float64) { got = n }, int32(5))
	equal(t, "messageCall", got, float64(5))
}

func TestCall_NilArgument(t *testing.T) {
	useContext(t, Logged)
	res, err := call_("op", func(_ context.Context, s fmt.Stringer, p *point, l []int) bool {
		return s == nil && p == nil && l == nil
	}, nil, nil, nil)
	equal(t, "all nil", []any{res, err}, []any{true, nil})
	if _, err := call_("op", func(context.Context, int) {}, nil); !sdkerrs.ErrSdkInternal.Is(err) {
		t.Fatalf("nil for a number: error = %v", err)
	}
}

func TestSetNumeric_ConvertsBetweenNumberTypes(t *testing.T) {
	for _, in := range []any{int32(7), uint8(7), float32(7)} {
		var (
			i int64
			u uint16
			f float64
		)
		setNumeric(in, &i)
		setNumeric(in, &u)
		setNumeric(in, &f)
		equal(t, fmt.Sprintf("%T", in), []any{i, u, f}, []any{int64(7), uint16(7), float64(7)})
	}
	var same int32
	setNumeric(int32(-3), &same)
	equal(t, "same type", same, int32(-3))
	for in, want := range map[any]bool{1: true, uint(1): true, 1.5: true, "1": false, true: false} {
		equal(t, fmt.Sprintf("%T is numeric", in), isNumeric(reflect.TypeOf(in).Kind()), want)
	}
}

// ---- login state errors reported by the server ----

type connRecorder struct{ ch chan string }

func newConnRecorder() *connRecorder { return &connRecorder{ch: make(chan string, 100)} }

func (c *connRecorder) OnConnecting()                    { c.ch <- "connecting" }
func (c *connRecorder) OnConnectSuccess()                { c.ch <- "success" }
func (c *connRecorder) OnConnectFailed(int32, string)    { c.ch <- "failed" }
func (c *connRecorder) OnKickedOffline()                 { c.ch <- "kicked" }
func (c *connRecorder) OnUserTokenExpired()              { c.ch <- "expired" }
func (c *connRecorder) OnUserTokenInvalid(reason string) { c.ch <- "invalid" }

func (c *connRecorder) list() (res []string) {
	for len(c.ch) > 0 {
		res = append(res, <-c.ch)
	}
	return res
}

func TestApiErrors_TokenProblemsNotifyTheAppOnceAndLogOut(t *testing.T) {
	for code, want := range map[int]string{
		errs.TokenExpiredError: "expired", errs.TokenInvalidError: "invalid", errs.TokenMalformedError: "invalid",
		errs.TokenNotValidYetError: "invalid", errs.TokenUnknownError: "invalid", errs.TokenNotExistError: "invalid",
		errs.TokenKickedError: "kicked",
	} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			u := useContext(t, Logged)
			rec := newConnRecorder()
			u.connListener = rec
			cb := ccontext.GetApiErrCodeCallback(u.ctx)
			for i := 0; i < 3; i++ { // several requests fail at the same time
				cb.OnError(u.ctx, errs.NewCodeError(code, "x").Wrap())
			}
			equal(t, "callbacks", rec.list(), []string{want})
			equal(t, "logout requests", len(u.loginMgrCh), 1)
		})
	}
}

func TestApiErrors_OtherErrorsDoNotLogOut(t *testing.T) {
	u := useContext(t, Logged)
	rec := newConnRecorder()
	u.connListener = rec
	cb := ccontext.GetApiErrCodeCallback(u.ctx)
	for _, err := range []error{nil, errors.New("plain"), errs.ErrInternalServer.Wrap(), errs.ErrNoPermission.Wrap()} {
		cb.OnError(u.ctx, err)
	}
	equal(t, "callbacks, logout requests", []int{len(rec.ch), len(u.loginMgrCh)}, []int{0, 0})
}
