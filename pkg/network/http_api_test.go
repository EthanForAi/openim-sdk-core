//go:build !(js && wasm)

package network

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/tools/errs"
)

func httpCtx(addr string) context.Context {
	ctx := ccontext.WithInfo(context.Background(), &ccontext.GlobalConfig{Token: "test-token", IMConfig: &sdk_struct.IMConfig{ApiAddr: addr}})
	return ccontext.WithOperationID(ctx, "op-1")
}

func httpServe(t *testing.T, h http.HandlerFunc) context.Context {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return httpCtx(server.URL)
}

func httpWantCode(t *testing.T, err error, want int) errs.CodeError {
	t.Helper()
	var code errs.CodeError
	if !errors.As(err, &code) || code.Code() != want {
		t.Fatalf("error = %v, want code %d", err, want)
	}
	return code
}

type httpReply struct {
	Name string `json:"name"`
}

func TestHTTPClient_ApiPostRequest(t *testing.T) {
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != `{"name":"请求"}` || r.ContentLength != int64(len(body)) {
			t.Errorf("body %q, length %d, error %v", body, r.ContentLength, err)
		}
		if r.Method != http.MethodPost || r.URL.Path != "/user/get" {
			t.Errorf("%s %s", r.Method, r.URL.Path)
		}
		for k, want := range map[string]string{"Content-Type": "application/json", "operationID": "op-1", "token": "test-token", "Accept-Encoding": "gzip"} {
			if got := r.Header.Get(k); got != want {
				t.Errorf("header %s = %q, want %q", k, got, want)
			}
		}
		fmt.Fprint(w, `{"errCode":0,"data":{"name":"回复"}}`)
	})
	resp, err := CallApi[httpReply](ctx, "/user/get", httpReply{Name: "请求"})
	if err != nil || resp.Name != "回复" {
		t.Fatalf("resp %v, error %v", resp, err)
	}
	if err := ApiPost(ctx, "/user/get", httpReply{Name: "请求"}, nil); err != nil {
		t.Fatalf("nil response target: %v", err)
	}
}

func TestHTTPClient_ApiPostReplies(t *testing.T) {
	zipped := func(s string) string {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		_, _ = io.WriteString(w, s)
		_ = w.Close()
		return b.String()
	}
	const ok = `{"errCode":0,"data":{"name":"n"}}`
	for _, tc := range []struct {
		name, encoding, body, want string
		status, code               int
	}{
		{name: "plain", body: ok, want: "n"},
		{name: "gzip", encoding: "gzip", body: zipped(ok), want: "n"},
		{name: "null data", body: `{"errCode":0,"data":null}`, want: "old"},
		{name: "no data", body: `{"errCode":0}`, want: "old"},
		{name: "unknown encoding with plain body", encoding: "x", body: ok, want: "n"},
		{name: "broken gzip header", encoding: "gzip", body: "plain", code: sdkerrs.SdkInternalError},
		{name: "truncated gzip", encoding: "gzip", body: zipped(ok)[:20], code: sdkerrs.SdkInternalError},
		{name: "not JSON", status: 502, body: "<html>bad gateway</html>", code: sdkerrs.SdkInternalError},
		{name: "empty body", body: "", code: sdkerrs.SdkInternalError},
		{name: "wrong data type", body: `{"errCode":0,"data":"text"}`, code: sdkerrs.SdkInternalError},
		{name: "error code", body: `{"errCode":1501,"errMsg":"TokenExpiredError","errDlt":"d"}`, code: 1501},
		{name: "error code with status 401", status: 401, body: `{"errCode":1503,"errMsg":"m"}`, code: 1503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.encoding != "" {
					w.Header().Set("Content-Encoding", tc.encoding)
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				fmt.Fprint(w, tc.body)
			})
			resp := httpReply{Name: "old"}
			err := ApiPost(ctx, "/x", struct{}{}, &resp)
			if tc.code != 0 {
				httpWantCode(t, err, tc.code)
				return
			}
			if err != nil || resp.Name != tc.want {
				t.Fatalf("resp %+v, error %v", resp, err)
			}
		})
	}
}

type httpErrCallback struct{ errs []error }

func (c *httpErrCallback) OnError(_ context.Context, err error) { c.errs = append(c.errs, err) }

func TestHTTPClient_ApiErrorReachesCallback(t *testing.T) {
	reply := `{"errCode":1506,"errMsg":"TokenKickedError","errDlt":"other device"}`
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, reply) })
	cb := &httpErrCallback{}
	ctx = ccontext.WithApiErrCode(ctx, cb)
	err := ApiPost(ctx, "/x", struct{}{}, nil)
	code := httpWantCode(t, err, 1506)
	if code.Msg() != "TokenKickedError" || code.Detail() != "other device" {
		t.Errorf("message %q, detail %q", code.Msg(), code.Detail())
	}
	if len(cb.errs) != 1 {
		t.Fatalf("callback called %d times", len(cb.errs))
	}
	httpWantCode(t, cb.errs[0], 1506)
	reply = `{"errCode":0}`
	if err := ApiPost(ctx, "/x", struct{}{}, nil); err != nil || len(cb.errs) != 1 {
		t.Errorf("success: error %v, callback called %d times", err, len(cb.errs))
	}
}

func TestHTTPClient_ApiPostLocalFailures(t *testing.T) {
	calls := 0
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) { calls++ })
	httpWantCode(t, ApiPost(context.Background(), "/x", nil, nil), sdkerrs.ArgsError)
	httpWantCode(t, ApiPost(ctx, "/x", make(chan int), nil), sdkerrs.SdkInternalError)
	httpWantCode(t, ApiPost(httpCtx("http://[bad"), "/x", nil, nil), sdkerrs.SdkInternalError)
	if calls != 0 {
		t.Errorf("%d requests were sent", calls)
	}
	closed := httptest.NewServer(nil)
	closed.Close()
	httpWantCode(t, ApiPost(httpCtx(closed.URL), "/x", nil, nil), sdkerrs.NetworkError)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	httpWantCode(t, ApiPost(canceled, "/x", nil, nil), sdkerrs.NetworkError)
}

func TestHTTPClient_ApiPostDeadline(t *testing.T) {
	stop := make(chan struct{})
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) { <-stop })
	defer close(stop)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	err := ApiPost(ctx, "/x", nil, nil)
	httpWantCode(t, err, sdkerrs.NetworkError)
	if !strings.Contains(err.Error(), "deadline exceeded") {
		t.Errorf("error = %v", err)
	}
}

func TestHTTPClient_Builder(t *testing.T) {
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/echo":
			_ = json.NewEncoder(w).Encode(map[string]string{"method": r.Method, "body": string(body), "type": r.Header.Get("Content-Type"), "token": r.Header.Get("token")})
		case "/slow":
			<-r.Context().Done()
		case "/text":
			fmt.Fprint(w, "text")
		default:
			w.WriteHeader(http.StatusCreated)
		}
	})
	addr := ccontext.Info(ctx).ApiAddr()
	for _, tc := range []struct {
		name string
		cli  *HttpCli
		want map[string]string
	}{
		{"get", Get(addr+"/echo").SetHeader("token", "a"), map[string]string{"method": "GET", "token": "a"}},
		{"json", Post(addr + "/echo").BodyWithJson([]int{1}), map[string]string{"method": "POST", "body": "[1]", "type": "application/json"}},
		{"bytes", Post(addr + "/echo").BodyWithBytes([]byte("raw")), map[string]string{"method": "POST", "body": "raw"}},
		{"form", Post(addr + "/echo").BodyWithForm(map[string]string{"k": "a b&c=小"}), map[string]string{"method": "POST", "body": "k=a+b%26c%3D%E5%B0%8F", "type": "application/x-www-form-urlencoded"}},
		{"empty form", Post(addr + "/echo").BodyWithForm(nil), map[string]string{"method": "POST", "type": "application/x-www-form-urlencoded"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := map[string]string{}
			if err := tc.cli.ToJson(&got); err != nil {
				t.Fatal(err)
			}
			for _, k := range []string{"method", "body", "type", "token"} {
				if got[k] != tc.want[k] {
					t.Errorf("%s = %q, want %q", k, got[k], tc.want[k])
				}
			}
		})
	}
	if out, err := PostWithTimeOut(addr+"/text", nil, "t", time.Second); err != nil || string(out) != "text" {
		t.Errorf("ToBytes: %q %v", out, err)
	}
	if _, err := PostWithTimeOut(addr+"/slow", nil, "t", 20*time.Millisecond); err == nil {
		t.Error("timeout ignored")
	}
	var out any
	for name, err := range map[string]error{
		"not JSON":     Get(addr + "/text").ToJson(&out),
		"status 201":   Get(addr + "/created").ToJson(&out),
		"bad URL":      Post("http://[bad").BodyWithJson(1).BodyWithBytes(nil).BodyWithForm(nil).ToJson(&out),
		"bad body":     Post(addr + "/echo").BodyWithJson(make(chan int)).ToJson(&out),
		"wrong scheme": Get("ftp://127.0.0.1/x").ToJson(&out),
	} {
		if err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := Get(addr + "/created").ToBytes(); err == nil {
		t.Error("ToBytes accepted status 201")
	}
}

// KNOWN ISSUE, current behavior. SetHeader does not check the error of a failed Get or Post and panics on a nil request, so
// PostWithTimeOut cannot report an invalid URL. Nothing in the SDK calls it today. Right behavior: return the URL error.
func TestKnownIssue_HTTPClientSetHeaderPanicsOnInvalidURL(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic, the issue is fixed")
		}
	}()
	_, _ = PostWithTimeOut("http://[bad", nil, "t", time.Second)
}
