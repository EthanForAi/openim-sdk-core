//go:build !(js && wasm)

package network

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/protocol/sdkws"
)

type pagingReq struct {
	Pagination *sdkws.RequestPagination `json:"pagination"`
}

func (r *pagingReq) GetPagination() *sdkws.RequestPagination { return r.Pagination }

type pagingResp struct {
	Items []int `json:"items"`
}

func pagingItems(r *pagingResp) []int { return r.Items }

// pagingSource serves total numbers and records the requested pages; page failAt answers with an error.
type pagingSource struct {
	total, failAt int
	pages, sizes  []int
}

func (s *pagingSource) page(number, size int) (*pagingResp, error) {
	s.pages, s.sizes = append(s.pages, number), append(s.sizes, size)
	if number == s.failAt {
		return nil, errors.New("page failed")
	}
	resp := &pagingResp{}
	for i := (number - 1) * size; i < min(number*size, s.total); i++ {
		resp.Items = append(resp.Items, i)
	}
	return resp, nil
}

func (s *pagingSource) serve(t *testing.T) context.Context {
	return httpServe(t, func(w http.ResponseWriter, r *http.Request) {
		var req pagingReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		resp, err := s.page(int(req.Pagination.PageNumber), int(req.Pagination.ShowNumber))
		if err != nil {
			fmt.Fprint(w, `{"errCode":1001}`)
			return
		}
		data, _ := json.Marshal(resp)
		fmt.Fprintf(w, `{"data":%s}`, data)
	})
}

func pagingCheck(t *testing.T, items []int, want int) {
	t.Helper()
	if len(items) != want {
		t.Fatalf("got %d items, want %d", len(items), want)
	}
	for i, v := range items {
		if v != i {
			t.Fatalf("item %d = %d", i, v)
		}
	}
}

func TestPaging_AllItemsAroundPageSize(t *testing.T) {
	for _, tc := range []struct{ total, size, pages, wantSize int }{
		{0, 3, 1, 3}, {2, 3, 1, 3}, {3, 3, 2, 3}, {4, 3, 2, 3}, {49, 0, 1, 50}, {51, -1, 2, 50},
	} {
		t.Run(fmt.Sprintf("%d of %d", tc.total, tc.size), func(t *testing.T) {
			s := &pagingSource{total: tc.total}
			ctx := s.serve(t)
			req := &pagingReq{Pagination: &sdkws.RequestPagination{PageNumber: 9, ShowNumber: int32(tc.size)}}
			items, err := GetPageAll(ctx, "/x", req, pagingItems)
			if err != nil {
				t.Fatal(err)
			}
			pagingCheck(t, items, tc.total)
			if len(s.pages) != tc.pages || s.pages[0] != 1 || s.sizes[0] != tc.wantSize {
				t.Errorf("pages %v of size %v", s.pages, s.sizes)
			}
		})
	}
	s := &pagingSource{total: 9, failAt: 2}
	items, err := GetPageAll(s.serve(t), "/x", &pagingReq{Pagination: &sdkws.RequestPagination{ShowNumber: 3}}, pagingItems)
	if err == nil || items != nil {
		t.Errorf("failed page: items %v, error %v", items, err)
	}
}

func TestPaging_MaxItems(t *testing.T) {
	for _, tc := range []struct{ max, want, pages int }{{0, 10, 4}, {-1, 10, 4}, {1, 1, 1}, {3, 3, 1}, {4, 4, 2}, {10, 10, 4}, {99, 10, 4}} {
		s := &pagingSource{total: 10}
		items, err := GetPageAllWithMaxNum(s.serve(t), "/x", &pagingReq{Pagination: &sdkws.RequestPagination{ShowNumber: 3}}, pagingItems, tc.max)
		if err != nil {
			t.Fatal(err)
		}
		pagingCheck(t, items, tc.want)
		if len(s.pages) != tc.pages {
			t.Errorf("max %d: pages %v", tc.max, s.pages)
		}
	}
}

func TestPaging_FetchAndInsert(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		max                        int64
		failBatch, failItem, fetch int // page or item that fails
		want                       []int
		wantErr                    bool
	}{
		{name: "all", want: []int{0, 1, 2, 3, 4, 5, 6}},
		{name: "stops at the page that reaches the maximum", max: 4, want: []int{0, 1, 2, 3, 4, 5}},
		{name: "a failed batch is inserted one by one", failBatch: 2, want: []int{0, 1, 2, 3, 4, 5, 6}},
		{name: "one bad item does not lose the others", failBatch: 2, failItem: 4, want: []int{0, 1, 2, 3, 5, 6}, wantErr: true},
		{name: "a failed request keeps earlier pages", fetch: 2, want: []int{0, 1, 2}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &pagingSource{total: 7, failAt: tc.fetch}
			batches := 0
			var stored []int
			err := FetchAndInsertPagedData(s.serve(t), "/x", &pagingReq{Pagination: &sdkws.RequestPagination{ShowNumber: 3}}, pagingItems,
				func(_ context.Context, items []int) error {
					if batches++; batches == tc.failBatch {
						return errors.New("batch failed")
					}
					stored = append(stored, items...)
					return nil
				},
				func(_ context.Context, item int) error {
					if tc.failItem != 0 && item == tc.failItem {
						return errors.New("item failed")
					}
					stored = append(stored, item)
					return nil
				}, tc.max)
			if (err != nil) != tc.wantErr || fmt.Sprint(stored) != fmt.Sprint(tc.want) {
				t.Errorf("stored %v, want %v, error %v", stored, tc.want, err)
			}
		})
	}
}

type pagingBadReq struct{}

func (*pagingBadReq) GetPagination() *sdkws.RequestPagination { return nil }

type pagingFuncReq func()

func (pagingFuncReq) GetPagination() *sdkws.RequestPagination { return nil }

func TestPaging_PageNext(t *testing.T) {
	for _, tc := range []struct {
		p                      *sdkws.RequestPagination
		total, pages, wantSize int
	}{{nil, 200, 2, 200}, {nil, 0, 1, 200}, {&sdkws.RequestPagination{PageNumber: -5, ShowNumber: -1}, 201, 2, 200}, {&sdkws.RequestPagination{PageNumber: 4, ShowNumber: 2}, 5, 3, 2}} {
		s := &pagingSource{total: tc.total}
		items, err := PageNext(context.Background(), &pagingReq{Pagination: tc.p}, func(_ context.Context, r *pagingReq) (*pagingResp, error) {
			return s.page(int(r.Pagination.PageNumber), int(r.Pagination.ShowNumber))
		}, pagingItems)
		if err != nil {
			t.Fatal(err)
		}
		pagingCheck(t, items, tc.total)
		if len(s.pages) != tc.pages || s.pages[0] != 1 || s.sizes[0] != tc.wantSize {
			t.Errorf("pages %v of size %v", s.pages, s.sizes)
		}
	}
	s := &pagingSource{total: 9, failAt: 2}
	if items, err := PageNext(context.Background(), &pagingReq{Pagination: &sdkws.RequestPagination{ShowNumber: 3}}, func(_ context.Context, r *pagingReq) (*pagingResp, error) {
		return s.page(int(r.Pagination.PageNumber), int(r.Pagination.ShowNumber))
	}, pagingItems); err == nil || items != nil {
		t.Errorf("failed page: %v %v", items, err)
	}
	if _, err := PageNext(context.Background(), &pagingBadReq{}, func(context.Context, *pagingBadReq) (*pagingResp, error) { return nil, nil }, pagingItems); err == nil {
		t.Error("request without Pagination accepted")
	}
	if _, err := PageNext(context.Background(), pagingFuncReq(nil), func(context.Context, pagingFuncReq) (*pagingResp, error) { return nil, nil }, pagingItems); err == nil {
		t.Error("request that is not a struct accepted")
	}
}

// httpKeepConfig restores the global client and dialer after the test.
func httpKeepConfig(t *testing.T) {
	t.Helper()
	client, dialer := GetHttpClient(), websocket.DefaultDialer
	t.Cleanup(func() { SetHttpClient(client); websocket.DefaultDialer = dialer })
}

func TestHTTPClient_HTTPProxy(t *testing.T) {
	httpKeepConfig(t)
	var hosts, auth []string
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hosts, auth = append(hosts, r.Host), append(auth, r.Header.Get("Proxy-Authorization"))
		if r.Method == http.MethodConnect {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		fmt.Fprint(w, `{"data":{"name":"via proxy"}}`)
	}))
	defer proxy.Close()
	if err := SetHTTPConfig(strings.Replace(proxy.URL, "http://", "HTTP://me:pw@", 1)); err != nil {
		t.Fatal(err)
	}
	if GetHttpClient().Timeout != 10*time.Second {
		t.Errorf("timeout = %v", GetHttpClient().Timeout)
	}
	resp, err := CallApi[httpReply](httpCtx("http://api.invalid"), "/x", nil)
	if err != nil || resp.Name != "via proxy" {
		t.Fatalf("API: %v %v", resp, err)
	}
	if body, err := Get("http://file.invalid/x").ToBytes(); err != nil || !strings.Contains(string(body), "via proxy") {
		t.Errorf("Get: %q %v", body, err)
	}
	if _, _, err := websocket.DefaultDialer.Dial("ws://ws.invalid/", nil); err == nil {
		t.Error("the proxy refused the WebSocket connection but Dial succeeded")
	}
	if fmt.Sprint(hosts) != "[api.invalid file.invalid ws.invalid:80]" {
		t.Errorf("proxy saw %v", hosts)
	}
	for _, a := range auth {
		if a != "Basic bWU6cHc=" { // me:pw
			t.Errorf("proxy authorization = %q", a)
		}
	}
	// An empty value removes the proxy again.
	if err := SetHTTPConfig(""); err != nil {
		t.Fatal(err)
	}
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"data":{"name":"direct"}}`) })
	if resp, err := CallApi[httpReply](ctx, "/x", nil); err != nil || resp.Name != "direct" || len(hosts) != 3 {
		t.Errorf("direct: %v %v, proxy calls %d", resp, err, len(hosts))
	}
}

// httpSocks accepts one SOCKS5 connection without authentication and forwards it to target.
func httpSocks(t *testing.T, target string) (addr string, asked chan string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	asked = make(chan string, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		r := bufio.NewReader(c)
		head := make([]byte, 2)
		if _, err := io.ReadFull(r, head); err != nil {
			return
		}
		if _, err := io.CopyN(io.Discard, r, int64(head[1])); err != nil {
			return
		}
		_, _ = c.Write([]byte{5, 0})
		req := make([]byte, 5) // version, connect, reserved, address type 3, name length
		if _, err := io.ReadFull(r, req); err != nil {
			return
		}
		name := make([]byte, int(req[4])+2)
		if _, err := io.ReadFull(r, name); err != nil {
			return
		}
		asked <- string(name[:len(name)-2])
		up, err := net.Dial("tcp", target)
		if err != nil {
			return
		}
		defer up.Close()
		_, _ = c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
		go func() { _, _ = io.Copy(up, r) }()
		_, _ = io.Copy(c, up)
	}()
	return l.Addr().String(), asked
}

func TestHTTPClient_SocksProxyResolvesNames(t *testing.T) {
	httpKeepConfig(t)
	ctx := httpServe(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		fmt.Fprint(w, `{"data":{"name":"via socks"}}`)
	})
	addr, asked := httpSocks(t, strings.TrimPrefix(ccontext.Info(ctx).ApiAddr(), "http://"))
	if err := SetHTTPConfig("socks5://" + addr); err != nil {
		t.Fatal(err)
	}
	// Proxy variables of this machine must not decide the result, see the known issue below.
	GetHttpClient().Transport.(*http.Transport).Proxy = nil
	resp, err := CallApi[httpReply](httpCtx("http://api.invalid"), "/x", nil)
	if err != nil || resp.Name != "via socks" {
		t.Fatalf("resp %v, error %v", resp, err)
	}
	if name := <-asked; name != "api.invalid" {
		t.Errorf("proxy was asked for %q", name)
	}
	if websocket.DefaultDialer.NetDialContext == nil || websocket.DefaultDialer.Proxy != nil {
		t.Error("the WebSocket dialer does not use the SOCKS proxy")
	}
}

// KNOWN ISSUE, current behavior. With a SOCKS proxy configured the transport still follows HTTP_PROXY and HTTPS_PROXY, so the
// SOCKS server is asked to connect to the proxy named there instead of the API server, and requests fail when it cannot.
// The WebSocket dialer is not affected. Right behavior: a configured proxy replaces the environment, Transport.Proxy is nil.
func TestKnownIssue_HTTPClientSocksProxyStillFollowsEnvironmentProxy(t *testing.T) {
	httpKeepConfig(t)
	if err := SetHTTPConfig("socks5://127.0.0.1:1"); err != nil {
		t.Fatal(err)
	}
	if GetHttpClient().Transport.(*http.Transport).Proxy == nil {
		t.Fatal("the environment is ignored now, the issue is fixed")
	}
}

func TestHTTPClient_InvalidProxyKeepsConfig(t *testing.T) {
	httpKeepConfig(t)
	client, dialer := GetHttpClient(), websocket.DefaultDialer
	for _, bad := range []string{"127.0.0.1:1080", "http://", "://x", "ftp://host:1", "just text", "http://user:secret@[bad"} {
		err := SetHTTPConfig(bad)
		if err == nil {
			t.Errorf("%q accepted", bad)
		} else if strings.Contains(err.Error(), "secret") {
			t.Errorf("the error shows the proxy password: %v", err)
		}
	}
	if GetHttpClient() != client || websocket.DefaultDialer != dialer {
		t.Error("a rejected proxy changed the configuration")
	}
	for _, good := range []string{"https://host:1", "socks5h://user:pw@host:1", "SOCKS5://host:1"} {
		if err := SetHTTPConfig(good); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
}
