package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

type apiReq struct {
	Name string `json:"name"`
}

type apiResp struct {
	List []string `json:"list"`
}

func apiContext(t *testing.T, h http.HandlerFunc) context.Context {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	ctx := ccontext.WithInfo(context.Background(), &ccontext.GlobalConfig{IMConfig: &sdk_struct.IMConfig{ApiAddr: server.URL}})
	return ccontext.WithOperationID(ctx, "api-test")
}

func TestApi_InvokeExecuteAndExtract(t *testing.T) {
	reply := `{"data":{"list":["a","b"]}}`
	ctx := apiContext(t, func(w http.ResponseWriter, r *http.Request) {
		var req apiReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Name != "n" || r.URL.Path != "/test/route" {
			t.Errorf("request %+v to %s, error %v", req, r.URL.Path, err)
		}
		fmt.Fprint(w, reply)
	})
	a := newApi[apiReq, apiResp]("/test/route")
	if a.Route() != "/test/route" {
		t.Errorf("route = %s", a.Route())
	}
	list := func(r *apiResp) []string { return r.List }
	resp, err := a.Invoke(ctx, &apiReq{Name: "n"})
	if err != nil || fmt.Sprint(resp.List) != "[a b]" {
		t.Fatalf("resp %v, error %v", resp, err)
	}
	if err := a.Execute(ctx, &apiReq{Name: "n"}); err != nil {
		t.Fatal(err)
	}
	if got, err := ExtractField(ctx, a.Invoke, &apiReq{Name: "n"}, list); err != nil || fmt.Sprint(got) != "[a b]" {
		t.Errorf("field %v, error %v", got, err)
	}
	reply = `{"errCode":1004,"errMsg":"RecordNotFoundError"}`
	resp, err = a.Invoke(ctx, &apiReq{Name: "n"})
	got, extractErr := ExtractField(ctx, a.Invoke, &apiReq{Name: "n"}, list)
	if resp != nil || got != nil {
		t.Errorf("failed call returned data: %v %v", resp, got)
	}
	for _, err := range []error{err, extractErr, a.Execute(ctx, &apiReq{Name: "n"})} {
		var code errs.CodeError
		if !errors.As(err, &code) || code.Code() != 1004 {
			t.Errorf("error = %v", err)
		}
	}
}

type apiNoPage struct{}

func (*apiNoPage) GetPagination() *sdkws.RequestPagination { return nil }

func TestApi_Page(t *testing.T) {
	ids := func(r *apiResp) []string { return r.List }
	for _, tc := range []struct {
		p           *sdkws.RequestPagination
		total       int
		pages, size int32
	}{{nil, 0, 1, 200}, {nil, 200, 2, 200}, {&sdkws.RequestPagination{PageNumber: -1, ShowNumber: 3}, 7, 3, 3}, {&sdkws.RequestPagination{PageNumber: 5, ShowNumber: 3}, 6, 3, 3}} {
		var pages int32
		got, err := Page(context.Background(), &relation.GetPaginationFriendsReq{Pagination: tc.p},
			func(_ context.Context, r *relation.GetPaginationFriendsReq) (*apiResp, error) {
				pages++
				if r.Pagination.PageNumber != pages || r.Pagination.ShowNumber != tc.size {
					t.Errorf("request %d asked for %+v", pages, r.Pagination)
				}
				n := min(int(tc.size), tc.total-int((pages-1)*tc.size))
				return &apiResp{List: make([]string, max(n, 0))}, nil
			}, ids)
		if err != nil || len(got) != tc.total || pages != tc.pages {
			t.Errorf("total %d: got %d in %d pages, error %v", tc.total, len(got), pages, err)
		}
	}
	failure := errors.New("down")
	if got, err := Page(context.Background(), &relation.GetPaginationFriendsReq{}, func(context.Context, *relation.GetPaginationFriendsReq) (*apiResp, error) { return nil, failure }, ids); !errors.Is(err, failure) || got != nil {
		t.Errorf("failed page: %v %v", got, err)
	}
	if _, err := Page(context.Background(), &apiNoPage{}, func(context.Context, *apiNoPage) (*apiResp, error) { return nil, nil }, ids); err == nil {
		t.Error("request without Pagination accepted")
	}
}

func TestApi_RoutesAreAbsolute(t *testing.T) {
	for _, route := range []string{FcmUpdateToken.Route(), SetAppBadge.Route(), UploadLogs.Route()} {
		if !strings.HasPrefix(route, "/third/") {
			t.Errorf("route = %q", route)
		}
	}
}
