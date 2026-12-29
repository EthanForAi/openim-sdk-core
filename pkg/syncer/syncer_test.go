package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/page"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
)

// Tests for the diff based Sync and the page based FullSync. Storage is an in-memory table.

type syncRow struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type syncRowsResp struct {
	Rows []*syncRow `json:"rows"`
}

type syncRowsReq struct {
	Pagination *sdkws.RequestPagination `json:"pagination"`
}

func (r *syncRowsReq) GetPagination() *sdkws.RequestPagination { return r.Pagination }

// syncTable records every storage call and every notice in order.
type syncTable struct {
	rows     map[string]string
	log      []string
	failOn   string // an entry of log that returns an error
	failures int
}

func (s *syncTable) record(entry string) error {
	s.log = append(s.log, entry)
	if s.failOn != "" && strings.HasPrefix(entry, s.failOn) {
		s.failures++
		return errors.New("failed: " + entry)
	}
	return nil
}

func (s *syncTable) syncer(opts ...Option[*syncRow, syncRowsResp, string]) *Syncer[*syncRow, syncRowsResp, string] {
	base := []Option[*syncRow, syncRowsResp, string]{
		WithInsert[*syncRow, syncRowsResp, string](func(_ context.Context, v *syncRow) error {
			if err := s.record("insert " + v.ID); err != nil {
				return err
			}
			s.rows[v.ID] = v.Name
			return nil
		}),
		WithUpdate[*syncRow, syncRowsResp, string](func(_ context.Context, server, local *syncRow) error {
			if err := s.record("update " + server.ID + " " + local.Name + "->" + server.Name); err != nil {
				return err
			}
			s.rows[server.ID] = server.Name
			return nil
		}),
		WithDelete[*syncRow, syncRowsResp, string](func(_ context.Context, v *syncRow) error {
			if err := s.record("delete " + v.ID); err != nil {
				return err
			}
			delete(s.rows, v.ID)
			return nil
		}),
		WithUUID[*syncRow, syncRowsResp, string](func(v *syncRow) string { return v.ID }),
		WithNotice[*syncRow, syncRowsResp, string](func(_ context.Context, state int, server, local *syncRow) error {
			return s.record("notice " + describeNotice(state, server, local))
		}),
	}
	return New2(append(base, opts...)...)
}

func describeNotice(state int, server, local *syncRow) string {
	name := func(r *syncRow) string {
		if r == nil {
			return "nil"
		}
		return r.ID + "=" + r.Name
	}
	return fmt.Sprintf("%d server:%s local:%s", state, name(server), name(local))
}

func rowsOf(pairs ...string) []*syncRow {
	var rows []*syncRow
	for _, p := range pairs {
		id, name, _ := strings.Cut(p, "=")
		rows = append(rows, &syncRow{ID: id, Name: name})
	}
	return rows
}

func wantEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s:\n got %#v\nwant %#v", what, got, want)
	}
}

func TestNew_PanicsWithoutRequiredFuncs(t *testing.T) {
	store := func(context.Context, *syncRow) error { return nil }
	update := func(context.Context, *syncRow, *syncRow) error { return nil }
	id := func(r *syncRow) string { return r.ID }
	tests := []struct {
		name  string
		build func()
	}{
		{"New without insert", func() { New[*syncRow, NoResp, string](nil, store, update, id, nil, nil) }},
		{"New without delete", func() { New[*syncRow, NoResp, string](store, nil, update, id, nil, nil) }},
		{"New without update", func() { New[*syncRow, NoResp, string](store, store, nil, id, nil, nil) }},
		{"New without uuid", func() { New[*syncRow, NoResp, string](store, store, update, nil, nil, nil) }},
		{"New2 without options", func() { New2[*syncRow, NoResp, string]() }},
		{"New2 without uuid", func() {
			New2(WithInsert[*syncRow, NoResp, string](store), WithDelete[*syncRow, NoResp, string](store),
				WithUpdate[*syncRow, NoResp, string](update))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			tt.build()
		})
	}
	// equal and notice are optional.
	if New[*syncRow, NoResp, string](store, store, update, id, nil, nil) == nil {
		t.Fatal("New returned nil")
	}
}

func TestSync_InsertsUpdatesDeletesAndReportsEachChange(t *testing.T) {
	table := &syncTable{rows: map[string]string{"same": "1", "changed": "old", "gone": "x"}}
	var extra []string
	err := table.syncer().Sync(context.Background(),
		rowsOf("new=n", "same=1", "changed=now"), rowsOf("same=1", "changed=old", "gone=x"),
		func(_ context.Context, state int, server, local *syncRow) error {
			extra = append(extra, describeNotice(state, server, local))
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "rows", table.rows, map[string]string{"new": "n", "same": "1", "changed": "now"})
	wantEqual(t, "calls", table.log, []string{
		"insert new", "notice 1 server:new=n local:nil",
		"notice 0 server:same=1 local:same=1",
		"update changed old->now", "notice 2 server:changed=now local:changed=old",
		"delete gone", "notice 3 server:nil local:gone=x",
	})
	wantEqual(t, "caller notices", extra, []string{
		"1 server:new=n local:nil", "0 server:same=1 local:same=1",
		"2 server:changed=now local:changed=old", "3 server:nil local:gone=x",
	})
}

func TestSync_EmptySides(t *testing.T) {
	tests := []struct {
		name          string
		server, local []*syncRow
		want          []string
	}{
		{"both empty", nil, nil, nil},
		{"only server", rowsOf("a=1"), nil, []string{"insert a", "notice 1 server:a=1 local:nil"}},
		{"only local", nil, rowsOf("a=1"), []string{"delete a", "notice 3 server:nil local:a=1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := &syncTable{rows: map[string]string{}}
			if err := table.syncer().Sync(context.Background(), tt.server, tt.local, nil); err != nil {
				t.Fatal(err)
			}
			wantEqual(t, "calls", table.log, tt.want)
		})
	}
}

func TestSync_SkipOptions(t *testing.T) {
	server, local := rowsOf("new=n", "changed=now", "same=1"), rowsOf("changed=old", "same=1", "gone=x")
	tests := []struct {
		name string
		skip []bool
		want []string
	}{
		{"skip deletion", []bool{true}, []string{
			"insert new", "notice 1 server:new=n local:nil",
			"update changed old->now", "notice 2 server:changed=now local:changed=old",
			"notice 0 server:same=1 local:same=1",
		}},
		{"skip notice", []bool{false, true}, []string{"insert new", "update changed old->now", "delete gone"}},
		{"skip both", []bool{true, true}, []string{"insert new", "update changed old->now"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := &syncTable{rows: map[string]string{}}
			if err := table.syncer().Sync(context.Background(), server, local, nil, tt.skip...); err != nil {
				t.Fatal(err)
			}
			wantEqual(t, "calls", table.log, tt.want)
		})
	}
}

func TestSync_StopsAtTheFirstError(t *testing.T) {
	tests := []struct {
		failOn        string
		server, local []*syncRow
		want          []string
	}{
		{"insert a", rowsOf("a=1", "b=1"), nil, []string{"insert a"}},
		{"update a", rowsOf("a=2", "b=1"), rowsOf("a=1"), []string{"update a 1->2"}},
		{"delete a", nil, rowsOf("a=1"), []string{"delete a"}},
		{"notice 1", rowsOf("a=1", "b=1"), nil, []string{"insert a", "notice 1 server:a=1 local:nil"}},
		{"notice 0", rowsOf("a=1", "b=1"), rowsOf("a=1"), []string{"notice 0 server:a=1 local:a=1"}},
		{"notice 2", rowsOf("a=2", "b=1"), rowsOf("a=1"), []string{"update a 1->2", "notice 2 server:a=2 local:a=1"}},
		{"notice 3", nil, rowsOf("a=1"), []string{"delete a", "notice 3 server:nil local:a=1"}},
	}
	for _, tt := range tests {
		t.Run(tt.failOn, func(t *testing.T) {
			table := &syncTable{rows: map[string]string{}, failOn: tt.failOn}
			if err := table.syncer().Sync(context.Background(), tt.server, tt.local, nil); err == nil {
				t.Fatal("the error was lost")
			}
			wantEqual(t, "calls", table.log, tt.want)
		})
	}
	t.Run("caller notice", func(t *testing.T) {
		table := &syncTable{rows: map[string]string{}}
		want := errors.New("caller")
		err := table.syncer().Sync(context.Background(), rowsOf("a=1", "b=1"), nil,
			func(context.Context, int, *syncRow, *syncRow) error { return want })
		if !errors.Is(err, want) {
			t.Fatalf("got %v", err)
		}
		wantEqual(t, "rows", table.rows, map[string]string{"a": "1"})
	})
}

func TestSync_CustomEqualDecidesWhatIsAnUpdate(t *testing.T) {
	table := &syncTable{rows: map[string]string{}}
	s := table.syncer(WithEqual[*syncRow, syncRowsResp, string](func(a, b *syncRow) bool {
		return strings.EqualFold(a.Name, b.Name)
	}))
	if err := s.Sync(context.Background(), rowsOf("a=X", "b=Y"), rowsOf("a=x", "b=z"), nil, true, true); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "calls", table.log, []string{"update b z->Y"})
}

// fullSyncFixture serves total rows page by page; failPage answers with an error code.
type fullSyncFixture struct {
	table    *syncTable
	batches  []int
	batchErr error
	requests atomic.Int32
	ctx      context.Context
}

func newFullSyncFixture(t *testing.T, total, failPage int) *fullSyncFixture {
	f := &fullSyncFixture{table: &syncTable{rows: map[string]string{"old": "local"}}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		var req syncRowsReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("bad request: %v", err)
		}
		if int(req.Pagination.PageNumber) == failPage {
			_, _ = w.Write([]byte(`{"errCode":500,"errMsg":"ServerInternalError"}`))
			return
		}
		resp := syncRowsResp{Rows: []*syncRow{}}
		first := int(req.Pagination.PageNumber-1) * int(req.Pagination.ShowNumber)
		for i := first; i < first+int(req.Pagination.ShowNumber) && i < total; i++ {
			resp.Rows = append(resp.Rows, &syncRow{ID: fmt.Sprintf("r%d", i), Name: "server"})
		}
		data, _ := json.Marshal(resp)
		_, _ = fmt.Fprintf(w, `{"errCode":0,"data":%s}`, data)
	}))
	t.Cleanup(srv.Close)
	conf := &ccontext.GlobalConfig{IMConfig: &sdk_struct.IMConfig{ApiAddr: srv.URL}}
	f.ctx = ccontext.WithOperationID(ccontext.WithInfo(context.Background(), conf), "full-sync")
	return f
}

func (f *fullSyncFixture) syncer(pageSize int32, limit int64) *Syncer[*syncRow, syncRowsResp, string] {
	return f.table.syncer(
		WithDeleteAll[*syncRow, syncRowsResp, string](func(_ context.Context, entityID string) error {
			if err := f.table.record("deleteAll " + entityID); err != nil {
				return err
			}
			f.table.rows = map[string]string{}
			return nil
		}),
		WithBatchInsert[*syncRow, syncRowsResp, string](func(_ context.Context, rows []*syncRow) error {
			f.batches = append(f.batches, len(rows))
			if f.batchErr != nil {
				return f.batchErr
			}
			for _, r := range rows {
				f.table.rows[r.ID] = r.Name
			}
			return nil
		}),
		WithBatchPageReq[*syncRow, syncRowsResp, string](func(string) page.PageReq {
			return &syncRowsReq{Pagination: &sdkws.RequestPagination{ShowNumber: pageSize}}
		}),
		WithBatchPageRespConvertFunc[*syncRow, syncRowsResp, string](func(r *syncRowsResp) []*syncRow { return r.Rows }),
		WithReqApiRouter[*syncRow, syncRowsResp, string]("/rows"),
		WithFullSyncLimit[*syncRow, syncRowsResp, string](limit),
	)
}

func TestFullSync_ReplacesLocalRowsPageByPage(t *testing.T) {
	tests := []struct {
		name    string
		total   int
		limit   int64
		batches []int
		stored  int
	}{
		{"nothing on the server", 0, 100, []int{0}, 0},
		{"one row", 1, 100, []int{1}, 1},
		{"one less than a page", 2, 100, []int{2}, 2},
		{"exactly one page", 3, 100, []int{3, 0}, 3},
		{"one more than a page", 4, 100, []int{3, 1}, 4},
		{"stops at the limit", 10, 6, []int{3, 3}, 6},
		{"limit inside a page keeps the page", 10, 4, []int{3, 3}, 6},
		{"no limit", 7, 0, []int{3, 3, 1}, 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFullSyncFixture(t, tt.total, -1)
			if err := f.syncer(3, tt.limit).FullSync(f.ctx, "me"); err != nil {
				t.Fatal(err)
			}
			wantEqual(t, "batches", f.batches, tt.batches)
			wantEqual(t, "stored rows", len(f.table.rows), tt.stored)
			if _, ok := f.table.rows["old"]; ok {
				t.Fatal("the old local row is still there")
			}
			// A full sync never reports single changes.
			wantEqual(t, "calls", f.table.log, []string{"deleteAll me"})
		})
	}
}

func TestFullSync_FallsBackToSingleInserts(t *testing.T) {
	f := newFullSyncFixture(t, 2, -1)
	f.batchErr = errors.New("batch rejected")
	if err := f.syncer(3, 100).FullSync(f.ctx, "me"); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "rows", f.table.rows, map[string]string{"r0": "server", "r1": "server"})

	t.Run("one bad row does not block the others but is reported", func(t *testing.T) {
		f := newFullSyncFixture(t, 3, -1)
		f.batchErr = errors.New("batch rejected")
		f.table.failOn = "insert r1"
		if err := f.syncer(5, 100).FullSync(f.ctx, "me"); err == nil {
			t.Fatal("the failed row was not reported")
		}
		wantEqual(t, "rows", f.table.rows, map[string]string{"r0": "server", "r2": "server"})
	})
}

// The rows are requested first, so that a failed request leaves the local rows alone.
func TestFullSync_DeleteAllErrorStopsBeforeAnyInsert(t *testing.T) {
	f := newFullSyncFixture(t, 2, -1)
	f.table.failOn = "deleteAll"
	if err := f.syncer(3, 100).FullSync(f.ctx, "me"); err == nil {
		t.Fatal("the error was lost")
	}
	wantEqual(t, "batches", f.batches, []int(nil))
	wantEqual(t, "rows", f.table.rows, map[string]string{"old": "local"})
}

// The old rows stay until all new ones have arrived.
func TestFullSync_FailedRequestKeepsLocalRows(t *testing.T) {
	tests := []struct {
		name     string
		failPage int
	}{
		{"first page fails", 1},
		{"second page fails", 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFullSyncFixture(t, 7, tt.failPage)
			if err := f.syncer(3, 100).FullSync(f.ctx, "me"); err == nil {
				t.Fatal("the error was lost")
			}
			wantEqual(t, "rows", f.table.rows, map[string]string{"old": "local"})
			wantEqual(t, "calls", f.table.log, []string(nil))
		})
	}
}

// Lists read page by page repeat an entry when something is added in between.
func TestSync_RepeatedServerEntriesAreHandledOnce(t *testing.T) {
	table := &syncTable{rows: map[string]string{"b": "y"}}
	if err := table.syncer().Sync(context.Background(), rowsOf("a=x", "b=z", "a=x", "b=z"), rowsOf("b=y"), nil, false, true); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "calls", table.log, []string{"insert a", "update b y->z"})
}
