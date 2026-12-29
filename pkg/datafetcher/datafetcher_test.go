package datafetcher

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/tools/errs"
)

// The version record is in a real SQLite file, the rows are in maps:
// local is the client table, server is what the API would return.

type fetchRow struct {
	ID   string
	From string
}

type fetchFixture struct {
	t         *testing.T
	fetcher   *DataFetcher[*fetchRow]
	local     map[string]bool
	server    map[string]bool
	localOnly bool // FetchFromLocal says that no server request is needed
	asked     [][]string
	inserted  []string
	failOn    string
}

// fetchDBFile is an empty database with all tables. Copying it is much faster than creating the tables for
// every test, which waits for the disk about twenty times.
var fetchDBFile = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "openim-test")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	database, err := db.NewDataBase(context.Background(), "me", dir, 1)
	if err != nil {
		return nil, err
	}
	if err := database.Close(context.Background()); err != nil {
		return nil, err
	}
	return os.ReadFile(fetchDBPath(dir))
})

func fetchDBPath(dir string) string {
	return filepath.Join(dir, "OpenIM_"+constant.BigVersion+"_"+"me"+".db")
}

func fetchOpenDB(t *testing.T) *db.DataBase {
	t.Helper()
	file, err := fetchDBFile()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(fetchDBPath(dir), file, 0o600); err != nil {
		t.Fatal(err)
	}
	database, err := db.NewDataBase(context.Background(), "me", dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	return database
}

func newFetchFixture(t *testing.T, ids []string, local ...string) *fetchFixture {
	t.Helper()
	ctx := context.Background()
	database := fetchOpenDB(t)
	f := &fetchFixture{t: t, local: map[string]bool{}, server: map[string]bool{}}
	if ids != nil {
		if err := database.SetVersionSync(ctx, &model_struct.LocalVersionSync{Table: "rows", EntityID: "me", VersionID: "v", Version: 1, UIDList: ids}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		f.server[id] = true
	}
	for _, id := range local {
		f.local[id] = true
	}
	fail := func(step string) error {
		if f.failOn == step {
			return errors.New(step + " failed")
		}
		return nil
	}
	f.fetcher = NewDataFetcher(database, "rows", "me",
		func(r *fetchRow) string { return r.ID },
		func(_ context.Context, rows []*fetchRow) error {
			if err := fail("insert"); err != nil {
				return err
			}
			for _, r := range rows {
				f.inserted = append(f.inserted, r.ID)
			}
			return nil
		},
		func(_ context.Context, uids []string) ([]*fetchRow, bool, error) {
			var rows []*fetchRow
			// Reverse order: a table does not return rows in the order of the ID list.
			for i := len(uids) - 1; i >= 0; i-- {
				if f.local[uids[i]] {
					rows = append(rows, &fetchRow{uids[i], "local"})
				}
			}
			return rows, !f.localOnly, fail("local")
		},
		func(_ context.Context, uids []string) ([]*fetchRow, error) {
			f.asked = append(f.asked, uids)
			var rows []*fetchRow
			for _, id := range uids {
				if f.server[id] {
					rows = append(rows, &fetchRow{id, "server"})
				}
			}
			return rows, fail("server")
		})
	return f
}

func describeRows(rows []*fetchRow) []string {
	var got []string
	for _, r := range rows {
		got = append(got, r.ID+":"+r.From)
	}
	return got
}

func (f *fetchFixture) want(what string, got, want any) {
	f.t.Helper()
	if !reflect.DeepEqual(got, want) {
		f.t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

func TestFetchWithPagination_ReturnsOnePageInIDListOrder(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e"}
	tests := []struct {
		name          string
		offset, limit int
		want          []string
	}{
		{"first page", 0, 2, []string{"a:local", "b:local"}},
		{"middle page", 2, 2, []string{"c:local", "d:local"}},
		{"last page is shorter", 4, 2, []string{"e:local"}},
		{"exactly to the end", 3, 2, []string{"d:local", "e:local"}},
		{"larger than the list", 0, 100, []string{"a:local", "b:local", "c:local", "d:local", "e:local"}},
		{"offset at the end", 5, 2, nil},
		{"zero limit", 1, 0, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFetchFixture(t, ids, ids...)
			rows, err := f.fetcher.FetchWithPagination(context.Background(), tt.offset, tt.limit)
			if err != nil {
				t.Fatal(err)
			}
			f.want("rows", describeRows(rows), tt.want)
			f.want("server requests", len(f.asked), 0)
		})
	}
}

func TestFetchWithPagination_Errors(t *testing.T) {
	f := newFetchFixture(t, []string{"a"}, "a")
	if _, err := f.fetcher.FetchWithPagination(context.Background(), 2, 1); err == nil {
		t.Fatal("an offset beyond the list must be an error")
	}
	f.failOn = "local"
	if _, err := f.fetcher.FetchWithPagination(context.Background(), 0, 1); err == nil {
		t.Fatal("the local error was lost")
	}
	f = newFetchFixture(t, nil)
	if _, err := f.fetcher.FetchWithPagination(context.Background(), 0, 1); !errs.ErrRecordNotFound.Is(err) {
		t.Fatalf("a list that was never synced: got %v, want ErrRecordNotFound", err)
	}
}

func TestFetchMissingAndFillLocal_AsksOnlyForMissingRowsAndStoresThem(t *testing.T) {
	f := newFetchFixture(t, []string{"a", "b", "c", "d"}, "b", "d")
	rows, err := f.fetcher.FetchMissingAndFillLocal(context.Background(), []string{"a", "b", "c", "d"})
	if err != nil {
		t.Fatal(err)
	}
	f.want("rows", describeRows(rows), []string{"a:server", "b:local", "c:server", "d:local"})
	f.want("asked", f.asked, [][]string{{"a", "c"}})
	f.want("stored", f.inserted, []string{"a", "c"})
}

func TestFetchMissingAndFillLocal_Branches(t *testing.T) {
	tests := []struct {
		name     string
		prepare  func(*fetchFixture)
		uids     []string
		want     []string
		requests int
		stored   []string
		wantErr  bool
	}{
		{"no IDs", nil, nil, nil, 0, nil, false},
		{"everything is local", nil, []string{"b"}, []string{"b:local"}, 0, nil, false},
		{"unknown to the server too", nil, []string{"b", "ghost"}, []string{"b:local"}, 1, nil, false},
		{"local copy is complete", func(f *fetchFixture) { f.localOnly = true }, []string{"a", "b"}, []string{"b:local"}, 0, nil, false},
		{"local error", func(f *fetchFixture) { f.failOn = "local" }, []string{"a"}, nil, 0, nil, true},
		{"server error", func(f *fetchFixture) { f.failOn = "server" }, []string{"a", "b"}, nil, 1, nil, true},
		{"store error", func(f *fetchFixture) { f.failOn = "insert" }, []string{"a", "b"}, nil, 1, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFetchFixture(t, []string{"a", "b"}, "b")
			if tt.prepare != nil {
				tt.prepare(f)
			}
			rows, err := f.fetcher.FetchMissingAndFillLocal(context.Background(), tt.uids)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v", err)
			}
			f.want("rows", describeRows(rows), tt.want)
			f.want("requests", len(f.asked), tt.requests)
			f.want("stored", f.inserted, tt.stored)
		})
	}
}

func TestFetchMissingAndCombineLocal_NeverStores(t *testing.T) {
	tests := []struct {
		name     string
		prepare  func(*fetchFixture)
		uids     []string
		want     []string
		requests int
		wantErr  bool
	}{
		{"no IDs", nil, nil, nil, 0, false},
		{"local and server rows", nil, []string{"a", "b"}, []string{"b:local", "a:server"}, 1, false},
		{"everything is local", nil, []string{"b"}, []string{"b:local"}, 0, false},
		{"unknown to the server too", nil, []string{"ghost"}, nil, 1, false},
		{"local copy is complete", func(f *fetchFixture) { f.localOnly = true }, []string{"a", "b"}, []string{"b:local"}, 0, false},
		{"local error", func(f *fetchFixture) { f.failOn = "local" }, []string{"a"}, nil, 0, true},
		{"server error", func(f *fetchFixture) { f.failOn = "server" }, []string{"a", "b"}, nil, 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFetchFixture(t, []string{"a", "b"}, "b")
			if tt.prepare != nil {
				tt.prepare(f)
			}
			rows, err := f.fetcher.FetchMissingAndCombineLocal(context.Background(), tt.uids)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v", err)
			}
			f.want("rows", describeRows(rows), tt.want)
			f.want("requests", len(f.asked), tt.requests)
			f.want("stored", f.inserted, []string(nil))
		})
	}
}

func TestFetchWithPaginationV2_ReportsTheEndOfTheList(t *testing.T) {
	ids := []string{"a", "b", "c"}
	tests := []struct {
		name          string
		local         []string
		failOn        string
		offset, limit int
		want          []string
		isEnd         bool
		wantErr       bool
	}{
		{"more pages follow", ids, "", 0, 2, []string{"b:local", "a:local"}, false, false},
		{"last page is shorter", ids, "", 2, 2, []string{"c:local"}, true, false},
		{"last page is full", ids, "", 1, 2, []string{"c:local", "b:local"}, true, false},
		{"missing rows are filled", []string{"a"}, "", 0, 3, []string{"a:local", "b:server", "c:server"}, true, false},
		{"offline: local rows, not the end", []string{"a"}, "server", 0, 3, []string{"a:local"}, false, false},
		{"offset beyond the list", ids, "", 4, 1, nil, false, true},
		{"local error", ids, "local", 0, 1, nil, false, true},
		{"store error", nil, "insert", 0, 1, nil, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFetchFixture(t, ids, tt.local...)
			f.failOn = tt.failOn
			rows, isEnd, err := f.fetcher.FetchWithPaginationV2(context.Background(), tt.offset, tt.limit)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v", err)
			}
			f.want("rows", describeRows(rows), tt.want)
			f.want("isEnd", isEnd, tt.isEnd)
		})
	}
	f := newFetchFixture(t, nil)
	if _, _, err := f.fetcher.FetchWithPaginationV2(context.Background(), 0, 1); !errs.ErrRecordNotFound.Is(err) {
		t.Fatalf("a list that was never synced: got %v, want ErrRecordNotFound", err)
	}
}

// offset and count come from the app (GetFriendListPage, GetJoinedGroupListPage, GetGroupMemberList).
func TestFetchWithPagination_NegativeArgumentsAreRejected(t *testing.T) {
	tests := []struct {
		name          string
		offset, limit int
	}{
		{"negative offset", -1, 2},
		{"negative count", 1, -1},
		{"smallest count", 0, math.MinInt32},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFetchFixture(t, []string{"a", "b"}, "a", "b")
			if _, err := f.fetcher.FetchWithPagination(context.Background(), tt.offset, tt.limit); !sdkerrs.ErrArgs.Is(err) {
				t.Fatalf("err = %v, want ErrArgs", err)
			}
			if _, _, err := f.fetcher.FetchWithPaginationV2(context.Background(), tt.offset, tt.limit); !sdkerrs.ErrArgs.Is(err) {
				t.Fatalf("V2: err = %v, want ErrArgs", err)
			}
		})
	}
}

func TestFetchWithPagination_HugeCountReturnsTheRest(t *testing.T) {
	f := newFetchFixture(t, []string{"a", "b"}, "a", "b")
	rows, err := f.fetcher.FetchWithPagination(context.Background(), 1, math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	f.want("rows", len(rows), 1)
	rows, isEnd, err := f.fetcher.FetchWithPaginationV2(context.Background(), 1, math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	f.want("V2 rows", len(rows), 1)
	f.want("isEnd", isEnd, true)
}
