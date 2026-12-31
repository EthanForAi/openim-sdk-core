package syncer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/db_interface"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/tools/errs"
)

// Tests for the version based incremental sync. The version record lives in a real SQLite file.

const (
	verTable  = "rows"
	verEntity = "me"
)

type verGroup struct{ Name string }

type verResp struct {
	VersionID   string
	Version     uint64
	Full        bool
	Delete      []string
	Insert      []*syncRow
	Update      []*syncRow
	SortVersion uint64
	Group       *verGroup
}

type verFixture struct {
	t        *testing.T
	db       db_interface.VersionSyncModel
	local    map[string]string
	fullIDs  []string
	server   *verResp // answer of the incremental API
	asked    []model_struct.LocalVersionSync
	fullSync int
	fullID   int
	extra    []string
	failOn   string
}

// verDBFile is an empty database with all tables. Copying it is much faster than creating the tables for
// every test, which waits for the disk about twenty times.
var verDBFile = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "openim-test")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	database, err := db.NewDataBase(context.Background(), verEntity, dir, 1)
	if err != nil {
		return nil, err
	}
	if err := database.Close(context.Background()); err != nil {
		return nil, err
	}
	return os.ReadFile(verDBPath(dir))
})

func verDBPath(dir string) string {
	return filepath.Join(dir, "OpenIM_"+constant.BigVersion+"_"+verEntity+".db")
}

func verOpenDB(t *testing.T) *db.DataBase {
	t.Helper()
	file, err := verDBFile()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(verDBPath(dir), file, 0o600); err != nil {
		t.Fatal(err)
	}
	database, err := db.NewDataBase(context.Background(), verEntity, dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	return database
}

func newVerFixture(t *testing.T) *verFixture {
	t.Helper()
	database := verOpenDB(t)
	return &verFixture{t: t, db: database, local: map[string]string{}}
}

func (f *verFixture) fail(step string) error {
	if f.failOn == step {
		return errors.New(step + " failed")
	}
	return nil
}

// store saves a version record and the rows it lists.
func (f *verFixture) store(versionID string, version uint64, ids ...string) {
	f.t.Helper()
	for _, id := range ids {
		f.local[id] = "old"
	}
	if err := f.db.SetVersionSync(context.Background(), &model_struct.LocalVersionSync{
		Table: verTable, EntityID: verEntity, VersionID: versionID, Version: version, UIDList: ids}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *verFixture) record() *model_struct.LocalVersionSync {
	f.t.Helper()
	lvs, err := f.db.GetVersionSync(context.Background(), verTable, verEntity)
	if err != nil {
		if errs.ErrRecordNotFound.Is(err) {
			return nil
		}
		f.t.Fatal(err)
	}
	return lvs
}

func (f *verFixture) wantRecord(versionID string, version uint64, ids ...string) {
	f.t.Helper()
	lvs := f.record()
	if lvs == nil {
		f.t.Fatal("no version record")
	}
	if lvs.VersionID != versionID || lvs.Version != version {
		f.t.Fatalf("version is %s/%d, want %s/%d", lvs.VersionID, lvs.Version, versionID, version)
	}
	got := []string(lvs.UIDList)
	if len(got) != 0 || len(ids) != 0 {
		wantEqual(f.t, "id list", got, ids)
	}
}

// synchronizer builds the synchronizer; pushed is the content of a notification, or nil.
func (f *verFixture) synchronizer(pushed *verResp) *VersionSynchronizer[*syncRow, *verResp] {
	s := &VersionSynchronizer[*syncRow, *verResp]{
		Ctx: context.Background(), DB: f.db, TableName: verTable, EntityID: verEntity,
		Key: func(r *syncRow) string { return r.ID },
		Local: func() ([]*syncRow, error) {
			var rows []*syncRow
			for id, name := range f.local {
				rows = append(rows, &syncRow{ID: id, Name: name})
			}
			return rows, f.fail("local")
		},
		Server: func(v *model_struct.LocalVersionSync) (*verResp, error) {
			f.asked = append(f.asked, *v)
			return f.server, f.fail("server")
		},
		Full:    func(r *verResp) bool { return r.Full },
		Version: func(r *verResp) (string, uint64) { return r.VersionID, r.Version },
		Delete:  func(r *verResp) []string { return r.Delete },
		Update:  func(r *verResp) []*syncRow { return r.Update },
		Insert:  func(r *verResp) []*syncRow { return r.Insert },
		Syncer: func(server, _ []*syncRow) error {
			if err := f.fail("syncer"); err != nil {
				return err
			}
			f.local = map[string]string{}
			for _, r := range server {
				f.local[r.ID] = r.Name
			}
			return nil
		},
		FullSyncer: func(context.Context) error {
			f.fullSync++
			if err := f.fail("full syncer"); err != nil {
				return err
			}
			f.local = map[string]string{}
			for _, id := range f.fullIDs {
				f.local[id] = "full"
			}
			return nil
		},
		FullID: func(context.Context) ([]string, error) {
			f.fullID++
			return f.fullIDs, f.fail("full id")
		},
		ExtraData: func(r *verResp) any { return r.Group },
		ExtraDataProcessor: func(_ context.Context, data any) error {
			f.extra = append(f.extra, data.(*verGroup).Name)
			return f.fail("extra")
		},
		IDOrderChanged: func(r *verResp) bool { return r.SortVersion > 0 },
	}
	if pushed != nil {
		s.ServerVersion = func() *verResp { return pushed }
	}
	return s
}

func TestIncrementalSync_FirstSyncDownloadsEverything(t *testing.T) {
	f := newVerFixture(t)
	f.fullIDs = []string{"b", "a"}
	f.server = &verResp{VersionID: "v1", Version: 7, Full: true}
	if err := f.synchronizer(nil).IncrementalSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "asked with", []any{len(f.asked), f.asked[0].VersionID, f.asked[0].Version}, []any{1, "", uint64(0)})
	wantEqual(t, "full syncs", f.fullSync, 1)
	wantEqual(t, "rows", f.local, map[string]string{"a": "full", "b": "full"})
	f.wantRecord("v1", 7, "b", "a")
}

func TestIncrementalSync_AppliesTheDifference(t *testing.T) {
	tests := []struct {
		name  string
		resp  *verResp
		rows  map[string]string
		ids   []string
		extra []string
	}{
		{"insert", &verResp{Insert: rowsOf("c=new")}, map[string]string{"a": "old", "b": "old", "c": "new"}, []string{"a", "b", "c"}, nil},
		{"update", &verResp{Update: rowsOf("a=new")}, map[string]string{"a": "new", "b": "old"}, []string{"a", "b"}, nil},
		{"update of a row that is missing locally", &verResp{Update: rowsOf("z=new")}, map[string]string{"a": "old", "b": "old", "z": "new"}, []string{"a", "b", "z"}, nil},
		{"insert of a row that is already there", &verResp{Insert: rowsOf("a=new")}, map[string]string{"a": "new", "b": "old"}, []string{"a", "b"}, nil},
		{"delete", &verResp{Delete: []string{"a"}}, map[string]string{"b": "old"}, []string{"b"}, nil},
		{"delete all", &verResp{Delete: []string{"a", "b"}}, map[string]string{}, nil, nil},
		{"delete of an unknown row", &verResp{Delete: []string{"z"}}, map[string]string{"a": "old", "b": "old"}, []string{"a", "b"}, nil},
		{"all together", &verResp{Delete: []string{"b"}, Update: rowsOf("a=new"), Insert: rowsOf("c=new")}, map[string]string{"a": "new", "c": "new"}, []string{"a", "c"}, nil},
		{"only extra data", &verResp{Group: &verGroup{"g"}}, map[string]string{"a": "old", "b": "old"}, []string{"a", "b"}, []string{"g"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newVerFixture(t)
			f.store("v1", 3, "a", "b")
			tt.resp.VersionID, tt.resp.Version = "v1", 9
			f.server = tt.resp
			if err := f.synchronizer(nil).IncrementalSync(); err != nil {
				t.Fatal(err)
			}
			wantEqual(t, "asked with", []any{f.asked[0].VersionID, f.asked[0].Version}, []any{"v1", uint64(3)})
			wantEqual(t, "rows", f.local, tt.rows)
			wantEqual(t, "extra data", f.extra, tt.extra)
			wantEqual(t, "full downloads", f.fullSync+f.fullID, 0)
			f.wantRecord("v1", 9, tt.ids...)
		})
	}
}

func TestIncrementalSync_EqualVersionsChangeNothing(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 3, "a")
	f.failOn = "syncer" // fails the test if the rows are touched
	f.server = &verResp{VersionID: "v1", Version: 3}
	if err := f.synchronizer(nil).IncrementalSync(); err != nil {
		t.Fatal(err)
	}
	f.wantRecord("v1", 3, "a")
	wantEqual(t, "extra data", f.extra, []string(nil))
}

func TestIncrementalSync_ServerVersionResetReplacesTheLocalCopy(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 90, "a", "b")
	f.fullIDs = []string{"c", "a"}
	f.server = &verResp{VersionID: "v2", Version: 1, Full: true} // new log, lower number
	if err := f.synchronizer(nil).IncrementalSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "rows", f.local, map[string]string{"a": "full", "c": "full"})
	f.wantRecord("v2", 1, "c", "a")
}

func TestIncrementalSync_SortChangeReloadsTheIDOrder(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 3, "a", "b")
	f.fullIDs = []string{"b", "a"}
	f.server = &verResp{VersionID: "v1", Version: 4, Update: rowsOf("b=owner"), SortVersion: 4}
	if err := f.synchronizer(nil).IncrementalSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "full syncs", f.fullSync, 0)
	f.wantRecord("v1", 4, "b", "a")
}

func TestIncrementalSync_UsesTheGivenResponseInsteadOfAsking(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 3, "a")
	if err := f.synchronizer(&verResp{VersionID: "v1", Version: 5, Insert: rowsOf("b=new")}).IncrementalSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "requests", len(f.asked), 0)
	f.wantRecord("v1", 5, "a", "b")
}

func TestIncrementalSync_FailureKeepsTheOldVersion(t *testing.T) {
	change := &verResp{VersionID: "v1", Version: 9, Insert: rowsOf("b=new"), Group: &verGroup{"g"}, SortVersion: 1}
	full := &verResp{VersionID: "v2", Version: 9, Full: true}
	tests := []struct {
		failOn string
		resp   *verResp
	}{
		{"server", change}, {"local", change}, {"syncer", change}, {"extra", change}, {"full id", change},
		{"full syncer", full}, {"full id", full},
	}
	for _, tt := range tests {
		t.Run(tt.failOn+" "+tt.resp.VersionID, func(t *testing.T) {
			f := newVerFixture(t)
			f.store("v1", 3, "a")
			f.server, f.failOn = tt.resp, tt.failOn
			if err := f.synchronizer(nil).IncrementalSync(); err == nil {
				t.Fatal("the error was lost")
			}
			f.wantRecord("v1", 3, "a")

			// The next try starts from the same version and repairs everything.
			f.failOn, f.fullIDs = "", []string{"a", "b"}
			if err := f.synchronizer(nil).IncrementalSync(); err != nil {
				t.Fatal(err)
			}
			f.wantRecord(tt.resp.VersionID, 9, "a", "b")
		})
	}
}

// brokenVersionDB cannot read the version record.
type brokenVersionDB struct{ db_interface.VersionSyncModel }

func (brokenVersionDB) GetVersionSync(context.Context, string, string) (*model_struct.LocalVersionSync, error) {
	return nil, errors.New("disk error")
}

func TestVersionSync_UnreadableVersionRecordIsAnError(t *testing.T) {
	f := newVerFixture(t)
	f.server = &verResp{VersionID: "v1", Version: 1, Full: true}
	f.db = brokenVersionDB{f.db}
	if err := f.synchronizer(nil).IncrementalSync(); err == nil {
		t.Fatal("IncrementalSync hid the error")
	}
	if err := f.synchronizer(f.server).IncrementalSync(); err == nil {
		t.Fatal("IncrementalSync with a given response hid the error")
	}
	if err := f.synchronizer(f.server).CheckVersionSync(); err == nil {
		t.Fatal("CheckVersionSync hid the error")
	}
	wantEqual(t, "requests", len(f.asked), 0)
	wantEqual(t, "full syncs", f.fullSync, 0)
}

func TestCheckVersionSync_NextVersionIsAppliedWithoutARequest(t *testing.T) {
	tests := []struct {
		name string
		resp *verResp
		rows map[string]string
		ids  []string
	}{
		{"insert", &verResp{Insert: rowsOf("c=new")}, map[string]string{"a": "old", "b": "old", "c": "new"}, []string{"a", "b", "c"}},
		{"update", &verResp{Update: rowsOf("b=new")}, map[string]string{"a": "old", "b": "new"}, []string{"a", "b"}},
		{"delete", &verResp{Delete: []string{"a"}}, map[string]string{"b": "old"}, []string{"b"}},
		{"extra data", &verResp{Group: &verGroup{"g"}}, map[string]string{"a": "old", "b": "old"}, []string{"a", "b"}},
		{"new order", &verResp{Update: rowsOf("b=owner"), SortVersion: 4}, map[string]string{"a": "old", "b": "owner"}, []string{"b", "a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newVerFixture(t)
			f.store("v1", 3, "a", "b")
			f.fullIDs = []string{"b", "a"}
			tt.resp.VersionID, tt.resp.Version = "v1", 4
			if err := f.synchronizer(tt.resp).CheckVersionSync(); err != nil {
				t.Fatal(err)
			}
			wantEqual(t, "requests", len(f.asked), 0)
			wantEqual(t, "rows", f.local, tt.rows)
			f.wantRecord("v1", 4, tt.ids...)
			if tt.resp.Group != nil {
				wantEqual(t, "extra data", f.extra, []string{"g"})
			}
		})
	}
}

func TestCheckVersionSync_ChoosesByVersion(t *testing.T) {
	tests := []struct {
		name      string
		versionID string
		version   uint64
		requests  int
		rows      []string
	}{
		{"same version again", "v1", 3, 0, []string{"a"}},
		{"older version arrives late", "v1", 2, 0, []string{"a"}},
		{"a version was missed", "v1", 5, 1, []string{"a", "missed"}},
		{"another version log", "v2", 4, 1, []string{"a", "missed"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newVerFixture(t)
			f.store("v1", 3, "a")
			f.server = &verResp{VersionID: tt.versionID, Version: 6, Insert: rowsOf("missed=x")}
			pushed := &verResp{VersionID: tt.versionID, Version: tt.version, Insert: rowsOf("pushed=x")}
			if err := f.synchronizer(pushed).CheckVersionSync(); err != nil {
				t.Fatal(err)
			}
			wantEqual(t, "requests", len(f.asked), tt.requests)
			var ids []string
			for id := range f.local {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			wantEqual(t, "rows", ids, tt.rows)
			if tt.requests == 0 {
				f.wantRecord("v1", 3, "a")
			} else {
				f.wantRecord(tt.versionID, 6, "a", "missed")
			}
		})
	}
}

func TestCheckVersionSync_FirstNotificationWithoutLocalRecordAsksTheServer(t *testing.T) {
	f := newVerFixture(t)
	f.fullIDs = []string{"a"}
	f.server = &verResp{VersionID: "v1", Version: 1, Full: true}
	if err := f.synchronizer(&verResp{VersionID: "v1", Version: 1, Insert: rowsOf("a=x")}).CheckVersionSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "requests", len(f.asked), 1)
	f.wantRecord("v1", 1, "a")
}

func TestCheckVersionSync_EmptyNotificationIsIgnored(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 3, "a")
	if err := f.synchronizer(&verResp{VersionID: "v1", Version: 9}).CheckVersionSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "requests", len(f.asked), 0)
	f.wantRecord("v1", 3, "a")
}

func TestCheckVersionSync_FailureKeepsTheOldVersion(t *testing.T) {
	for _, step := range []string{"local", "syncer", "extra", "full id"} {
		t.Run(step, func(t *testing.T) {
			f := newVerFixture(t)
			f.store("v1", 3, "a")
			f.failOn = step
			pushed := &verResp{VersionID: "v1", Version: 4, Insert: rowsOf("b=x"), Group: &verGroup{"g"}, SortVersion: 1}
			if err := f.synchronizer(pushed).CheckVersionSync(); err == nil {
				t.Fatal("the error was lost")
			}
			f.wantRecord("v1", 3, "a")
		})
	}
}

// KNOWN ISSUE, current behavior. SetVersionSync skips zero fields, and the server sends "null" when the
// list is empty, so after a full sync that finds nothing the old IDs stay in the record while the new
// version is saved. No later sync repairs it: a group that was left still counts as joined.
// The ID list should be empty.
func TestKnownIssue_FullSyncToEmptyKeepsOldIDs(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 3, "a", "b")
	f.fullIDs = nil
	f.server = &verResp{VersionID: "v2", Version: 5, Full: true}
	if err := f.synchronizer(nil).IncrementalSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "rows", f.local, map[string]string{})
	f.wantRecord("v2", 5, "a", "b")
}

// KNOWN ISSUE, current behavior. A pushed insert is appended to the ID list without checking that the ID
// is already there; IncrementalSync does check. It happens when the full ID list was read just after the
// version, so the next version repeats a member. A later delete removes only one copy, and the ID stays
// for ever. The list should hold every ID once.
func TestKnownIssue_PushedInsertDuplicatesTheID(t *testing.T) {
	f := newVerFixture(t)
	f.store("v1", 3, "a", "b")
	if err := f.synchronizer(&verResp{VersionID: "v1", Version: 4, Insert: rowsOf("b=x")}).CheckVersionSync(); err != nil {
		t.Fatal(err)
	}
	f.wantRecord("v1", 4, "a", "b", "b")
	if err := f.synchronizer(&verResp{VersionID: "v1", Version: 5, Delete: []string{"b"}}).CheckVersionSync(); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "rows", f.local, map[string]string{"a": "old"})
	f.wantRecord("v1", 5, "a", "b")
}
