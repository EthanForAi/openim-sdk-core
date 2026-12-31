package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/version"
	"github.com/openimsdk/tools/errs"
)

const (
	ldbUser     = "self"
	ldbFileName = "OpenIM_" + constant.BigVersion + "_" + ldbUser + ".db"
)

// ldbOpen opens the database of a user in dir and closes it when the test ends.
func ldbOpen(t *testing.T, dir, userID string) *DataBase {
	t.Helper()
	d, err := NewDataBase(context.Background(), userID, dir, 0)
	if err != nil {
		t.Fatalf("NewDataBase(%q): %v", userID, err)
	}
	t.Cleanup(func() { _ = d.Close(context.Background()) })
	return d
}

// ldbTemplate is the file of a new, empty database, created once by NewDataBase.
var ldbTemplate []byte

// ldbNew returns an empty database. It copies the template and turns off disk syncs, so that the tests stay fast on a slow
// or busy disk. Tests about creating or upgrading a database use ldbOpen instead.
func ldbNew(t *testing.T) *DataBase {
	t.Helper()
	if ldbTemplate == nil {
		dir := t.TempDir()
		d := ldbOpen(t, dir, ldbUser)
		ldbNoErr(t, d.Close(context.Background()))
		data, err := os.ReadFile(filepath.Join(dir, ldbFileName))
		ldbNoErr(t, err)
		ldbTemplate = data
	}
	dir := t.TempDir()
	ldbNoErr(t, os.WriteFile(filepath.Join(dir, ldbFileName), ldbTemplate, 0o600))
	d := ldbOpen(t, dir, ldbUser)
	pool, err := d.conn.DB()
	ldbNoErr(t, err)
	pool.SetMaxIdleConns(3) // keep all three connections, the setting is per connection
	ctx := context.Background()
	conns := make([]*sql.Conn, 3)
	for i := range conns {
		conns[i], err = pool.Conn(ctx)
		ldbNoErr(t, err)
		_, err = conns[i].ExecContext(ctx, "PRAGMA synchronous = OFF")
		ldbNoErr(t, err)
	}
	for _, c := range conns {
		ldbNoErr(t, c.Close())
	}
	return d
}

func ldbNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func ldbWantErr(t *testing.T, err error, part string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), part) {
		t.Fatalf("error = %v, want one containing %q", err, part)
	}
}

func ldbEqual[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func ldbIDs[T any](t *testing.T, what string, rows []T, id func(T) string, want ...string) {
	t.Helper()
	got := make([]string, 0, len(rows))
	for _, r := range rows {
		got = append(got, id(r))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func ldbSorted(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

func ldbHasIndex(t *testing.T, d *DataBase, name string) bool {
	t.Helper()
	var n int64
	ldbNoErr(t, d.conn.Raw("SELECT count(*) FROM sqlite_master WHERE type='index' AND name=?", name).Scan(&n).Error)
	return n == 1
}

func TestLocalDBInit_CreatesTablesAndRecordsVersion(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := ldbOpen(t, dir, ldbUser)
	if _, err := os.Stat(filepath.Join(dir, "OpenIM_v3_"+ldbUser+".db")); err != nil {
		t.Fatalf("database file: %v", err)
	}
	tables, err := d.GetExistTables(ctx)
	ldbNoErr(t, err)
	for _, name := range []string{
		"local_app_sdk_version", "local_friends", "local_groups", "local_group_members", "local_users", "local_blacks",
		"local_conversations", "local_notification_seqs", "local_chat_logs", "local_uploads", "local_stranger",
		"local_sending_messages", "local_sync_version",
	} {
		if !slices.Contains(tables, name) {
			t.Errorf("table %s was not created; have %v", name, tables)
		}
		if !d.tableChecker.HasTable(name) {
			t.Errorf("table %s is not cached", name)
		}
	}
	v, err := d.GetAppSDKVersion(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "version", v.Version, version.Version)
	ldbEqual(t, "installed on a new database", v.Installed, false)
	ldbEqual(t, "visible order index", ldbHasIndex(t, d, "idx_local_conversations_visible_order"), true)
}

func TestLocalDBInit_Failures(t *testing.T) {
	ctx := context.Background()
	if _, err := NewDataBase(ctx, "", t.TempDir(), 0); err == nil {
		t.Error("empty user ID accepted")
	}
	if _, err := NewDataBase(ctx, ldbUser, filepath.Join(t.TempDir(), "missing"), 0); err == nil {
		t.Error("missing directory accepted")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "OpenIM_v3_"+ldbUser+".db")
	garbage := []byte(strings.Repeat("this is not a database file. ", 200))
	ldbNoErr(t, os.WriteFile(path, garbage, 0o600))
	if _, err := NewDataBase(ctx, ldbUser, dir, 0); err == nil {
		t.Error("corrupt file accepted")
	}
	after, err := os.ReadFile(path)
	ldbNoErr(t, err)
	ldbEqual(t, "corrupt file is left untouched", string(after), string(garbage))
}

func TestLocalDBInit_ReopenKeepsData(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := ldbOpen(t, dir, ldbUser)
	ldbNoErr(t, d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: "f1", Remark: "r"}))
	ldbNoErr(t, d.BatchInsertMessageList(ctx, "sg_1", []*model_struct.LocalChatLog{{ClientMsgID: "m1", Seq: 7}}))
	ldbNoErr(t, d.SetAppSDKVersion(ctx, &model_struct.LocalAppSDKVersion{Installed: true}))
	ldbNoErr(t, d.Close(ctx))

	d = ldbOpen(t, dir, ldbUser)
	f, err := d.GetFriendInfoByFriendUserID(ctx, "f1")
	ldbNoErr(t, err)
	ldbEqual(t, "remark", f.Remark, "r")
	// The per-conversation table must be found again instead of being created a second time.
	seq, err := d.CheckConversationNormalMsgSeq(ctx, "sg_1")
	ldbNoErr(t, err)
	ldbEqual(t, "max seq", seq, int64(7))
	ldbNoErr(t, d.BatchInsertMessageList(ctx, "sg_1", []*model_struct.LocalChatLog{{ClientMsgID: "m2", Seq: 8}}))
	v, err := d.GetAppSDKVersion(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "installed", v.Installed, true)
}

func TestLocalDBInit_UsersAreIsolated(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ids := []string{"alice", "bob", "Alice Smith", "用户1", "a%b", "a#b", "a.b@example.com", "a'b"}
	for _, id := range ids {
		d := ldbOpen(t, dir, id)
		ldbNoErr(t, d.InsertLoginUser(ctx, &model_struct.LocalUser{UserID: id, Nickname: "nick-" + id}))
	}
	for _, id := range ids {
		d := ldbOpen(t, dir, id)
		u, err := d.GetLoginUser(ctx, id)
		ldbNoErr(t, err)
		ldbEqual(t, "nickname", u.Nickname, "nick-"+id)
		for _, other := range ids {
			if other == id {
				continue
			}
			if _, err := d.GetLoginUser(ctx, other); !errs.ErrRecordNotFound.Is(errs.Unwrap(err)) {
				t.Fatalf("%q sees the row of %q: %v", id, other, err)
			}
		}
	}
}

// KNOWN ISSUE, current behavior. The path is used as an SQLite DSN, which cuts everything after "?".
// Right behavior: user IDs that contain "?" get their own file, so one account cannot read another's data.
func TestKnownIssue_LocalDBUserIDsWithQuestionMarkShareOneFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first := ldbOpen(t, dir, "alice?1")
	ldbNoErr(t, first.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: "alice?1", FriendUserID: "secret"}))
	ldbNoErr(t, first.Close(ctx))
	second := ldbOpen(t, dir, "alice?2")
	n, err := second.GetFriendListCount(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "friends of alice?1 seen by alice?2", n, int64(1))
}

func TestLocalDBInit_UpgradeFromOlderVersion(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := ldbOpen(t, dir, ldbUser)
	ldbNoErr(t, d.InsertConversation(ctx, &model_struct.LocalConversation{ConversationID: "c1", LatestMsgSendTime: 5}))
	ldbNoErr(t, d.conn.Exec("UPDATE local_app_sdk_version SET version='3.7.0', installed=1").Error)
	ldbNoErr(t, d.conn.Exec("DROP INDEX idx_local_conversations_visible_order").Error)
	ldbNoErr(t, d.Close(ctx))

	d = ldbOpen(t, dir, ldbUser)
	v, err := d.GetAppSDKVersion(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "version after upgrade", v.Version, version.Version)
	ldbEqual(t, "installed flag survives the upgrade", v.Installed, true)
	var rows int64
	ldbNoErr(t, d.conn.Model(&model_struct.LocalAppSDKVersion{}).Count(&rows).Error)
	ldbEqual(t, "version rows", rows, int64(1))
	ldbEqual(t, "index restored", ldbHasIndex(t, d, "idx_local_conversations_visible_order"), true)
	c, err := d.GetConversation(ctx, "c1")
	ldbNoErr(t, err)
	ldbEqual(t, "conversation kept", c.LatestMsgSendTime, int64(5))
}

func TestLocalDBInit_LegacyDatabaseWithoutVersionGetsNewColumns(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "OpenIM_v3_"+ldbUser+".db")
	raw, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	ldbNoErr(t, err)
	ldbNoErr(t, raw.Exec("CREATE TABLE local_friends (owner_user_id varchar(64), friend_user_id varchar(64), remark varchar(255), PRIMARY KEY (owner_user_id, friend_user_id))").Error)
	ldbNoErr(t, raw.Exec("INSERT INTO local_friends VALUES ('self','f1','old remark')").Error)
	sqlDB, err := raw.DB()
	ldbNoErr(t, err)
	ldbNoErr(t, sqlDB.Close())

	d := ldbOpen(t, dir, ldbUser)
	f, err := d.GetFriendInfoByFriendUserID(ctx, "f1")
	ldbNoErr(t, err)
	ldbEqual(t, "remark", f.Remark, "old remark")
	f.IsPinned = true
	ldbNoErr(t, d.UpdateFriend(ctx, f))
	f, err = d.GetFriendInfoByFriendUserID(ctx, "f1")
	ldbNoErr(t, err)
	ldbEqual(t, "new column is usable", f.IsPinned, true)
	v, err := d.GetAppSDKVersion(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "version", v.Version, version.Version)
}

// KNOWN ISSUE, current behavior. The index is only ensured when the recorded version differs, and the version
// string did not change in the release that added it. Right behavior: a database without the index gets it on open.
func TestKnownIssue_LocalDBSameVersionDatabaseNeverGetsOrderIndex(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := ldbOpen(t, dir, ldbUser)
	ldbNoErr(t, d.conn.Exec("DROP INDEX idx_local_conversations_visible_order").Error)
	ldbNoErr(t, d.Close(ctx))
	d = ldbOpen(t, dir, ldbUser)
	ldbEqual(t, "index present after reopening", ldbHasIndex(t, d, "idx_local_conversations_visible_order"), false)
}

func TestLocalDBClose_LaterCallsFailInsteadOfHanging(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.Close(ctx))
	ldbNoErr(t, d.Close(ctx))
	if err := d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: "f"}); err == nil {
		t.Error("insert succeeded on a closed database")
	}
	if _, err := d.GetAllConversations(ctx); err == nil {
		t.Error("query succeeded on a closed database")
	}
	if _, err := d.GetMessage(ctx, "sg_1", "m"); err == nil {
		t.Error("table creation succeeded on a closed database")
	}
	ldbEqual(t, "failed table is not cached", d.tableChecker.HasTable("chat_logs_sg_1"), false)
}

func TestLocalDBClose_WhileInUse(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	started := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; ; n++ {
				err := d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: fmt.Sprintf("%d-%d", i, n)})
				if n == 0 {
					started <- struct{}{}
				}
				if err != nil {
					return // closed
				}
			}
		}(i)
	}
	for i := 0; i < 8; i++ {
		<-started
	}
	ldbNoErr(t, d.Close(ctx))
	wg.Wait()
}

func TestLocalDBContext_CanceledWriteChangesNothing(t *testing.T) {
	d := ldbNew(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: "f"}); !errors.Is(errs.Unwrap(err), context.Canceled) {
		t.Fatalf("canceled insert: %v", err)
	}
	n, err := d.GetFriendListCount(context.Background())
	ldbNoErr(t, err)
	ldbEqual(t, "friends", n, int64(0))
}

func TestLocalDBConcurrency_TableCreationAndCounters(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.InsertConversation(ctx, &model_struct.LocalConversation{ConversationID: "c"}))
	const workers, rounds = 12, 5
	var wg sync.WaitGroup
	errCh := make(chan error, workers*rounds*3)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				// Every round all workers race to create the same new table.
				conv := fmt.Sprintf("sg_%d", r)
				errCh <- d.BatchInsertMessageList(ctx, conv, []*model_struct.LocalChatLog{{ClientMsgID: fmt.Sprint(w), Seq: int64(w + 1)}})
				errCh <- d.IncrConversationUnreadCount(ctx, "c")
				_, err := d.GetMessageList(ctx, conv, 100, 0, 0, "", false)
				errCh <- err
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		ldbNoErr(t, err)
	}
	c, err := d.GetConversation(ctx, "c")
	ldbNoErr(t, err)
	ldbEqual(t, "unread count", c.UnreadCount, int32(workers*rounds))
	for r := 0; r < rounds; r++ {
		msgs, err := d.GetMessageList(ctx, fmt.Sprintf("sg_%d", r), 100, 0, 0, "", false)
		ldbNoErr(t, err)
		ldbEqual(t, "messages", len(msgs), workers)
	}
}

func TestLocalDBAppSDKVersion_SetAndGet(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.conn.Exec("DELETE FROM local_app_sdk_version").Error)
	if _, err := d.GetAppSDKVersion(ctx); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("missing version row: %v", err)
	}
	ldbNoErr(t, d.SetAppSDKVersion(ctx, &model_struct.LocalAppSDKVersion{Version: "1.0.0"}))
	ldbNoErr(t, d.SetAppSDKVersion(ctx, &model_struct.LocalAppSDKVersion{Installed: true}))
	v, err := d.GetAppSDKVersion(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "row", *v, model_struct.LocalAppSDKVersion{Version: "1.0.0", Installed: true})
	ldbNoErr(t, d.SetAppSDKVersion(ctx, &model_struct.LocalAppSDKVersion{Version: "2.0.0"}))
	v, err = d.GetAppSDKVersion(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "row", *v, model_struct.LocalAppSDKVersion{Version: "2.0.0", Installed: true})
}
