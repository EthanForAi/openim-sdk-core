package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/tools/errs"
)

const ldbConv = "sg_100"

func ldbMsgID(m *model_struct.LocalChatLog) string { return m.ClientMsgID }

func ldbSeedMsgs(t *testing.T, d *DataBase, conv string, msgs ...*model_struct.LocalChatLog) {
	t.Helper()
	ldbNoErr(t, d.BatchInsertMessageList(context.Background(), conv, msgs))
}

func ldbGetMsg(t *testing.T, d *DataBase, conv, id string) *model_struct.LocalChatLog {
	t.Helper()
	m, err := d.GetMessage(context.Background(), conv, id)
	ldbNoErr(t, err)
	return m
}

func ldbFullMsg() *model_struct.LocalChatLog {
	return &model_struct.LocalChatLog{
		ClientMsgID: "m", ServerMsgID: "s", SendID: "a", RecvID: "b", SenderPlatformID: 1, SenderNickname: "nick",
		SenderFaceURL: "face", SessionType: 3, MsgFrom: 100, ContentType: 101, Content: "{\"content\":\"it's \\\"q\\\" 你好 😀\"}",
		IsRead: true, Status: 2, Seq: 1 << 40, SendTime: 1700000000123, CreateTime: 1700000000000,
		AttachedInfo: "{}", Ex: "ex", LocalEx: "local",
	}
}

func TestLocalDBMessage_InsertAndGetKeepsEveryField(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	want := *ldbFullMsg()
	ldbSeedMsgs(t, d, ldbConv, ldbFullMsg())
	ldbEqual(t, "by client ID", *ldbGetMsg(t, d, ldbConv, "m"), want)
	bySeq, err := d.GetMessageBySeq(ctx, ldbConv, 1<<40)
	ldbNoErr(t, err)
	ldbEqual(t, "by seq", *bySeq, want)

	if err := d.InsertMessage(ctx, ldbConv, ldbFullMsg()); err == nil {
		t.Error("duplicate client message ID accepted")
	}
	for name, get := range map[string]func() error{
		"client ID": func() error { _, err := d.GetMessage(ctx, ldbConv, "none"); return err },
		"seq":       func() error { _, err := d.GetMessageBySeq(ctx, ldbConv, 5); return err },
	} {
		if err := get(); !errors.Is(errs.Unwrap(err), gorm.ErrRecordNotFound) {
			t.Errorf("missing %s: %v", name, err)
		}
	}
}

func TestLocalDBMessage_TablePerConversation(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	// Writing without a table fails; the read paths create the table lazily.
	if err := d.InsertMessage(ctx, "sg_new", ldbFullMsg()); err == nil {
		t.Error("InsertMessage into a missing table succeeded")
	}
	ldbNoErr(t, d.BatchInsertMessageList(ctx, "sg_new", nil))
	ldbNoErr(t, d.InsertMessage(ctx, "sg_new", ldbFullMsg()))
	if err := d.BatchInsertMessageList(ctx, "sg_new", []*model_struct.LocalChatLog{}); err == nil {
		t.Error("empty non-nil list is expected to be reported by gorm")
	}
	list, err := d.GetMessageList(ctx, "sg_other", 10, 0, 0, "", false)
	ldbNoErr(t, err)
	ldbEqual(t, "messages of another conversation", len(list), 0)
	ldbEqual(t, "index on seq", ldbHasIndex(t, d, "index_seq_sg_new"), true)
	ldbEqual(t, "index on send_time", ldbHasIndex(t, d, "index_send_time_sg_new"), true)
}

func TestLocalDBMessage_ConversationIDWithSpecialCharacters(t *testing.T) {
	ctx := context.Background()
	for _, id := range []string{"si_用户_b", "sg_a-b", "si_a'b_c", "si_a@b_c", "sg_a%b", "sg_a;b", "sg_a#b/c", "SI_A_B"} {
		t.Run(id, func(t *testing.T) {
			d := ldbNew(t)
			ldbSeedMsgs(t, d, id, &model_struct.LocalChatLog{ClientMsgID: "m", Seq: 3})
			ldbEqual(t, "seq", ldbGetMsg(t, d, id, "m").Seq, int64(3))
			max, err := d.CheckConversationNormalMsgSeq(ctx, id)
			ldbNoErr(t, err)
			ldbEqual(t, "max seq", max, int64(3))
			ldbNoErr(t, d.InsertLoginUser(ctx, &model_struct.LocalUser{UserID: "u"}))
		})
	}
}

func TestLocalDBMessage_StoredForEveryConversationID(t *testing.T) {
	ctx := context.Background()
	for _, id := range []string{"si_john.doe_self", "si_john.m.doe_self", "si_john doe_self", "sg_a`b", `sg_a"b`, "sg_a``b", `sg_a""b`,
		"sg_`a`", `sg_"a"`, "sg_a?b", "sg_a?b??", "sg_a@name", "sg_a b AS c", "sg_[a]", `sg_a\b`, "sg_a\nb", "sg_a.b c`d\"e", ".", " ", "`", `"`, ""} {
		t.Run(id, func(t *testing.T) {
			dir := t.TempDir()
			d := ldbOpen(t, dir, ldbUser)
			ldbSeedMsgs(t, d, id, &model_struct.LocalChatLog{ClientMsgID: "m", SendID: "a", Seq: 3, SendTime: 5, Status: 2, ContentType: 101, Content: "x"})
			ldbUseConversation(t, d, id, "m", 3)
			// The table is found again after a restart.
			ldbNoErr(t, d.Close(ctx))
			d = ldbOpen(t, dir, ldbUser)
			ldbEqual(t, "seq", ldbGetMsg(t, d, id, "m").Seq, int64(3))
		})
	}
}

// ldbUseConversation calls every method that works on the message table of one conversation and does not delete.
func ldbUseConversation(t *testing.T, d *DataBase, id, msgID string, seq int64) {
	t.Helper()
	ctx := context.Background()
	one := func(what string, list []*model_struct.LocalChatLog, err error) {
		t.Helper()
		ldbNoErr(t, err)
		ldbIDs(t, what, list, ldbMsgID, msgID)
	}
	maxSeq := func(what string, got int64, err error) {
		t.Helper()
		ldbNoErr(t, err)
		ldbEqual(t, what, got, seq)
	}
	ldbNoErr(t, d.InsertMessage(ctx, id, &model_struct.LocalChatLog{ClientMsgID: "tmp", SendID: ldbUser, Status: 1}))
	ldbNoErr(t, d.UpdateMessageTimeAndStatus(ctx, id, "tmp", "s", 1, 3))
	ldbNoErr(t, d.DeleteConversationMsgs(ctx, id, []string{"tmp"}))
	ldbNoErr(t, d.DeleteConversationMsgsBySeqs(ctx, id, []int64{99}))
	ldbNoErr(t, d.UpdateMessage(ctx, id, &model_struct.LocalChatLog{ClientMsgID: msgID, Ex: "e"}))
	ldbNoErr(t, d.UpdateMessageBySeq(ctx, id, &model_struct.LocalChatLog{Seq: seq, Ex: "e"}))
	ldbNoErr(t, d.UpdateColumnsMessage(ctx, id, msgID, map[string]any{"local_ex": "l"}))
	ldbNoErr(t, d.UpdateMsgSenderFaceURLAndSenderNickname(ctx, id, "a", "f", "n"))
	unread, err := d.GetUnreadMessage(ctx, id)
	one("unread", unread, err)
	n, err := d.MarkConversationMessageAsReadBySeqs(ctx, id, []int64{seq})
	ldbNoErr(t, err)
	ldbEqual(t, "marked by seq", n, int64(1))
	ldbNoErr(t, d.UpdateColumnsMessage(ctx, id, msgID, map[string]any{"is_read": false}))
	n, err = d.MarkConversationMessageAsReadDB(ctx, id, []string{msgID})
	ldbNoErr(t, err)
	ldbEqual(t, "marked by ID", n, int64(1))
	ldbNoErr(t, d.UpdateColumnsMessage(ctx, id, msgID, map[string]any{"is_read": false}))
	n, err = d.MarkConversationAllMessageAsRead(ctx, id)
	ldbNoErr(t, err)
	ldbEqual(t, "all marked", n, int64(1))

	bySeq, err := d.GetMessageBySeq(ctx, id, seq)
	ldbNoErr(t, err)
	ldbEqual(t, "by seq", bySeq.ClientMsgID+bySeq.SenderNickname, msgID+"n")
	latest, err := d.GetLatestValidServerMessage(ctx, id, 0, false)
	ldbNoErr(t, err)
	ldbEqual(t, "latest valid", latest.ClientMsgID, msgID)
	for _, reverse := range []bool{false, true} {
		list, err := d.GetMessageList(ctx, id, 9, 0, 0, "", reverse)
		one("list", list, err)
		list, err = d.GetLatestActiveMessage(ctx, id, reverse)
		one("latest active", list, err)
	}
	list, err := d.GetMessageList(ctx, id, 9, 9, 9, "z", false)
	one("page", list, err)
	list, err = d.GetMessagesByClientMsgIDs(ctx, id, []string{msgID})
	one("by IDs", list, err)
	list, err = d.GetMessagesBySeqs(ctx, id, []int64{seq})
	one("by seqs", list, err)
	list, err = d.SearchAllMessageByContentType(ctx, id, 101)
	one("by type", list, err)
	list, err = d.SearchMessageByContentType(ctx, []int{101}, nil, id, 0, 99, 0, 9)
	one("search by type", list, err)
	list, err = d.SearchMessageByKeyword(ctx, []int{101}, nil, []string{"x"}, 0, id, 0, 99, 0, 9)
	one("search by keyword", list, err)
	list, err = d.SearchMessageByContentTypeAndKeyword(ctx, []int{101}, id, nil, []string{"x"}, 0, 0, 99)
	one("search by both", list, err)
	got, err := d.GetConversationNormalMsgSeq(ctx, id)
	maxSeq("max seq", got, err)
	got, err = d.CheckConversationNormalMsgSeq(ctx, id)
	maxSeq("checked max seq", got, err)
	got, err = d.GetConversationPeerNormalMsgSeq(ctx, id)
	maxSeq("peer max seq", got, err)
}

func TestLocalDBMessage_ConversationIDCannotRunSQL(t *testing.T) {
	ctx := context.Background()
	for _, id := range []string{
		`sg_x" (a); DELETE FROM local_friends; --`,
		`sg_x"; DELETE FROM local_friends; --`,
		"sg_x` ON local_friends (name); DELETE FROM local_friends; --",
		"sg_x`; DELETE FROM local_friends; --",
		ldbConv + "; DELETE FROM local_friends; --",
		ldbConv + `"; DELETE FROM local_friends; --`,
		ldbConv + "`; DELETE FROM local_friends; --",
		ldbConv + " WHERE 1=1; --",
		ldbConv + " AS chat_log; --",
		ldbConv + `" AS chat_log; --`,
		ldbConv + `" --`,
		ldbConv + " --",
		ldbConv + `" SET status=4; --`,
		ldbConv + " /*",
		"sg_x.local_friends",
		"main.chat_logs_" + ldbConv,
	} {
		t.Run(id, func(t *testing.T) {
			d := ldbNew(t)
			ldbNoErr(t, d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: "f"}))
			ldbSeedMsgs(t, d, ldbConv, &model_struct.LocalChatLog{ClientMsgID: "other", Seq: 1, Status: 2})
			before, err := d.GetExistTables(ctx)
			ldbNoErr(t, err)
			intact := func(tables ...string) {
				t.Helper()
				n, err := d.GetFriendListCount(ctx)
				ldbNoErr(t, err)
				ldbEqual(t, "friends left", n, int64(1))
				ldbEqual(t, "other conversation", *ldbGetMsg(t, d, ldbConv, "other"), model_struct.LocalChatLog{ClientMsgID: "other", Seq: 1, Status: 2})
				after, err := d.GetExistTables(ctx)
				ldbNoErr(t, err)
				ldbIDs(t, "tables", after, func(s string) string { return s }, append(slices.Clone(before), tables...)...)
			}
			// Without a table of its own a write must fail instead of reaching another table.
			for name, write := range map[string]func() error{
				"clear": func() error { return d.DeleteConversationAllMessages(ctx, id) },
				"mark":  func() error { return d.MarkDeleteConversationAllMessages(ctx, id) },
			} {
				if err := write(); err == nil {
					t.Errorf("%s succeeded without a table", name)
				}
			}
			intact()
			ldbSeedMsgs(t, d, id, &model_struct.LocalChatLog{ClientMsgID: "m", SendID: "a", Seq: 3, SendTime: 5, Status: 2, ContentType: 101, Content: "x"})
			ldbUseConversation(t, d, id, "m", 3)
			intact("chat_logs_" + id)
			ldbNoErr(t, d.MarkDeleteConversationAllMessages(ctx, id))
			ldbNoErr(t, d.DeleteConversationAllMessages(ctx, id))
			intact("chat_logs_" + id)
		})
	}
}

// These IDs kept the query of the history running for ever, and with it every other call that needs the lock.
func TestLocalDBMessage_ConversationIDCannotBlockQueries(t *testing.T) {
	const endless = "(WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) SELECT count(*) FROM r)"
	for _, id := range []string{ldbConv + " WHERE 1<" + endless + "; --", ldbConv + "; SELECT " + endless + "; --", ldbConv + "; --", ldbConv + "; ;"} {
		t.Run(id, func(t *testing.T) {
			d := ldbNew(t)
			ldbSeedMsgs(t, d, ldbConv, &model_struct.LocalChatLog{ClientMsgID: "other"})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				list, err := d.GetMessageList(ctx, id, 10, 0, 0, "", false)
				if err == nil && len(list) != 0 {
					err = errors.New("messages of another conversation returned")
				}
				done <- err
			}()
			select {
			case err := <-done:
				ldbNoErr(t, err)
			case <-time.After(20 * time.Second):
				t.Fatal("the query does not end")
			}
		})
	}
}

// SQLite ignores the case of table names, and the server allows two groups whose IDs differ only in case.
func TestLocalDBMessage_ConversationIDsThatDifferInCase(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := ldbOpen(t, dir, ldbUser)
	msg := func() *model_struct.LocalChatLog {
		return &model_struct.LocalChatLog{ClientMsgID: "m", SendID: "a", Seq: 3, SendTime: 5, Status: 2, ContentType: 101, Content: "x"}
	}
	ldbSeedMsgs(t, d, "sg_Team", &model_struct.LocalChatLog{ClientMsgID: "first", Seq: 7})
	if err := d.DeleteConversationAllMessages(ctx, "sg_team"); err == nil {
		t.Error("clearing a conversation without a table succeeded")
	}
	seq, err := d.CheckConversationNormalMsgSeq(ctx, "sg_team")
	ldbNoErr(t, err)
	ldbEqual(t, "max seq without a table", seq, int64(0))
	for _, id := range []string{"sg_team", "sg_TEAM"} {
		ldbSeedMsgs(t, d, id, msg())
		ldbUseConversation(t, d, id, "m", 3)
	}
	ldbNoErr(t, d.Close(ctx))
	d = ldbOpen(t, dir, ldbUser)
	ldbNoErr(t, d.DeleteConversationAllMessages(ctx, "sg_team"))
	for id, want := range map[string]int64{"sg_Team": 7, "sg_team": 0, "sg_TEAM": 3} {
		seq, err := d.GetConversationNormalMsgSeq(ctx, id)
		ldbNoErr(t, err)
		ldbEqual(t, "max seq of "+id, seq, want)
	}
	ldbEqual(t, "name of the first table", d.tableChecker.HasTable("chat_logs_sg_Team"), true)
}

// ldbLegacyTable creates and fills a message table with the statements of the releases before conversation IDs were quoted.
func ldbLegacyTable(t *testing.T, d *DataBase, id string, rows ...*model_struct.LocalChatLog) {
	t.Helper()
	table := "chat_logs_" + id
	ldbNoErr(t, d.conn.Exec(fmt.Sprintf(`
            CREATE TABLE "%s" (
                client_msg_id CHAR(64),
                server_msg_id CHAR(64),
                send_id CHAR(64),
                recv_id CHAR(64),
                sender_platform_id INTEGER,
                sender_nick_name VARCHAR(255),
                sender_face_url VARCHAR(255),
                session_type INTEGER,
                msg_from INTEGER,
                content_type INTEGER,
                content VARCHAR(1000),
                is_read NUMERIC,
                status INTEGER,
                seq INTEGER DEFAULT 0,
                send_time INTEGER,
                create_time INTEGER,
                attached_info VARCHAR(1024),
                ex VARCHAR(1024),
                local_ex VARCHAR(1024),
                is_react NUMERIC,
                is_external_extensions NUMERIC,
                msg_first_modify_time INTEGER,
                PRIMARY KEY (client_msg_id)
            );`, table)).Error)
	ldbNoErr(t, d.conn.Exec(fmt.Sprintf("CREATE INDEX `%s` ON `%s` (seq)", "index_seq_"+id, table)).Error)
	ldbNoErr(t, d.conn.Exec(fmt.Sprintf("CREATE INDEX `%s` ON `%s` (send_time)", "index_send_time_"+id, table)).Error)
	if len(rows) > 0 {
		ldbNoErr(t, d.conn.Table(table).Create(rows).Error)
	}
}

func TestLocalDBMessage_ExistingDatabaseKeepsItsTables(t *testing.T) {
	ctx := context.Background()
	type object struct{ Type, Name, TblName string }
	objects := func(d *DataBase) (out []object) {
		ldbNoErr(t, d.conn.Raw("SELECT type, name, tbl_name FROM sqlite_master WHERE name LIKE '%chat_logs_s%' OR name LIKE 'index_se%_s%' ORDER BY name").Scan(&out).Error)
		return out
	}
	ordinary := []string{"si_alice_self", "sg_100", "sn_admin_self", "n_100", "sg_a-b", "si_a@b_c", "si_\u7528\u6237_b", "sg_ABC", "g_7"}
	dir := t.TempDir()
	old := ldbOpen(t, dir, ldbUser)
	for i, id := range ordinary {
		ldbLegacyTable(t, old, id, &model_struct.LocalChatLog{ClientMsgID: "m", SendID: "a", Seq: int64(i + 1), SendTime: 5, Status: 2, ContentType: 101, Content: "x"})
	}
	ldbLegacyTable(t, old, "si_john.doe_self") // could be created but not written to
	want := objects(old)
	ldbNoErr(t, old.Close(ctx))

	reopened := ldbOpen(t, dir, ldbUser)
	for i, id := range ordinary {
		ldbUseConversation(t, reopened, id, "m", int64(i+1))
		ldbSeedMsgs(t, reopened, id, &model_struct.LocalChatLog{ClientMsgID: "new", Seq: 100})
	}
	ldbSeedMsgs(t, reopened, "si_john.doe_self", &model_struct.LocalChatLog{ClientMsgID: "m", Seq: 1})
	if got := objects(reopened); !slices.Equal(got, want) {
		t.Errorf("tables and indexes after use = %v, want %v", got, want)
	}

	fresh := ldbNew(t)
	for _, id := range append(ordinary, "si_john.doe_self") {
		ldbSeedMsgs(t, fresh, id, &model_struct.LocalChatLog{ClientMsgID: "m"})
	}
	if got := objects(fresh); !slices.Equal(got, want) {
		t.Errorf("new tables and indexes = %v, want %v", got, want)
	}
}

func TestLocalDBMessage_UpdateSkipsZeroValues(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv, ldbFullMsg())
	ldbNoErr(t, d.UpdateMessage(ctx, ldbConv, &model_struct.LocalChatLog{ClientMsgID: "m", Status: 3, Content: "new"}))
	want := *ldbFullMsg()
	want.Status, want.Content = 3, "new"
	ldbEqual(t, "message", *ldbGetMsg(t, d, ldbConv, "m"), want)
	ldbWantErr(t, d.UpdateMessage(ctx, ldbConv, &model_struct.LocalChatLog{ClientMsgID: "none", Status: 3}), "no update")

	ldbNoErr(t, d.UpdateMessageBySeq(ctx, ldbConv, &model_struct.LocalChatLog{Seq: want.Seq, ContentType: 2101, Content: "revoked"}))
	want.ContentType, want.Content = 2101, "revoked"
	ldbEqual(t, "message", *ldbGetMsg(t, d, ldbConv, "m"), want)
	ldbNoErr(t, d.UpdateMessageBySeq(ctx, ldbConv, &model_struct.LocalChatLog{Seq: 99, Content: "nobody"}))

	// The map form is the way to write zero values.
	ldbNoErr(t, d.UpdateColumnsMessage(ctx, ldbConv, "m", map[string]any{"content": "", "is_read": false, "local_ex": "x"}))
	want.Content, want.IsRead, want.LocalEx = "", false, "x"
	ldbEqual(t, "message", *ldbGetMsg(t, d, ldbConv, "m"), want)
	ldbWantErr(t, d.UpdateColumnsMessage(ctx, ldbConv, "none", map[string]any{"status": 1}), "no update")
}

func TestLocalDBMessage_TimeAndStatusOnlyForUnsentMessage(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "sending", Status: 1, SendTime: 1},
		&model_struct.LocalChatLog{ClientMsgID: "synced", Status: 2, SendTime: 1, Seq: 9, ServerMsgID: "old"})
	ldbNoErr(t, d.UpdateMessageTimeAndStatus(ctx, ldbConv, "sending", "srv", 50, 2))
	m := ldbGetMsg(t, d, ldbConv, "sending")
	ldbEqual(t, "server ID", m.ServerMsgID, "srv")
	ldbEqual(t, "send time", m.SendTime, int64(50))
	ldbEqual(t, "status", m.Status, int32(2))
	// The pushed copy (with a seq) may arrive before the send response and must win.
	ldbNoErr(t, d.UpdateMessageTimeAndStatus(ctx, ldbConv, "synced", "srv", 50, 3))
	m = ldbGetMsg(t, d, ldbConv, "synced")
	ldbEqual(t, "status", m.Status, int32(2))
	ldbEqual(t, "server ID", m.ServerMsgID, "old")
}

func TestLocalDBMessage_ListPaging(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "a", Seq: 1, SendTime: 10},
		&model_struct.LocalChatLog{ClientMsgID: "b", Seq: 2, SendTime: 20},
		&model_struct.LocalChatLog{ClientMsgID: "c", Seq: 3, SendTime: 20},
		&model_struct.LocalChatLog{ClientMsgID: "failed", Seq: 0, SendTime: 20, Status: 3},
		&model_struct.LocalChatLog{ClientMsgID: "d", Seq: 4, SendTime: 30})
	for _, tc := range []struct {
		name      string
		count     int
		time, seq int64
		id        string
		reverse   bool
		want      []string
	}{
		{"newest first", 10, 0, 0, "", false, []string{"d", "c", "b", "failed", "a"}},
		{"oldest first", 10, 0, 0, "", true, []string{"a", "failed", "b", "c", "d"}},
		{"limit", 2, 0, 0, "", false, []string{"d", "c"}},
		{"older than a message", 10, 30, 4, "d", false, []string{"c", "b", "failed", "a"}},
		{"same millisecond uses seq", 10, 20, 3, "c", false, []string{"b", "failed", "a"}},
		{"unsent start is not returned again", 10, 20, 0, "failed", false, []string{"a"}},
		{"newer than a message", 10, 10, 1, "a", true, []string{"failed", "b", "c", "d"}},
		{"past the oldest", 10, 10, 1, "a", false, []string{}},
		{"past the newest", 10, 30, 4, "d", true, []string{}},
		{"zero count", 0, 0, 0, "", false, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.GetMessageList(ctx, ldbConv, tc.count, tc.time, tc.seq, tc.id, tc.reverse)
			ldbNoErr(t, err)
			ldbIDs(t, "messages", got, ldbMsgID, tc.want...)
		})
	}
}

func TestLocalDBMessage_ListPagingReturnsEveryMessageOnce(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "old", Seq: 1, SendTime: 10},
		&model_struct.LocalChatLog{ClientMsgID: "z", Seq: 2, SendTime: 20},
		&model_struct.LocalChatLog{ClientMsgID: "b", Seq: 3, SendTime: 20},
		&model_struct.LocalChatLog{ClientMsgID: "x", SendTime: 20, Status: 3},
		&model_struct.LocalChatLog{ClientMsgID: "y", SendTime: 20, Status: 3},
		&model_struct.LocalChatLog{ClientMsgID: "a", SendTime: 20, Status: 3},
		&model_struct.LocalChatLog{ClientMsgID: "new", Seq: 4, SendTime: 30})
	want := []string{"new", "b", "z", "y", "x", "a", "old"}
	for _, reverse := range []bool{false, true} {
		for size := 1; size <= len(want); size++ {
			var seen []*model_struct.LocalChatLog
			start := &model_struct.LocalChatLog{}
			for range want {
				page, err := d.GetMessageList(ctx, ldbConv, size, start.SendTime, start.Seq, start.ClientMsgID, reverse)
				ldbNoErr(t, err)
				if len(page) == 0 {
					break
				}
				start = page[len(page)-1]
				seen = append(seen, page...)
			}
			ldbIDs(t, fmt.Sprintf("reverse %v, pages of %d", reverse, size), seen, ldbMsgID, want...)
		}
		slices.Reverse(want)
	}
}

func TestLocalDBMessage_Delete(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	seed := func(conv string) {
		ldbSeedMsgs(t, d, conv,
			&model_struct.LocalChatLog{ClientMsgID: "1", Seq: 1, Status: 2, SendTime: 1},
			&model_struct.LocalChatLog{ClientMsgID: "2", Seq: 2, Status: 2, SendTime: 2},
			&model_struct.LocalChatLog{ClientMsgID: "3", Seq: 3, Status: 2, SendTime: 3},
			&model_struct.LocalChatLog{ClientMsgID: "4", Seq: 4, Status: 2, SendTime: 4})
	}
	seed(ldbConv)
	seed("sg_other")
	check := func(conv string, want ...string) {
		t.Helper()
		got, err := d.GetMessageList(ctx, conv, 10, 0, 0, "", true)
		ldbNoErr(t, err)
		ldbIDs(t, conv, got, ldbMsgID, want...)
	}
	ldbNoErr(t, d.DeleteConversationMsgs(ctx, ldbConv, nil))
	ldbNoErr(t, d.DeleteConversationMsgsBySeqs(ctx, ldbConv, []int64{}))
	check(ldbConv, "1", "2", "3", "4")
	ldbNoErr(t, d.DeleteConversationMsgs(ctx, ldbConv, []string{"1", "none"}))
	check(ldbConv, "2", "3", "4")
	ldbNoErr(t, d.DeleteConversationMsgsBySeqs(ctx, ldbConv, []int64{2, 77}))
	check(ldbConv, "3", "4")
	ldbNoErr(t, d.MarkDeleteConversationAllMessages(ctx, ldbConv))
	check(ldbConv, "3", "4")
	ldbEqual(t, "status", ldbGetMsg(t, d, ldbConv, "3").Status, int32(constant.MsgStatusHasDeleted))
	ldbNoErr(t, d.DeleteConversationAllMessages(ctx, ldbConv))
	check(ldbConv)
	check("sg_other", "1", "2", "3", "4")
	if err := d.DeleteConversationAllMessages(ctx, "sg_missing"); err == nil {
		t.Error("deleting from a missing table is expected to fail")
	}
}

func ldbSeedSearch(t *testing.T, d *DataBase) {
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "1", SendID: "a", ContentType: 101, Status: 2, SendTime: 100, Content: "Hello world"},
		&model_struct.LocalChatLog{ClientMsgID: "2", SendID: "b", ContentType: 101, Status: 3, SendTime: 200, Content: "hello there"},
		&model_struct.LocalChatLog{ClientMsgID: "3", SendID: "a", ContentType: 105, Status: 1, SendTime: 300, Content: "world file"},
		&model_struct.LocalChatLog{ClientMsgID: "4", SendID: "a", ContentType: 101, Status: 4, SendTime: 400, Content: "hello deleted"},
		&model_struct.LocalChatLog{ClientMsgID: "5", SendID: "c", ContentType: 101, Status: 2, SendTime: 500, Content: "你好 it's 100% done"})
}

func TestLocalDBMessage_Search(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedSearch(t, d)
	all := []int{101, 105}
	for _, tc := range []struct {
		name          string
		types         []int
		senders       []string
		keywords      []string
		match         int
		start, end    int64
		offset, count int
		want          []string
	}{
		{"all but deleted, newest first", all, nil, nil, 0, 0, 1000, 0, 10, []string{"5", "3", "2", "1"}},
		{"content type", []int{105}, nil, nil, 0, 0, 1000, 0, 10, []string{"3"}},
		{"no content type matches nothing", nil, nil, nil, 0, 0, 1000, 0, 10, nil},
		{"sender", all, []string{"a"}, nil, 0, 0, 1000, 0, 10, []string{"3", "1"}},
		{"time range is inclusive", all, nil, nil, 0, 100, 300, 0, 10, []string{"3", "2", "1"}},
		{"inverted time range", all, nil, nil, 0, 300, 100, 0, 10, nil},
		{"second page", all, nil, nil, 0, 0, 1000, 2, 2, []string{"2", "1"}},
		{"page past the end", all, nil, nil, 0, 0, 1000, 10, 2, nil},
		{"any keyword", all, nil, []string{"hello", "file"}, constant.KeywordMatchOr, 0, 1000, 0, 10, []string{"3", "2", "1"}},
		{"all keywords", all, nil, []string{"hello", "world"}, constant.KeywordMatchAnd, 0, 1000, 0, 10, []string{"1"}},
		{"any keyword keeps the sender filter", all, []string{"b"}, []string{"hello", "file"}, constant.KeywordMatchOr, 0, 1000, 0, 10, []string{"2"}},
		{"unknown match type means all", all, nil, []string{"hello", "world"}, 9, 0, 1000, 0, 10, []string{"1"}},
		{"chinese", all, nil, []string{"你好"}, 0, 0, 1000, 0, 10, []string{"5"}},
		{"single quote", all, nil, []string{"it's"}, 0, 0, 1000, 0, 10, []string{"5"}},
		{"injection attempt", all, nil, []string{"' OR 1=1 --"}, 0, 0, 1000, 0, 10, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.SearchMessageByKeyword(ctx, tc.types, tc.senders, tc.keywords, tc.match, ldbConv, tc.start, tc.end, tc.offset, tc.count)
			ldbNoErr(t, err)
			ldbIDs(t, "SearchMessageByKeyword", got, ldbMsgID, tc.want...)
			if len(tc.keywords) == 0 {
				got, err = d.SearchMessageByContentType(ctx, tc.types, tc.senders, ldbConv, tc.start, tc.end, tc.offset, tc.count)
				ldbNoErr(t, err)
				ldbIDs(t, "SearchMessageByContentType", got, ldbMsgID, tc.want...)
			}
			if tc.offset == 0 {
				got, err = d.SearchMessageByContentTypeAndKeyword(ctx, tc.types, ldbConv, tc.senders, tc.keywords, tc.match, tc.start, tc.end)
				ldbNoErr(t, err)
				ldbIDs(t, "SearchMessageByContentTypeAndKeyword", got, ldbMsgID, tc.want...)
			}
		})
	}
	byType, err := d.SearchAllMessageByContentType(ctx, ldbConv, 105)
	ldbNoErr(t, err)
	ldbIDs(t, "SearchAllMessageByContentType", byType, ldbMsgID, "3")
	if _, err := d.SearchMessageByKeyword(ctx, all, nil, nil, 0, "sg_missing", 0, 1, 0, 1); err == nil {
		t.Error("searching a missing table is expected to fail")
	}
}

func TestLocalDBSearchMatchesPercentUnderscoreAndBackslashLiterally(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	names := []string{"100%s", "1000 s", "T_m", "Tom", `a\b`, "ab"}
	for i, name := range names {
		ldbSeedMsgs(t, d, ldbConv, &model_struct.LocalChatLog{ClientMsgID: name, ContentType: 101, SendTime: int64(i + 1), Content: name})
		ldbNoErr(t, d.InsertConversation(ctx, &model_struct.LocalConversation{ConversationID: name, ShowName: name}))
		ldbNoErr(t, d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: name, Nickname: name, Remark: name}))
		ldbNoErr(t, d.InsertGroup(ctx, &model_struct.LocalGroup{GroupID: name, GroupName: name}))
		ldbNoErr(t, d.InsertGroupMember(ctx, &model_struct.LocalGroupMember{GroupID: "g", UserID: name, Nickname: name}))
	}
	friendID := func(f *model_struct.LocalFriend) string { return f.FriendUserID }
	groupID := func(g *model_struct.LocalGroup) string { return g.GroupID }
	memberID := func(m *model_struct.LocalGroupMember) string { return m.UserID }
	for keyword, want := range map[string]string{"0%s": "100%s", "%": "100%s", "_": "T_m", "T_m": "T_m", `\`: `a\b`, `a\b`: `a\b`, "om": "Tom", "tO": "Tom"} {
		for _, matchType := range []int{0, constant.KeywordMatchOr} {
			msgs, err := d.SearchMessageByKeyword(ctx, []int{101}, nil, []string{keyword}, matchType, ldbConv, 0, 9, 0, 10)
			ldbNoErr(t, err)
			ldbIDs(t, "messages with "+keyword, msgs, ldbMsgID, want)
			msgs, err = d.SearchMessageByContentTypeAndKeyword(ctx, []int{101}, ldbConv, nil, []string{keyword}, matchType, 0, 9)
			ldbNoErr(t, err)
			ldbIDs(t, "messages with "+keyword, msgs, ldbMsgID, want)
		}
		convs, err := d.SearchConversations(ctx, keyword)
		ldbNoErr(t, err)
		ldbIDs(t, "conversations with "+keyword, convs, ldbConvID, want)
		for _, by := range [][3]bool{{true, false, false}, {false, true, false}, {false, false, true}, {true, true, true}} {
			friends, err := d.SearchFriendList(ctx, keyword, by[0], by[1], by[2])
			ldbNoErr(t, err)
			ldbIDs(t, "friends with "+keyword, friends, friendID, want)
		}
		for _, by := range [][2]bool{{true, false}, {false, true}, {true, true}} {
			groups, err := d.GetAllGroupInfoByGroupIDOrGroupName(ctx, keyword, by[0], by[1])
			ldbNoErr(t, err)
			ldbIDs(t, "groups with "+keyword, groups, groupID, want)
			members, err := d.SearchGroupMembersDB(ctx, keyword, "g", by[0], by[1], 0, 10)
			ldbNoErr(t, err)
			ldbIDs(t, "members with "+keyword, members, memberID, want)
		}
	}
}

func TestLocalDBMessage_PeerMaxSeqWithoutTable(t *testing.T) {
	seq, err := ldbNew(t).GetConversationPeerNormalMsgSeq(context.Background(), "sg_none")
	ldbNoErr(t, err)
	ldbEqual(t, "seq", seq, int64(0))
}

func TestLocalDBMessage_MarkAsRead(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	seed := func(conv string) {
		ldbSeedMsgs(t, d, conv,
			&model_struct.LocalChatLog{ClientMsgID: "mine", SendID: ldbUser, Seq: 1},
			&model_struct.LocalChatLog{ClientMsgID: "p1", SendID: "peer", Seq: 2, AttachedInfo: `{"isPrivateChat":true,"burnDuration":30}`},
			&model_struct.LocalChatLog{ClientMsgID: "p2", SendID: "peer", Seq: 3},
			&model_struct.LocalChatLog{ClientMsgID: "p3", SendID: "peer", Seq: 4, IsRead: true})
	}
	unread := func(conv string, want ...string) {
		t.Helper()
		got, err := d.GetUnreadMessage(ctx, conv)
		ldbNoErr(t, err)
		ldbIDs(t, "unread", got, ldbMsgID, want...)
	}
	t.Run("by IDs", func(t *testing.T) {
		seed("si_1")
		unread("si_1", "p1", "p2")
		n, err := d.MarkConversationMessageAsReadDB(ctx, "si_1", []string{"mine", "p1", "none"})
		ldbNoErr(t, err)
		ldbEqual(t, "rows", n, int64(1))
		unread("si_1", "p2")
		var info sdk_struct.AttachedInfoElem
		ldbNoErr(t, json.Unmarshal([]byte(ldbGetMsg(t, d, "si_1", "p1").AttachedInfo), &info))
		if info.HasReadTime <= 0 || !info.IsPrivateChat || info.BurnDuration != 30 {
			t.Fatalf("attached info: %+v", info)
		}
		ldbEqual(t, "own message", ldbGetMsg(t, d, "si_1", "mine").IsRead, false)
		n, err = d.MarkConversationMessageAsReadDB(ctx, "si_1", nil)
		ldbNoErr(t, err)
		ldbEqual(t, "rows for no IDs", n, int64(0))
	})
	t.Run("by seqs", func(t *testing.T) {
		seed("si_2")
		n, err := d.MarkConversationMessageAsReadBySeqs(ctx, "si_2", []int64{1, 2, 3})
		ldbNoErr(t, err)
		ldbEqual(t, "rows", n, int64(2))
		unread("si_2")
		ldbEqual(t, "own message", ldbGetMsg(t, d, "si_2", "mine").IsRead, false)
		_, err = d.MarkConversationMessageAsReadBySeqs(ctx, "si_2", []int64{1, 99})
		ldbWantErr(t, err, "no update")
	})
	t.Run("all", func(t *testing.T) {
		seed("si_3")
		n, err := d.MarkConversationAllMessageAsRead(ctx, "si_3")
		ldbNoErr(t, err)
		ldbEqual(t, "rows", n, int64(2))
		unread("si_3")
		_, err = d.MarkConversationAllMessageAsRead(ctx, "si_3")
		ldbWantErr(t, err, "no update")
	})
}

func TestLocalDBMessage_BatchLookups(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "1", Seq: 1, SendTime: 10},
		&model_struct.LocalChatLog{ClientMsgID: "2", Seq: 2, SendTime: 30},
		&model_struct.LocalChatLog{ClientMsgID: "3", Seq: 3, SendTime: 20})
	got, err := d.GetMessagesByClientMsgIDs(ctx, ldbConv, []string{"1", "2", "none", "3"})
	ldbNoErr(t, err)
	ldbIDs(t, "by IDs", got, ldbMsgID, "2", "3", "1")
	got, err = d.GetMessagesBySeqs(ctx, ldbConv, []int64{1, 3, 99})
	ldbNoErr(t, err)
	ldbIDs(t, "by seqs", got, ldbMsgID, "3", "1")
	got, err = d.GetMessagesByClientMsgIDs(ctx, ldbConv, nil)
	ldbNoErr(t, err)
	ldbIDs(t, "no IDs", got, ldbMsgID)
	got, err = d.GetMessagesBySeqs(ctx, ldbConv, nil)
	ldbNoErr(t, err)
	ldbIDs(t, "no seqs", got, ldbMsgID)
}

func TestLocalDBMessage_MaxSeq(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	seq, err := d.CheckConversationNormalMsgSeq(ctx, ldbConv)
	ldbNoErr(t, err)
	ldbEqual(t, "missing table", seq, int64(0))
	ldbEqual(t, "check does not create the table", d.tableChecker.HasTable("chat_logs_"+ldbConv), false)
	seq, err = d.GetConversationNormalMsgSeq(ctx, ldbConv)
	ldbNoErr(t, err)
	ldbEqual(t, "empty table", seq, int64(0))
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "1", Seq: 8, SendID: "peer"},
		&model_struct.LocalChatLog{ClientMsgID: "2", Seq: 9, SendID: ldbUser})
	seq, err = d.GetConversationNormalMsgSeq(ctx, ldbConv)
	ldbNoErr(t, err)
	ldbEqual(t, "max", seq, int64(9))
	seq, err = d.CheckConversationNormalMsgSeq(ctx, ldbConv)
	ldbNoErr(t, err)
	ldbEqual(t, "check max", seq, int64(9))
	seq, err = d.GetConversationPeerNormalMsgSeq(ctx, ldbConv)
	ldbNoErr(t, err)
	ldbEqual(t, "peer max excludes own messages", seq, int64(8))
}

func TestLocalDBMessage_LatestMessage(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	got, err := d.GetLatestActiveMessage(ctx, ldbConv, false)
	ldbNoErr(t, err)
	ldbIDs(t, "empty conversation", got, ldbMsgID)
	none, err := d.GetLatestValidServerMessage(ctx, ldbConv, 100, true)
	ldbNoErr(t, err)
	if none != nil {
		t.Fatalf("empty conversation: %+v", none)
	}
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "1", Seq: 1, SendTime: 10, Status: 2},
		&model_struct.LocalChatLog{ClientMsgID: "2", Seq: 2, SendTime: 20, Status: 2},
		&model_struct.LocalChatLog{ClientMsgID: "3", Seq: 0, SendTime: 30, Status: 3},
		&model_struct.LocalChatLog{ClientMsgID: "4", Seq: 4, SendTime: 40, Status: 4},
		&model_struct.LocalChatLog{ClientMsgID: "5", Seq: 5, SendTime: 50, Status: 5})
	got, err = d.GetLatestActiveMessage(ctx, ldbConv, false)
	ldbNoErr(t, err)
	ldbIDs(t, "latest active", got, ldbMsgID, "3")
	got, err = d.GetLatestActiveMessage(ctx, ldbConv, true)
	ldbNoErr(t, err)
	ldbIDs(t, "oldest active", got, ldbMsgID, "1")
	for _, tc := range []struct {
		start   int64
		reverse bool
		want    string
	}{{40, true, "2"}, {20, false, "4"}, {10, true, ""}, {50, false, ""}} {
		m, err := d.GetLatestValidServerMessage(ctx, ldbConv, tc.start, tc.reverse)
		ldbNoErr(t, err)
		id := ""
		if m != nil {
			id = m.ClientMsgID
		}
		ldbEqual(t, fmt.Sprintf("server message from %d reverse %v", tc.start, tc.reverse), id, tc.want)
	}
}

func TestLocalDBMessage_UpdateSenderProfile(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "1", SendID: "a", SenderNickname: "old", SenderFaceURL: "old"},
		&model_struct.LocalChatLog{ClientMsgID: "2", SendID: "b", SenderNickname: "old", SenderFaceURL: "old"})
	ldbNoErr(t, d.UpdateMsgSenderFaceURLAndSenderNickname(ctx, ldbConv, "a", "", "new"))
	m := ldbGetMsg(t, d, ldbConv, "1")
	ldbEqual(t, "nickname", m.SenderNickname, "new")
	ldbEqual(t, "face URL can be cleared", m.SenderFaceURL, "")
	ldbEqual(t, "other sender", ldbGetMsg(t, d, ldbConv, "2").SenderNickname, "old")
	ldbNoErr(t, d.UpdateMsgSenderFaceURLAndSenderNickname(ctx, ldbConv, "nobody", "x", "x"))
}

func TestLocalDBMessage_LargeBatches(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	const n = 1000
	msgs := make([]*model_struct.LocalChatLog, n)
	ids := make([]string, n)
	for i := range msgs {
		ids[i] = fmt.Sprintf("m%04d", i)
		msgs[i] = &model_struct.LocalChatLog{ClientMsgID: ids[i], Seq: int64(i + 1), SendTime: int64(i + 1)}
	}
	ldbSeedMsgs(t, d, ldbConv, msgs...)
	got, err := d.GetMessagesByClientMsgIDs(ctx, ldbConv, ids)
	ldbNoErr(t, err)
	ldbEqual(t, "found", len(got), n)
	// One duplicate rolls the whole batch back.
	err = d.BatchInsertMessageList(ctx, ldbConv, []*model_struct.LocalChatLog{{ClientMsgID: "fresh"}, {ClientMsgID: "m0000"}})
	if err == nil {
		t.Fatal("duplicate accepted")
	}
	if _, err := d.GetMessage(ctx, ldbConv, "fresh"); err == nil {
		t.Fatal("part of a failed batch was stored")
	}
}
