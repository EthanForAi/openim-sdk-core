package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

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

// KNOWN ISSUE, current behavior. The table name is built from the conversation ID without quoting it: gorm splits a name
// at a dot and takes a name with a space or backtick as raw SQL. The server allows these characters in user and group
// IDs. Right behavior: every ID maps to one quoted table name and messages can be stored.
func TestKnownIssue_LocalDBMessageCannotBeStoredForSomeConversationIDs(t *testing.T) {
	ctx := context.Background()
	for _, id := range []string{"si_john.doe_self", "si_john.m.doe_self", "si_john doe_self", "sg_a`b", `sg_a"b`} {
		t.Run(id, func(t *testing.T) {
			d := ldbNew(t)
			if err := d.BatchInsertMessageList(ctx, id, []*model_struct.LocalChatLog{{ClientMsgID: "m", Seq: 1}}); err == nil {
				t.Fatal("message stored, the issue is fixed for this ID")
			}
		})
	}
}

// KNOWN ISSUE, current behavior. The conversation ID reaches SQL unescaped, and the creator of a group can choose its ID.
// Right behavior: an ID can never run SQL or touch the data of another conversation.
func TestKnownIssue_LocalDBConversationIDCanRunSQL(t *testing.T) {
	ctx := context.Background()
	seed := func(t *testing.T) *DataBase {
		d := ldbNew(t)
		ldbNoErr(t, d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: "f"}))
		ldbSeedMsgs(t, d, ldbConv, &model_struct.LocalChatLog{ClientMsgID: "m"})
		return d
	}
	friends := func(t *testing.T, d *DataBase) int64 {
		n, err := d.GetFriendListCount(ctx)
		ldbNoErr(t, err)
		return n
	}
	t.Run("storing a received message", func(t *testing.T) {
		d := seed(t)
		id := `sg_x" (a); DELETE FROM local_friends; --`
		if err := d.BatchInsertMessageList(ctx, id, []*model_struct.LocalChatLog{{ClientMsgID: "m"}}); err == nil {
			t.Fatal("expected a syntax error after the injected statement")
		}
		ldbEqual(t, "friends left", friends(t, d), int64(0))
	})
	t.Run("clearing a conversation", func(t *testing.T) {
		d := seed(t)
		ldbNoErr(t, d.DeleteConversationAllMessages(ctx, ldbConv+"; DELETE FROM local_friends; --"))
		ldbEqual(t, "friends left", friends(t, d), int64(0))
		msgs, err := d.GetMessageList(ctx, ldbConv, 10, 0, 0, "", false)
		ldbNoErr(t, err)
		ldbEqual(t, "messages left in the other conversation", len(msgs), 0)
	})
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

// KNOWN ISSUE, current behavior. A message without seq only excludes the start message itself, so paging over several
// unsent messages of the same millisecond never ends. Right behavior: every message is returned exactly once.
func TestKnownIssue_LocalDBMessageListPagingLoopsOverUnsentMessagesOfOneMillisecond(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "old", Seq: 1, SendTime: 10},
		&model_struct.LocalChatLog{ClientMsgID: "x", SendTime: 20, Status: 3},
		&model_struct.LocalChatLog{ClientMsgID: "y", SendTime: 20, Status: 3})
	var seen []string
	start := &model_struct.LocalChatLog{}
	for i := 0; i < 6; i++ {
		page, err := d.GetMessageList(ctx, ldbConv, 1, start.SendTime, start.Seq, start.ClientMsgID, false)
		ldbNoErr(t, err)
		ldbEqual(t, "page size", len(page), 1)
		start = page[0]
		seen = append(seen, start.ClientMsgID)
	}
	if slices.Contains(seen, "old") {
		t.Fatalf("paging reached the older message, the issue is fixed: %v", seen)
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

// KNOWN ISSUE, current behavior. "%" and "_" in a keyword act as LIKE wildcards.
// Right behavior: they match only themselves, so "100%" finds one message and "_" finds none here.
func TestKnownIssue_LocalDBSearchTreatsPercentAndUnderscoreAsWildcards(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMsgs(t, d, ldbConv,
		&model_struct.LocalChatLog{ClientMsgID: "percent", ContentType: 101, SendTime: 2, Content: "100% sure"},
		&model_struct.LocalChatLog{ClientMsgID: "other", ContentType: 101, SendTime: 1, Content: "1000 users 5"})
	for _, keyword := range []string{"0%s", "_"} {
		got, err := d.SearchMessageByKeyword(ctx, []int{101}, nil, []string{keyword}, 0, ldbConv, 0, 9, 0, 10)
		ldbNoErr(t, err)
		ldbIDs(t, "keyword "+keyword, got, ldbMsgID, "percent", "other")
	}
	ldbNoErr(t, d.InsertConversation(ctx, &model_struct.LocalConversation{ConversationID: "c", ShowName: "Tom"}))
	convs, err := d.SearchConversations(ctx, "%")
	ldbNoErr(t, err)
	ldbEqual(t, "conversations found by %", len(convs), 1)
	ldbNoErr(t, d.InsertFriend(ctx, &model_struct.LocalFriend{OwnerUserID: ldbUser, FriendUserID: "f", Nickname: "Tom"}))
	friends, err := d.SearchFriendList(ctx, "T_m", false, true, false)
	ldbNoErr(t, err)
	ldbEqual(t, "friends found by T_m", len(friends), 1)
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
