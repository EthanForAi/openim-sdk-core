package db

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/tools/errs"
)

type ldbConvRow = model_struct.LocalConversation

func ldbConvID(c *ldbConvRow) string { return c.ConversationID }

func ldbSeedConvs(t *testing.T, d *DataBase, rows ...*ldbConvRow) {
	t.Helper()
	ldbNoErr(t, d.BatchInsertConversationList(context.Background(), rows))
}

func ldbGetConv(t *testing.T, d *DataBase, id string) *ldbConvRow {
	t.Helper()
	c, err := d.GetConversation(context.Background(), id)
	ldbNoErr(t, err)
	return c
}

func ldbFullConv(id string) *ldbConvRow {
	return &ldbConvRow{
		ConversationID: id, ConversationType: 1, UserID: "peer", GroupID: "g", ShowName: "name", FaceURL: "face",
		RecvMsgOpt: 1, UnreadCount: 5, GroupAtType: 2, LatestMsg: "{}", LatestMsgSendTime: 100, DraftText: "draft",
		DraftTextTime: 50, IsPinned: true, IsPrivateChat: true, BurnDuration: 10, IsNotInGroup: true,
		UpdateUnreadCountTime: 7, AttachedInfo: "att", Ex: "ex", MaxSeq: 9, MinSeq: 2, MsgDestructTime: 60, IsMsgDestruct: true,
	}
}

func TestLocalDBConversation_InsertGetDelete(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.InsertConversation(ctx, ldbFullConv("c1")))
	ldbEqual(t, "conversation", *ldbGetConv(t, d, "c1"), *ldbFullConv("c1"))
	if err := d.InsertConversation(ctx, ldbFullConv("c1")); err == nil {
		t.Error("duplicate conversation accepted")
	}
	if _, err := d.GetConversation(ctx, "none"); !errors.Is(errs.Unwrap(err), gorm.ErrRecordNotFound) {
		t.Errorf("missing conversation: %v", err)
	}
	for id, want := range map[string]bool{"c1": true, "none": false} {
		ok, err := d.ConversationIfExists(ctx, id)
		ldbNoErr(t, err)
		ldbEqual(t, "exists "+id, ok, want)
	}
	byUser, err := d.GetConversationByUserID(ctx, "peer")
	ldbNoErr(t, err)
	ldbEqual(t, "by user", byUser.ConversationID, "c1")
	byUser, err = d.GetConversationByUserID(ctx, "stranger")
	ldbNoErr(t, err)
	ldbEqual(t, "a user without conversation gives an empty row", *byUser, ldbConvRow{})

	ldbNoErr(t, d.InsertConversation(ctx, ldbFullConv("c2")))
	ldbNoErr(t, d.InsertConversation(ctx, ldbFullConv("c3")))
	ldbNoErr(t, d.DeleteConversation(ctx, "c1"))
	ldbNoErr(t, d.DeleteConversation(ctx, "none"))
	ids, err := d.GetAllConversationIDList(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "left", fmt.Sprint(ldbSorted(ids)), "[c2 c3]")
	ldbNoErr(t, d.DeleteAllConversation(ctx))
	ids, err = d.GetAllConversationIDList(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "left", len(ids), 0)
}

// KNOWN ISSUE, current behavior. Zero values of columns with a default are replaced on insert.
// Right behavior: 0 sent by the server is stored as 0; UpdateConversationForSync does store it.
func TestKnownIssue_LocalDBConversationInsertReplacesZeroDurations(t *testing.T) {
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "c", BurnDuration: 0, MsgDestructTime: 0})
	c := ldbGetConv(t, d, "c")
	ldbEqual(t, "burn duration", c.BurnDuration, int32(30))
	ldbEqual(t, "destruct time", c.MsgDestructTime, int64(604800))
}

func TestLocalDBConversation_ListsAndOrder(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	list, err := d.GetAllConversationListDB(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "empty list", len(list), 0)
	ldbSeedConvs(t, d,
		&ldbConvRow{ConversationID: "hidden", ConversationType: 1, UnreadCount: 3},
		&ldbConvRow{ConversationID: "b", ConversationType: 3, LatestMsgSendTime: 100},
		&ldbConvRow{ConversationID: "a", ConversationType: 1, LatestMsgSendTime: 100, UnreadCount: 1},
		&ldbConvRow{ConversationID: "new", ConversationType: 1, LatestMsgSendTime: 200},
		&ldbConvRow{ConversationID: "draft", ConversationType: 3, LatestMsgSendTime: 10, DraftTextTime: 300},
		&ldbConvRow{ConversationID: "pinned", ConversationType: 1, LatestMsgSendTime: 1, IsPinned: true})
	want := []string{"pinned", "draft", "new", "a", "b"}
	list, err = d.GetAllConversationListDB(ctx)
	ldbNoErr(t, err)
	ldbIDs(t, "pinned, then newest message or draft, then ID", list, ldbConvID, want...)
	for _, tc := range []struct {
		offset, count int
		want          []string
	}{{0, 2, want[:2]}, {2, 2, want[2:4]}, {4, 2, want[4:]}, {5, 2, nil}, {0, 5, want}, {0, 100, want}, {0, 0, nil}} {
		page, err := d.GetConversationListSplitDB(ctx, tc.offset, tc.count)
		ldbNoErr(t, err)
		ldbIDs(t, fmt.Sprintf("page %d,%d", tc.offset, tc.count), page, ldbConvID, tc.want...)
	}
	hidden, err := d.GetHiddenConversationList(ctx)
	ldbNoErr(t, err)
	ldbIDs(t, "hidden", hidden, ldbConvID, "hidden")
	all, err := d.GetAllConversations(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "all including hidden", len(all), 6)
	for _, tc := range []struct {
		name string
		get  func(context.Context) ([]string, error)
		want string
	}{
		{"visible IDs", d.FindAllConversationConversationID, "[a b draft new pinned]"},
		{"unread IDs", d.FindAllUnreadConversationConversationID, "[a hidden]"},
		{"single chat IDs", d.GetAllSingleConversationIDList, "[a hidden new pinned]"},
		{"all IDs", d.GetAllConversationIDList, "[a b draft hidden new pinned]"},
	} {
		ids, err := tc.get(ctx)
		ldbNoErr(t, err)
		ldbEqual(t, tc.name, fmt.Sprint(ldbSorted(ids)), tc.want)
	}
	multi, err := d.GetMultipleConversationDB(ctx, []string{"a", "none", "hidden"})
	ldbNoErr(t, err)
	got := []string{}
	for _, c := range multi {
		got = append(got, c.ConversationID)
	}
	ldbEqual(t, "multiple", fmt.Sprint(ldbSorted(got)), "[a hidden]")
	multi, err = d.GetMultipleConversationDB(ctx, nil)
	ldbNoErr(t, err)
	ldbEqual(t, "no IDs", len(multi), 0)
}

func TestLocalDBConversation_BatchInsertAroundBatchSize(t *testing.T) {
	ctx := context.Background()
	for _, n := range []int{0, 1, batchSize - 1, batchSize, batchSize + 1, 2*batchSize + 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			d := ldbNew(t)
			rows := make([]*ldbConvRow, n)
			for i := range rows {
				rows[i] = &ldbConvRow{ConversationID: fmt.Sprint(i)}
			}
			ldbNoErr(t, d.BatchInsertConversationList(ctx, rows))
			ids, err := d.GetAllConversationIDList(ctx)
			ldbNoErr(t, err)
			ldbEqual(t, "stored", len(ids), n)
		})
	}
	ldbNoErr(t, ldbNew(t).BatchInsertConversationList(ctx, nil))
}

func TestLocalDBConversation_BatchInsertStoresAllRowsOrNone(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	rows := make([]*ldbConvRow, batchSize+1)
	for i := range rows {
		rows[i] = &ldbConvRow{ConversationID: fmt.Sprint(i)}
	}
	rows[batchSize].ConversationID = "0"
	if err := d.BatchInsertConversationList(ctx, rows); err == nil {
		t.Fatal("duplicate accepted")
	}
	ids, err := d.GetAllConversationIDList(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "rows left behind", len(ids), 0)
}

func TestLocalDBConversation_UpdateOrCreate(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "old", ShowName: "keep", UnreadCount: 4})
	ldbNoErr(t, d.UpdateOrCreateConversations(ctx, []*ldbConvRow{
		{ConversationID: "old", ShowName: "ignored", UnreadCount: 0},
		{ConversationID: "new", ShowName: "n", UnreadCount: 2},
	}))
	old := ldbGetConv(t, d, "old")
	ldbEqual(t, "existing name", old.ShowName, "keep")
	ldbEqual(t, "existing unread can become 0", old.UnreadCount, int32(0))
	ldbEqual(t, "new unread", ldbGetConv(t, d, "new").UnreadCount, int32(2))
	ldbNoErr(t, d.UpdateOrCreateConversations(ctx, nil))
}

func TestLocalDBConversation_Updates(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, ldbFullConv("c"), ldbFullConv("other"))
	want := *ldbFullConv("c")

	ldbNoErr(t, d.UpdateConversation(ctx, &ldbConvRow{ConversationID: "c", ShowName: "new", UnreadCount: 0}))
	want.ShowName = "new"
	ldbEqual(t, "struct update skips zero values", *ldbGetConv(t, d, "c"), want)

	ldbNoErr(t, d.UpdateColumnsConversation(ctx, "c", map[string]any{"unread_count": 0, "latest_msg": ""}))
	want.UnreadCount, want.LatestMsg = 0, ""
	ldbEqual(t, "map update writes zero values", *ldbGetConv(t, d, "c"), want)

	ldbNoErr(t, d.UpdateConversationForSync(ctx, &ldbConvRow{ConversationID: "c", ShowName: "ignored", UnreadCount: 77}))
	want.RecvMsgOpt, want.IsPinned, want.IsPrivateChat, want.GroupAtType, want.IsNotInGroup = 0, false, false, 0, false
	want.UpdateUnreadCountTime, want.Ex, want.AttachedInfo, want.BurnDuration = 0, "", "", 0
	want.MsgDestructTime, want.IsMsgDestruct = 0, false
	ldbEqual(t, "sync writes server fields only", *ldbGetConv(t, d, "c"), want)

	ldbNoErr(t, d.BatchUpdateConversationList(ctx, []*ldbConvRow{{ConversationID: "c", MaxSeq: 20}, {ConversationID: "other", MaxSeq: 21}}))
	ldbEqual(t, "max seq", ldbGetConv(t, d, "c").MaxSeq, int64(20))
	ldbEqual(t, "max seq", ldbGetConv(t, d, "other").MaxSeq, int64(21))
	ldbNoErr(t, d.BatchUpdateConversationList(ctx, nil))

	ldbNoErr(t, d.SetMultipleConversationRecvMsgOpt(ctx, []string{"c", "none"}, 2))
	ldbEqual(t, "opt", ldbGetConv(t, d, "c").RecvMsgOpt, int32(2))
	ldbEqual(t, "opt of other", ldbGetConv(t, d, "other").RecvMsgOpt, int32(1))
}

func TestLocalDBConversation_UpdatingMissingRowFails(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	none := &ldbConvRow{ConversationID: "none", ShowName: "x"}
	for name, f := range map[string]func() error{
		"UpdateConversation":                func() error { return d.UpdateConversation(ctx, none) },
		"UpdateConversationForSync":         func() error { return d.UpdateConversationForSync(ctx, none) },
		"BatchUpdateConversationList":       func() error { return d.BatchUpdateConversationList(ctx, []*ldbConvRow{none}) },
		"UpdateColumnsConversation":         func() error { return d.UpdateColumnsConversation(ctx, "none", map[string]any{"ex": "x"}) },
		"ResetConversation":                 func() error { return d.ResetConversation(ctx, "none") },
		"ClearConversation":                 func() error { return d.ClearConversation(ctx, "none") },
		"SetConversationDraftDB":            func() error { return d.SetConversationDraftDB(ctx, "none", "x") },
		"RemoveConversationDraft":           func() error { return d.RemoveConversationDraft(ctx, "none", "") },
		"UnPinConversation":                 func() error { return d.UnPinConversation(ctx, "none", 1) },
		"IncrConversationUnreadCount":       func() error { return d.IncrConversationUnreadCount(ctx, "none") },
		"DecrConversationUnreadCount":       func() error { return d.DecrConversationUnreadCount(ctx, "none", 1) },
		"SetMultipleConversationRecvMsgOpt": func() error { return d.SetMultipleConversationRecvMsgOpt(ctx, []string{"none"}, 1) },
	} {
		if err := f(); err == nil {
			t.Errorf("%s on a missing conversation succeeded", name)
		}
	}
	if err := d.UpdateColumnsConversation(ctx, "none", map[string]any{"ex": "x"}); !errors.Is(errs.Unwrap(err), errs.ErrRecordNotFound) {
		t.Errorf("UpdateColumnsConversation error: %v", err)
	}
	ids, err := d.GetAllConversationIDList(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "rows created by failed updates", len(ids), 0)
}

func TestLocalDBConversation_UpdateAll(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "a", ShowName: "A"}, &ldbConvRow{ConversationID: "b"})
	ldbNoErr(t, d.UpdateAllConversation(ctx, &ldbConvRow{Ex: "x"}))
	ldbEqual(t, "a", ldbGetConv(t, d, "a").ShowName+ldbGetConv(t, d, "a").Ex, "Ax")
	ldbEqual(t, "b", ldbGetConv(t, d, "b").Ex, "x")
	if err := d.UpdateAllConversation(ctx, &ldbConvRow{ConversationID: "a", Ex: "y"}); err == nil {
		t.Error("accepted a single conversation")
	}
}

func TestLocalDBConversation_ResetAllWithoutConversations(t *testing.T) {
	ldbNoErr(t, ldbNew(t).ResetAllConversation(context.Background()))
}

func TestLocalDBConversation_BatchUpdateContinuesAfterAMissingRow(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "a"}, &ldbConvRow{ConversationID: "b"})
	err := d.BatchUpdateConversationList(ctx, []*ldbConvRow{{ConversationID: "a", Ex: "x"}, {ConversationID: "none", Ex: "x"}, {ConversationID: "b", Ex: "x"}})
	ldbWantErr(t, err, "no update")
	ldbEqual(t, "a", ldbGetConv(t, d, "a").Ex, "x")
	ldbEqual(t, "b", ldbGetConv(t, d, "b").Ex, "x")
}

func TestLocalDBConversation_UpdateAllRejectsSingleConversation(t *testing.T) {
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "a"})
	ldbWantErr(t, d.UpdateAllConversation(context.Background(), &ldbConvRow{ConversationID: "a", Ex: "x"}), "not update all conversation")
	ldbEqual(t, "ex", ldbGetConv(t, d, "a").Ex, "")
}

func TestLocalDBConversation_ResetAndClear(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, ldbFullConv("reset"), ldbFullConv("clear"), ldbFullConv("other"))
	ldbNoErr(t, d.ResetConversation(ctx, "reset"))
	want := *ldbFullConv("reset")
	want.UnreadCount, want.LatestMsg, want.LatestMsgSendTime, want.DraftText, want.DraftTextTime = 0, "", 0, "", 0
	ldbEqual(t, "reset hides the conversation and keeps settings", *ldbGetConv(t, d, "reset"), want)

	ldbNoErr(t, d.ClearConversation(ctx, "clear"))
	want = *ldbFullConv("clear")
	want.UnreadCount, want.LatestMsg, want.DraftText, want.DraftTextTime = 0, "", "", 0
	ldbEqual(t, "clear keeps the conversation visible", *ldbGetConv(t, d, "clear"), want)
	ldbEqual(t, "other conversation", *ldbGetConv(t, d, "other"), *ldbFullConv("other"))

	ldbNoErr(t, d.ResetAllConversation(ctx))
	list, err := d.GetAllConversationListDB(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "visible after reset all", len(list), 0)
	ldbEqual(t, "ex kept", ldbGetConv(t, d, "other").Ex, "ex")
}

func TestLocalDBConversation_Draft(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "hidden"}, &ldbConvRow{ConversationID: "shown", LatestMsgSendTime: 5})
	before := time.Now().UnixMilli()
	const text = "it's a \"draft\" 你好"
	ldbNoErr(t, d.SetConversationDraftDB(ctx, "hidden", text))
	ldbNoErr(t, d.SetConversationDraftDB(ctx, "shown", text))
	h, s := ldbGetConv(t, d, "hidden"), ldbGetConv(t, d, "shown")
	ldbEqual(t, "draft", h.DraftText, text)
	if h.DraftTextTime < before || h.LatestMsgSendTime != h.DraftTextTime {
		t.Errorf("a draft must make a hidden conversation visible: %+v", h)
	}
	ldbEqual(t, "message time of a visible conversation", s.LatestMsgSendTime, int64(5))
	ldbNoErr(t, d.RemoveConversationDraft(ctx, "shown", ""))
	s = ldbGetConv(t, d, "shown")
	ldbEqual(t, "draft", s.DraftText, "")
	ldbEqual(t, "draft time", s.DraftTextTime, int64(0))
}

func TestLocalDBConversation_Pin(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "a", DraftTextTime: 9}, &ldbConvRow{ConversationID: "b", DraftText: "x", DraftTextTime: 9})
	for _, pinned := range []int{1, 0} {
		ldbNoErr(t, d.UnPinConversation(ctx, "a", pinned))
		ldbNoErr(t, d.UnPinConversation(ctx, "b", pinned))
		ldbEqual(t, "pinned", ldbGetConv(t, d, "a").IsPinned, pinned == 1)
	}
	ldbEqual(t, "draft time without draft", ldbGetConv(t, d, "a").DraftTextTime, int64(0))
	ldbEqual(t, "draft time with draft", ldbGetConv(t, d, "b").DraftTextTime, int64(9))
}

func TestLocalDBConversation_UnreadArithmetic(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "c"}, &ldbConvRow{ConversationID: "other", UnreadCount: 8})
	for i := 0; i < 5; i++ {
		ldbNoErr(t, d.IncrConversationUnreadCount(ctx, "c"))
	}
	for _, tc := range []struct {
		count int64
		want  int32
	}{{2, 3}, {0, 3}, {3, 0}, {1, 0}, {1 << 30, 0}} {
		ldbNoErr(t, d.DecrConversationUnreadCount(ctx, "c", tc.count))
		ldbEqual(t, fmt.Sprintf("unread after -%d", tc.count), ldbGetConv(t, d, "c").UnreadCount, tc.want)
	}
	ldbEqual(t, "other", ldbGetConv(t, d, "other").UnreadCount, int32(8))
}

func TestLocalDBConversation_FailedDecrUnreadReleasesTheConnection(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d, &ldbConvRow{ConversationID: "c", UnreadCount: 5})
	ldbNoErr(t, d.conn.Exec("CREATE TRIGGER ldb_fail BEFORE UPDATE ON local_conversations BEGIN SELECT RAISE(ABORT, 'injected'); END").Error)
	pool, err := d.conn.DB()
	ldbNoErr(t, err)
	ldbEqual(t, "connections in use before", pool.Stats().InUse, 0)
	if err := d.DecrConversationUnreadCount(ctx, "c", 1); err == nil {
		t.Fatal("failed update reported success")
	}
	ldbEqual(t, "connections in use after", pool.Stats().InUse, 0)
}

func TestLocalDBConversation_TotalUnread(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	totals := func(visible, all int32) {
		t.Helper()
		n, err := d.GetTotalUnreadMsgCountDB(ctx)
		ldbNoErr(t, err)
		ldbEqual(t, "visible total", n, visible)
		n, err = d.GetTotalUnreadMsgCountNewerDB(ctx)
		ldbNoErr(t, err)
		ldbEqual(t, "total", n, all)
	}
	totals(0, 0)
	ldbSeedConvs(t, d,
		&ldbConvRow{ConversationID: "a", UnreadCount: 1, LatestMsgSendTime: 1},
		&ldbConvRow{ConversationID: "b", UnreadCount: 2, LatestMsgSendTime: 1, RecvMsgOpt: 1},
		&ldbConvRow{ConversationID: "muted", UnreadCount: 4, LatestMsgSendTime: 1, RecvMsgOpt: 2},
		&ldbConvRow{ConversationID: "hidden", UnreadCount: 8})
	totals(3, 11)
}

func TestLocalDBConversation_Search(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedConvs(t, d,
		&ldbConvRow{ConversationID: "1", ShowName: "Team Go", LatestMsgSendTime: 1},
		&ldbConvRow{ConversationID: "2", ShowName: "go 小组", LatestMsgSendTime: 2},
		&ldbConvRow{ConversationID: "3", ShowName: "O'Neil", LatestMsgSendTime: 3})
	for keyword, want := range map[string][]string{"GO": {"2", "1"}, "小组": {"2"}, "O'N": {"3"}, "zzz": nil, "": {"3", "2", "1"}, "' OR '1'='1": nil} {
		got, err := d.SearchConversations(ctx, keyword)
		ldbNoErr(t, err)
		ldbIDs(t, "search "+keyword, got, ldbConvID, want...)
	}
}

func TestLocalDBConversation_OrderIsStableAcrossPages(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	const n = 55
	rows := make([]*ldbConvRow, n)
	for i := range rows {
		rows[i] = &ldbConvRow{ConversationID: fmt.Sprintf("c%02d", (i*7)%n), LatestMsgSendTime: 1}
	}
	ldbSeedConvs(t, d, rows...)
	var seen []string
	for offset := 0; ; offset += 10 {
		page, err := d.GetConversationListSplitDB(ctx, offset, 10)
		ldbNoErr(t, err)
		if len(page) == 0 {
			break
		}
		for _, c := range page {
			seen = append(seen, c.ConversationID)
		}
	}
	ldbEqual(t, "rows", len(seen), n)
	ldbEqual(t, "sorted, no duplicates", slices.IsSorted(seen) && len(slices.Compact(seen)) == n, true)
}
