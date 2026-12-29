package db

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"gorm.io/gorm"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/tools/errs"
)

type (
	ldbFriendRow = model_struct.LocalFriend
	ldbBlackRow  = model_struct.LocalBlack
	ldbGroupRow  = model_struct.LocalGroup
	ldbMemberRow = model_struct.LocalGroupMember
)

func ldbFriendID(f *ldbFriendRow) string { return f.FriendUserID }
func ldbBlackID(b *ldbBlackRow) string   { return b.BlockUserID }
func ldbGroupID(g *ldbGroupRow) string   { return g.GroupID }
func ldbMemberID(m *ldbMemberRow) string { return m.UserID }

func ldbNotFound(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(errs.Unwrap(err), gorm.ErrRecordNotFound) {
		t.Fatalf("error = %v, want record not found", err)
	}
}

func ldbFullFriend(id string) *ldbFriendRow {
	return &ldbFriendRow{OwnerUserID: ldbUser, FriendUserID: id, Remark: "remark", CreateTime: 1, AddSource: 2,
		OperatorUserID: "op", Nickname: "nick", FaceURL: "face", Ex: "ex", AttachedInfo: "att", IsPinned: true}
}

func TestLocalDBFriend_InsertUpdateDelete(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.InsertFriend(ctx, ldbFullFriend("f1")))
	if err := d.InsertFriend(ctx, ldbFullFriend("f1")); err == nil {
		t.Error("duplicate friend accepted")
	}
	f, err := d.GetFriendInfoByFriendUserID(ctx, "f1")
	ldbNoErr(t, err)
	ldbEqual(t, "friend", *f, *ldbFullFriend("f1"))
	_, err = d.GetFriendInfoByFriendUserID(ctx, "none")
	ldbNotFound(t, err)

	// A full update must be able to clear the remark and unpin.
	cleared := ldbFriendRow{OwnerUserID: ldbUser, FriendUserID: "f1", Nickname: "n2"}
	ldbNoErr(t, d.UpdateFriend(ctx, &cleared))
	f, err = d.GetFriendInfoByFriendUserID(ctx, "f1")
	ldbNoErr(t, err)
	ldbEqual(t, "cleared friend", *f, cleared)
	ldbWantErr(t, d.UpdateFriend(ctx, ldbFullFriend("none")), "no update")

	ldbNoErr(t, d.InsertFriend(ctx, ldbFullFriend("f2")))
	ldbNoErr(t, d.InsertFriend(ctx, &ldbFriendRow{OwnerUserID: "someone else", FriendUserID: "f1"}))
	ldbNoErr(t, d.DeleteFriendDB(ctx, "f1"))
	ldbNoErr(t, d.DeleteFriendDB(ctx, "none"))
	list, err := d.GetAllFriendList(ctx)
	ldbNoErr(t, err)
	ldbIDs(t, "friends of the login user", list, ldbFriendID, "f2")
	n, err := d.GetFriendListCount(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "rows in the table", n, int64(2))
	ldbNoErr(t, d.DeleteAllFriend(ctx))
	n, err = d.GetFriendListCount(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "rows after delete all", n, int64(0))
	ldbNoErr(t, d.DeleteAllFriend(ctx))
}

func TestLocalDBFriend_BatchInsert(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	if d.BatchInsertFriend(ctx, nil) == nil || d.BatchInsertFriend(ctx, []*ldbFriendRow{}) == nil {
		t.Error("empty batch is expected to be reported")
	}
	const n = 500
	rows := make([]*ldbFriendRow, n)
	for i := range rows {
		rows[i] = ldbFullFriend(fmt.Sprint(i))
	}
	ldbNoErr(t, d.BatchInsertFriend(ctx, rows))
	if err := d.BatchInsertFriend(ctx, []*ldbFriendRow{ldbFullFriend("new"), ldbFullFriend("1")}); err == nil {
		t.Error("duplicate accepted")
	}
	got, err := d.GetFriendListCount(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "failed batch stores nothing", got, int64(n))
}

func TestLocalDBFriend_PagesSearchAndLookups(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.BatchInsertFriend(ctx, []*ldbFriendRow{
		{OwnerUserID: ldbUser, FriendUserID: "u1", Nickname: "Cara", Remark: "boss", CreateTime: 1},
		{OwnerUserID: ldbUser, FriendUserID: "u2", Nickname: "Anna", Remark: "u1 friend", CreateTime: 2},
		{OwnerUserID: ldbUser, FriendUserID: "x3", Nickname: "Bob 小", CreateTime: 3},
	}))
	for _, tc := range []struct {
		offset, count int
		want          []string
	}{{0, 2, []string{"u2", "x3"}}, {2, 2, []string{"u1"}}, {3, 2, nil}, {0, 3, []string{"u2", "x3", "u1"}}} {
		page, err := d.GetPageFriendList(ctx, tc.offset, tc.count)
		ldbNoErr(t, err)
		ldbIDs(t, "page ordered by nickname", page, ldbFriendID, tc.want...)
	}
	for _, tc := range []struct {
		keyword          string
		id, nick, remark bool
		want             []string
	}{
		{"u1", true, false, false, []string{"u1"}},
		{"u1", true, true, true, []string{"u2", "u1"}},
		{"u1", false, true, false, nil},
		{"BOSS", false, false, true, []string{"u1"}},
		{"小", false, true, false, []string{"x3"}},
		{"'", true, true, true, nil},
		{"", true, false, false, []string{"x3", "u2", "u1"}},
	} {
		got, err := d.SearchFriendList(ctx, tc.keyword, tc.id, tc.nick, tc.remark)
		ldbNoErr(t, err)
		ldbIDs(t, "search "+tc.keyword, got, ldbFriendID, tc.want...)
	}
	list, err := d.GetFriendInfoList(ctx, []string{"u1", "none"})
	ldbNoErr(t, err)
	ldbIDs(t, "by IDs", list, ldbFriendID, "u1")
	list, err = d.GetFriendInfoList(ctx, nil)
	ldbNoErr(t, err)
	ldbIDs(t, "no IDs", list, ldbFriendID)

	ldbNoErr(t, d.UpdateColumnsFriend(ctx, []string{"u1", "u2", "none"}, map[string]any{"remark": "", "is_pinned": true}))
	f, err := d.GetFriendInfoByFriendUserID(ctx, "u1")
	ldbNoErr(t, err)
	ldbEqual(t, "remark cleared and pinned", f.Remark == "" && f.IsPinned, true)
	f, err = d.GetFriendInfoByFriendUserID(ctx, "x3")
	ldbNoErr(t, err)
	ldbEqual(t, "untouched friend", f.IsPinned, false)
}

func TestLocalDBBlack_InsertQueryDelete(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	full := ldbBlackRow{OwnerUserID: ldbUser, BlockUserID: "b1", Nickname: "n", FaceURL: "f", CreateTime: 1, AddSource: 2, OperatorUserID: "o", Ex: "ex", AttachedInfo: "a"}
	row := full
	ldbNoErr(t, d.InsertBlack(ctx, &row))
	if err := d.InsertBlack(ctx, &row); err == nil {
		t.Error("duplicate accepted")
	}
	ldbNoErr(t, d.InsertBlack(ctx, &ldbBlackRow{OwnerUserID: ldbUser, BlockUserID: "b2"}))
	b, err := d.GetBlackInfoByBlockUserID(ctx, "b1")
	ldbNoErr(t, err)
	ldbEqual(t, "row", *b, full)
	_, err = d.GetBlackInfoByBlockUserID(ctx, "none")
	ldbNotFound(t, err)
	list, err := d.GetBlackInfoList(ctx, []string{"b2", "none"})
	ldbNoErr(t, err)
	ldbIDs(t, "by IDs", list, ldbBlackID, "b2")
	list, err = d.GetBlackInfoList(ctx, nil)
	ldbNoErr(t, err)
	ldbIDs(t, "no IDs", list, ldbBlackID)
	ids, err := d.GetBlackListUserID(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "IDs", fmt.Sprint(ldbSorted(ids)), "[b1 b2]")

	ldbNoErr(t, d.UpdateBlack(ctx, &ldbBlackRow{OwnerUserID: ldbUser, BlockUserID: "b1", Nickname: "n2"}))
	b, err = d.GetBlackInfoByBlockUserID(ctx, "b1")
	ldbNoErr(t, err)
	ldbEqual(t, "nickname", b.Nickname, "n2")
	ldbWantErr(t, d.UpdateBlack(ctx, &ldbBlackRow{OwnerUserID: ldbUser, BlockUserID: "none", Nickname: "x"}), "no update")
	ldbNoErr(t, d.DeleteBlack(ctx, "b1"))
	ldbNoErr(t, d.DeleteBlack(ctx, "b1"))
	list, err = d.GetBlackListDB(ctx)
	ldbNoErr(t, err)
	ldbIDs(t, "left", list, ldbBlackID, "b2")
}

// KNOWN ISSUE, current behavior. The syncer passes the whole server row, but UpdateBlack skips zero values, unlike
// UpdateFriend and UpdateGroup. Right behavior: a face URL or ex cleared on the server is cleared locally too.
func TestKnownIssue_LocalDBUpdateBlackCannotClearFields(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.InsertBlack(ctx, &ldbBlackRow{OwnerUserID: ldbUser, BlockUserID: "b", Nickname: "n", FaceURL: "old", Ex: "old"}))
	ldbNoErr(t, d.UpdateBlack(ctx, &ldbBlackRow{OwnerUserID: ldbUser, BlockUserID: "b", Nickname: "n"}))
	b, err := d.GetBlackInfoByBlockUserID(ctx, "b")
	ldbNoErr(t, err)
	ldbEqual(t, "stale fields", b.FaceURL+","+b.Ex, "old,old")
}

func TestLocalDBGroup_InsertUpdateDelete(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	full := ldbGroupRow{GroupID: "g1", GroupName: "name", Notification: "n", Introduction: "i", FaceURL: "f", CreateTime: 1, Status: 3,
		CreatorUserID: "c", GroupType: 2, OwnerUserID: "o", MemberCount: 5, Ex: "ex", AttachedInfo: "a", NeedVerification: 1,
		LookMemberInfo: 1, ApplyMemberFriend: 1, NotificationUpdateTime: 9, NotificationUserID: "u"}
	row := full
	ldbNoErr(t, d.InsertGroup(ctx, &row))
	if err := d.InsertGroup(ctx, &row); err == nil {
		t.Error("duplicate accepted")
	}
	g, err := d.GetGroupInfoByGroupID(ctx, "g1")
	ldbNoErr(t, err)
	ldbEqual(t, "group", *g, full)
	_, err = d.GetGroupInfoByGroupID(ctx, "none")
	ldbNotFound(t, err)
	cleared := ldbGroupRow{GroupID: "g1", GroupName: "new"}
	ldbNoErr(t, d.UpdateGroup(ctx, &cleared))
	g, err = d.GetGroupInfoByGroupID(ctx, "g1")
	ldbNoErr(t, err)
	ldbEqual(t, "update writes zero values", *g, cleared)
	ldbWantErr(t, d.UpdateGroup(ctx, &ldbGroupRow{GroupID: "none"}), "no update")

	ldbNoErr(t, d.BatchInsertGroup(ctx, []*ldbGroupRow{{GroupID: "g2"}, {GroupID: "g3"}}))
	if d.BatchInsertGroup(ctx, []*ldbGroupRow{{GroupID: "g4"}, {GroupID: "g2"}}) == nil || d.BatchInsertGroup(ctx, nil) == nil {
		t.Error("duplicate or empty batch accepted")
	}
	groups, err := d.GetGroups(ctx, []string{"g2", "g4", "none"})
	ldbNoErr(t, err)
	ldbIDs(t, "by IDs, failed batch not stored", groups, ldbGroupID, "g2")
	groups, err = d.GetGroups(ctx, nil)
	ldbNoErr(t, err)
	ldbIDs(t, "no IDs", groups, ldbGroupID)
	ldbNoErr(t, d.DeleteGroup(ctx, "g1"))
	ldbNoErr(t, d.DeleteGroup(ctx, "none"))
	groups, err = d.GetJoinedGroupListDB(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "joined", len(groups), 2)
	// An empty ID must not turn into "delete everything".
	if err := d.DeleteGroup(ctx, ""); err == nil {
		t.Error("deleting an empty group ID is expected to fail")
	}
	groups, err = d.GetJoinedGroupListDB(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "joined", len(groups), 2)
	ldbNoErr(t, d.DeleteAllGroup(ctx))
	groups, err = d.GetJoinedGroupListDB(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "joined", len(groups), 0)
}

func TestLocalDBGroup_Search(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.BatchInsertGroup(ctx, []*ldbGroupRow{
		{GroupID: "100", GroupName: "Go 200", CreateTime: 1}, {GroupID: "200", GroupName: "Rust", CreateTime: 2}, {GroupID: "300", GroupName: "go 你好", CreateTime: 3}}))
	for _, tc := range []struct {
		keyword  string
		id, name bool
		want     []string
	}{
		{"200", true, false, []string{"200"}}, {"200", true, true, []string{"200", "100"}}, {"GO", false, true, []string{"300", "100"}},
		{"你好", false, true, []string{"300"}}, {"'", true, true, nil}, {"Go", true, false, nil},
	} {
		got, err := d.GetAllGroupInfoByGroupIDOrGroupName(ctx, tc.keyword, tc.id, tc.name)
		ldbNoErr(t, err)
		ldbIDs(t, "search "+tc.keyword, got, ldbGroupID, tc.want...)
	}
}

func ldbSeedMembers(t *testing.T, d *DataBase) {
	t.Helper()
	ldbNoErr(t, d.BatchInsertGroupMember(context.Background(), []*ldbMemberRow{
		{GroupID: "g", UserID: "owner", Nickname: "Olga", RoleLevel: constant.GroupOwner, JoinTime: 10},
		{GroupID: "g", UserID: "admin2", Nickname: "Al", RoleLevel: constant.GroupAdmin, JoinTime: 30},
		{GroupID: "g", UserID: "admin1", Nickname: "Ann", RoleLevel: constant.GroupAdmin, JoinTime: 20},
		{GroupID: "g", UserID: "user2", Nickname: "Al 你", RoleLevel: constant.GroupOrdinaryUsers, JoinTime: 50},
		{GroupID: "g", UserID: "user1", Nickname: "Zed", RoleLevel: constant.GroupOrdinaryUsers, JoinTime: 40},
		{GroupID: "other", UserID: "owner", Nickname: "Al", RoleLevel: constant.GroupOrdinaryUsers, JoinTime: 5},
	}))
}

func TestLocalDBGroupMember_Filters(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMembers(t, d)
	all := []string{"owner", "admin1", "admin2", "user1", "user2"}
	for _, tc := range []struct {
		name   string
		filter int32
		want   []string
	}{
		{"all", constant.GroupFilterAll, all},
		{"owner", constant.GroupFilterOwner, all[:1]},
		{"admin", constant.GroupFilterAdmin, all[1:3]},
		{"ordinary", constant.GroupFilterOrdinaryUsers, all[3:]},
		{"admin and ordinary", constant.GroupFilterAdminAndOrdinaryUsers, all[1:]},
		{"owner and admin", constant.GroupFilterOwnerAndAdmin, all[:3]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.GetGroupMemberListSplit(ctx, "g", tc.filter, 0, 10)
			ldbNoErr(t, err)
			ldbIDs(t, "by role then join time", got, ldbMemberID, tc.want...)
			got, err = d.GetGroupMemberListSplit(ctx, "g", tc.filter, len(tc.want)-1, 10)
			ldbNoErr(t, err)
			ldbIDs(t, "last page", got, ldbMemberID, tc.want[len(tc.want)-1])
			got, err = d.GetGroupMemberListSplit(ctx, "g", tc.filter, len(tc.want), 10)
			ldbNoErr(t, err)
			ldbIDs(t, "past the end", got, ldbMemberID)
			byIDs, err := d.GetGroupMemberListByUserIDs(ctx, "g", tc.filter, append([]string{"none"}, all...))
			ldbNoErr(t, err)
			ids := []string{}
			for _, m := range byIDs {
				ids = append(ids, m.UserID)
			}
			ldbEqual(t, "by user IDs", fmt.Sprint(ldbSorted(ids)), fmt.Sprint(ldbSorted(tc.want)))
		})
	}
	for _, filter := range []int32{-1, 6} {
		if _, err := d.GetGroupMemberListSplit(ctx, "g", filter, 0, 10); err == nil {
			t.Errorf("split accepted filter %d", filter)
		}
		if _, err := d.GetGroupMemberListByUserIDs(ctx, "g", filter, all); err == nil {
			t.Errorf("by user IDs accepted filter %d", filter)
		}
	}
	got, err := d.GetGroupMemberOwnerAndAdminDB(ctx, "g")
	ldbNoErr(t, err)
	ldbIDs(t, "owner and admins, newest first", got, ldbMemberID, "admin2", "admin1", "owner")
}

func TestLocalDBGroupMember_JoinTimeFilter(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMembers(t, d)
	for _, tc := range []struct {
		name          string
		offset, count int
		begin, end    int64
		exclude       []string
		want          []string
	}{
		{"inclusive bounds", 0, 10, 20, 40, nil, []string{"user1", "admin2", "admin1"}},
		{"excluded users", 0, 10, 20, 40, []string{"admin2"}, []string{"user1", "admin1"}},
		{"second page", 2, 2, 0, 100, nil, []string{"admin2", "admin1"}},
		{"inverted range", 0, 10, 40, 20, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.GetGroupMemberListSplitByJoinTimeFilter(ctx, "g", tc.offset, tc.count, tc.begin, tc.end, tc.exclude)
			ldbNoErr(t, err)
			ldbIDs(t, "members", got, ldbMemberID, tc.want...)
		})
	}
}

func TestLocalDBGroupMember_Search(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbSeedMembers(t, d)
	for _, tc := range []struct {
		name, keyword, group string
		nick, id             bool
		offset, count        int
		want                 []string
	}{
		{"nickname", "al", "g", true, false, 0, 10, []string{"admin2", "user2"}},
		{"user ID", "admin", "g", false, true, 0, 10, []string{"admin1", "admin2"}},
		// The OR of the two columns must not escape the group condition.
		{"both columns stay in the group", "a", "g", true, true, 0, 10, []string{"owner", "admin1", "admin2", "user2"}},
		{"all groups", "al", "", true, false, 0, 10, []string{"admin2", "owner", "user2"}},
		{"second page", "al", "g", true, false, 1, 1, []string{"user2"}},
		{"no match", "'", "g", true, true, 0, 10, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.SearchGroupMembersDB(ctx, tc.keyword, tc.group, tc.nick, tc.id, tc.offset, tc.count)
			ldbNoErr(t, err)
			ldbIDs(t, "members", got, ldbMemberID, tc.want...)
		})
	}
	ldbNoErr(t, d.InsertGroupMember(ctx, &ldbMemberRow{GroupID: "g3", UserID: "x", Nickname: "Al", RoleLevel: 20, JoinTime: 99}))
	if _, err := d.SearchGroupMembersDB(ctx, "a", "g", false, false, 0, 10); err == nil {
		t.Error("search without a column accepted")
	}
}

func TestLocalDBGroupMember_InsertUpdateDelete(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	full := ldbMemberRow{GroupID: "g", UserID: "u", Nickname: "n", FaceURL: "f", RoleLevel: 60, JoinTime: 1, JoinSource: 2, InviterUserID: "i", MuteEndTime: 5, OperatorUserID: "o", Ex: "ex", AttachedInfo: "a"}
	row := full
	ldbNoErr(t, d.InsertGroupMember(ctx, &row))
	if d.InsertGroupMember(ctx, &row) == nil || d.BatchInsertGroupMember(ctx, nil) == nil {
		t.Error("duplicate or empty batch accepted")
	}
	m, err := d.GetGroupMemberInfoByGroupIDUserID(ctx, "g", "u")
	ldbNoErr(t, err)
	ldbEqual(t, "member", *m, full)
	_, err = d.GetGroupMemberInfoByGroupIDUserID(ctx, "g", "none")
	ldbNotFound(t, err)
	cleared := ldbMemberRow{GroupID: "g", UserID: "u", RoleLevel: 20}
	ldbNoErr(t, d.UpdateGroupMember(ctx, &cleared))
	m, err = d.GetGroupMemberInfoByGroupIDUserID(ctx, "g", "u")
	ldbNoErr(t, err)
	ldbEqual(t, "update clears nickname and mute", *m, cleared)
	ldbWantErr(t, d.UpdateGroupMember(ctx, &ldbMemberRow{GroupID: "g", UserID: "none"}), "no update")

	ldbSeedMembers(t, d)
	count := func(group string, want int32) {
		t.Helper()
		n, err := d.GetGroupMemberCount(ctx, group)
		ldbNoErr(t, err)
		ldbEqual(t, "count of "+group, n, want)
	}
	count("g", 6)
	count("none", 0)
	some, err := d.GetGroupSomeMemberInfo(ctx, "other", []string{"owner", "u"})
	ldbNoErr(t, err)
	ldbIDs(t, "some", some, ldbMemberID, "owner")
	some, err = d.GetGroupSomeMemberInfo(ctx, "g", nil)
	ldbNoErr(t, err)
	ldbIDs(t, "no IDs", some, ldbMemberID)
	ldbNoErr(t, d.DeleteGroupMember(ctx, "g", "owner"))
	ldbNoErr(t, d.DeleteGroupMember(ctx, "g", "none"))
	count("g", 5)
	count("other", 1)
	list, err := d.GetGroupMemberListByGroupID(ctx, "g")
	ldbNoErr(t, err)
	ldbEqual(t, "listed", len(list), 5)
	ldbNoErr(t, d.DeleteGroupAllMembers(ctx, "g"))
	count("g", 0)
	all, err := d.GetAllGroupMemberList(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "members of other groups stay", len(all), 1)
}
