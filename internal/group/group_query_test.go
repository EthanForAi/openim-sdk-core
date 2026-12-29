package group

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/db_interface"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// serverGroups makes the server know these groups, joined or not.
func (f *grpFixture) serverGroups(groups ...*sdkws.GroupInfo) {
	grpHandle(f.api, api.GetGroupsInfo, func(req *group.GetGroupsInfoReq) *group.GetGroupsInfoResp {
		var found []*sdkws.GroupInfo
		for _, id := range req.GroupIDs {
			for _, g := range groups {
				if g.GroupID == id {
					found = append(found, g)
				}
			}
		}
		return &group.GetGroupsInfoResp{GroupInfos: found}
	})
}

func TestJoinedGroups_ListAndPages(t *testing.T) {
	f := newGrpFixture(t)
	page, err := f.g.GetJoinedGroupListPage(f.ctx, 0, 10) // before the first sync
	f.must(err)
	if page == nil || len(page) != 0 {
		t.Fatalf("got %v, want an empty list", page)
	}
	all, err := f.g.GetJoinedGroupList(f.ctx)
	f.must(err)
	f.equal("groups", len(all), 0)

	f.seedGroups(grpInfo("g3"), grpInfo("g1"), grpInfo("g2"))
	all, err = f.g.GetJoinedGroupList(f.ctx)
	f.must(err)
	f.equal("groups", len(all), 3)
	for _, tt := range []struct {
		offset, count int32
		want          []string
	}{{0, 2, []string{"g3", "g1"}}, {2, 2, []string{"g2"}}, {3, 2, []string{}}, {0, 0, []string{}}} {
		page, err := f.g.GetJoinedGroupListPage(f.ctx, tt.offset, tt.count)
		f.must(err)
		f.equal(fmt.Sprint("page from ", tt.offset), grpGroupIDs(page), tt.want)
	}
	f.equal("requests", f.api.routes(), []string(nil))
	if _, err := f.g.GetJoinedGroupListPage(f.ctx, 4, 1); err == nil {
		t.Fatal("an offset beyond the list must be an error")
	}
}

func TestJoinedGroups_PageLoadsMissingGroupsFromTheServer(t *testing.T) {
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1"), grpInfo("g2"))
	f.must(f.db.DeleteGroup(f.ctx, "g2"))
	complete, err := f.g.CheckLocalGroupFullSync(f.ctx)
	f.must(err)
	f.equal("complete", complete, false)
	f.serverGroups(grpInfo("g2"))
	page, err := f.g.GetJoinedGroupListPage(f.ctx, 0, 10)
	f.must(err)
	f.equal("page", grpGroupIDs(page), []string{"g1", "g2"})
	complete, err = f.g.CheckLocalGroupFullSync(f.ctx)
	f.must(err)
	f.equal("complete after the page was read", complete, true)

	f.must(f.db.DeleteGroup(f.ctx, "g2"))
	f.api.fail(api.GetGroupsInfo.Route())
	_, err = f.g.GetJoinedGroupListPage(f.ctx, 0, 10)
	f.wantCode(err, grpErrCode)
}

func TestSpecifiedGroups_LocalFirstThenServer(t *testing.T) {
	reads := map[string]func(*Group, context.Context, []string) ([]*model_struct.LocalGroup, error){
		"GetSpecifiedGroupsInfo":     (*Group).GetSpecifiedGroupsInfo,
		"GetSpecifiedGroupsInfoSafe": (*Group).GetSpecifiedGroupsInfoSafe,
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedGroups(grpInfo("g1"))
			f.serverGroups(grpInfo("other"))
			got, err := read(f.g, f.ctx, []string{"g1", "other", "ghost"})
			f.must(err)
			f.equal("groups", grpGroupIDs(got), []string{"g1", "other"})
			f.equal("asked for", grpSent(f.api, api.GetGroupsInfo).GroupIDs, []string{"other", "ghost"})
			// A group I have not joined must not appear in my group list.
			f.equal("stored", f.storedGroups(), map[string]string{"g1": "name-g1"})
			f.wantGroupVersion("j1/1", "g1")

			got, err = read(f.g, f.ctx, nil)
			f.must(err)
			f.equal("no IDs", len(got), 0)
			f.equal("requests", f.api.count(api.GetGroupsInfo.Route()), 1)

			f.api.fail(api.GetGroupsInfo.Route())
			_, err = read(f.g, f.ctx, []string{"unknown"})
			f.wantCode(err, grpErrCode)
			f.must(f.db.Close(f.ctx))
			if _, err := read(f.g, f.ctx, []string{"unknown"}); err == nil {
				t.Fatal("the database error was lost")
			}
		})
	}
}

func TestSpecifiedGroupsSafe_CacheFollowsTheSync(t *testing.T) {
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1"))
	f.serverGroups(grpInfo("other"))
	name := func(id string) string {
		got, err := f.g.GetSpecifiedGroupsInfoSafe(f.ctx, []string{id})
		f.must(err)
		if len(got) == 0 {
			return ""
		}
		return got[0].GroupName
	}
	for i := 0; i < 2; i++ {
		f.equal("name", name("other"), "name-other")
	}
	f.equal("requests for two reads", f.api.count(api.GetGroupsInfo.Route()), 1)
	f.equal("name", name("g1"), "name-g1")

	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Update: []*sdkws.GroupInfo{grpInfo("g1", func(g *sdkws.GroupInfo) { g.GroupName = "new" })}})
	f.must(f.g.IncrSyncJoinGroup(f.ctx))
	f.equal("name after an update", name("g1"), "new")

	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 3, Delete: []string{"g1"}})
	f.must(f.g.IncrSyncJoinGroup(f.ctx))
	f.equal("name after leaving", name("g1"), "")
}

func TestFetchGroupOrError(t *testing.T) {
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1"))
	f.serverGroups(grpInfo("other"))
	for _, id := range []string{"g1", "other"} {
		got, err := f.g.FetchGroupOrError(f.ctx, id)
		f.must(err)
		f.equal("group", got.GroupID, id)
	}
	_, err := f.g.FetchGroupOrError(f.ctx, "ghost")
	f.wantCode(err, sdkerrs.GroupIDNotFoundError)
	f.api.fail(api.GetGroupsInfo.Route())
	_, err = f.g.FetchGroupOrError(f.ctx, "ghost")
	f.wantCode(err, grpErrCode)
}

func TestSearchGroups(t *testing.T) {
	f := newGrpFixture(t)
	named := func(id, name string, created int64) *sdkws.GroupInfo {
		return grpInfo(id, func(g *sdkws.GroupInfo) { g.GroupName, g.CreateTime = name, created })
	}
	f.seedGroups(named("100", "alpha", 1), named("200", "beta 100", 2), named("300", "gamma", 3))
	tests := []struct {
		name         string
		keyword      string
		byID, byName bool
		want         []string
	}{
		{"by ID", "100", true, false, []string{"100"}},
		{"by name", "100", false, true, []string{"200"}},
		{"by both, newest first", "100", true, true, []string{"200", "100"}},
		{"part of a name", "amm", false, true, []string{"300"}},
		{"upper case", "ALPHA", false, true, []string{"100"}},
		{"no match", "zzz", true, true, []string{}},
		{"quote is data", "' OR 1=1 --", true, true, []string{}},
		{"empty keyword matches all", "", true, true, []string{"300", "200", "100"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.g.SearchGroups(f.ctx, sdk_params_callback.SearchGroupsParam{KeywordList: []string{tt.keyword}, IsSearchGroupID: tt.byID, IsSearchGroupName: tt.byName})
			f.must(err)
			f.equal("groups", grpGroupIDs(got), tt.want)
		})
	}
	_, err := f.g.SearchGroups(f.ctx, sdk_params_callback.SearchGroupsParam{IsSearchGroupID: true})
	f.wantCode(err, sdkerrs.ArgsError)
	_, err = f.g.SearchGroups(f.ctx, sdk_params_callback.SearchGroupsParam{KeywordList: []string{"a"}})
	f.wantCode(err, sdkerrs.ArgsError)
	f.must(f.db.Close(f.ctx))
	if _, err = f.g.SearchGroups(f.ctx, sdk_params_callback.SearchGroupsParam{KeywordList: []string{"a"}, IsSearchGroupID: true}); err == nil {
		t.Fatal("the database error was lost")
	}
}

func TestSearchGroupMembers(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.must(f.db.InsertGroupMember(f.ctx, &model_struct.LocalGroupMember{GroupID: "g2", UserID: "bob2", Nickname: "other group"}))
	tests := []struct {
		name  string
		param sdk_params_callback.SearchGroupMembersParam
		want  []string
	}{
		{"by user ID", sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", KeywordList: []string{"bo"}, IsSearchUserID: true, Count: 10}, []string{"bob"}},
		{"by nickname", sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", KeywordList: []string{"nick-ad"}, IsSearchMemberNickname: true, Count: 10}, []string{"admin"}},
		{"nickname is not searched by ID", sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", KeywordList: []string{"nick"}, IsSearchUserID: true, Count: 10}, []string{}},
		{"by both, highest role first", sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", KeywordList: []string{"o"}, IsSearchUserID: true, IsSearchMemberNickname: true, Count: 10}, []string{"owner", "bob"}},
		{"no group searches all groups", sdk_params_callback.SearchGroupMembersParam{KeywordList: []string{"bob"}, IsSearchUserID: true, Count: 10}, []string{"bob", "bob2"}},
		{"second page", sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", KeywordList: []string{"nick"}, IsSearchMemberNickname: true, Offset: 1, Count: 1}, []string{"admin"}},
		{"after the last page", sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", KeywordList: []string{"nick"}, IsSearchMemberNickname: true, Offset: 4, Count: 1}, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.g.SearchGroupMembers(f.ctx, &tt.param)
			f.must(err)
			f.equal("members", grpLocalIDs(got), tt.want)
		})
	}
	if _, err := f.g.SearchGroupMembers(f.ctx, &sdk_params_callback.SearchGroupMembersParam{KeywordList: []string{"a"}, Count: 1}); err == nil {
		t.Fatal("no field to search must be an error")
	}
}

func TestGroupMembers_FilterAndPages(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	tests := []struct {
		name                  string
		filter, offset, count int32
		want                  []string
	}{
		{"all", constant.GroupFilterAll, 0, 10, []string{"owner", "admin", grpMe, "bob"}},
		{"all, second page", constant.GroupFilterAll, 2, 2, []string{grpMe, "bob"}},
		{"all, after the last", constant.GroupFilterAll, 4, 2, []string{}},
		{"owner", constant.GroupFilterOwner, 0, 10, []string{"owner"}},
		{"admins", constant.GroupFilterAdmin, 0, 10, []string{"admin"}},
		{"ordinary", constant.GroupFilterOrdinaryUsers, 0, 10, []string{grpMe, "bob"}},
		{"ordinary, second page", constant.GroupFilterOrdinaryUsers, 1, 1, []string{"bob"}},
		{"admins and ordinary", constant.GroupFilterAdminAndOrdinaryUsers, 0, 2, []string{"admin", grpMe}},
		{"owner and admins", constant.GroupFilterOwnerAndAdmin, 0, 10, []string{"owner", "admin"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.g.GetGroupMemberList(f.ctx, "g1", tt.filter, tt.offset, tt.count)
			f.must(err)
			f.equal("members", grpLocalIDs(got), tt.want)
		})
	}
	if _, err := f.g.GetGroupMemberList(f.ctx, "g1", 6, 0, 10); err == nil {
		t.Fatal("an unknown filter must be an error")
	}
	f.equal("requests", f.api.routes(), []string(nil))

	got, err := f.g.GetGroupMemberOwnerAndAdmin(f.ctx, "g1")
	f.must(err)
	f.equal("owner and admins", len(got), 2)
	got, err = f.g.GetGroupMemberOwnerAndAdmin(f.ctx, "unknown")
	f.must(err)
	f.equal("unknown group", len(got), 0)
}

func TestGroupMemberList_AdminPagesAreCutFromTheAdmins(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	for _, tt := range []struct {
		filter, offset, count int32
		want                  []string
	}{
		{constant.GroupFilterAdmin, 0, 1, []string{"admin"}},
		{constant.GroupFilterAdmin, 1, 1, []string{}},
		{constant.GroupFilterOwner, 0, 1, []string{"owner"}},
		{constant.GroupFilterOwnerAndAdmin, 0, 1, []string{"owner"}},
		{constant.GroupFilterOwnerAndAdmin, 1, 5, []string{"admin"}},
		{constant.GroupFilterOwnerAndAdmin, 0, 0, []string{}},
	} {
		got, err := f.g.GetGroupMemberList(f.ctx, "g1", tt.filter, tt.offset, tt.count)
		f.must(err)
		f.equal(fmt.Sprintf("filter %d, offset %d, count %d", tt.filter, tt.offset, tt.count), grpLocalIDs(got), tt.want)
	}
}

func TestGroupMemberList_NegativeArgumentsAreRejected(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	for filter := int32(constant.GroupFilterAll); filter <= constant.GroupFilterOwnerAndAdmin; filter++ {
		for _, args := range [][2]int32{{-1, 5}, {0, -1}} {
			if _, err := f.g.GetGroupMemberList(f.ctx, "g1", filter, args[0], args[1]); !sdkerrs.ErrArgs.Is(err) {
				t.Errorf("filter %d, %v: err = %v, want ErrArgs", filter, args, err)
			}
		}
	}
}

// KNOWN ISSUE, current behavior. The inner function's parameter hides the caller's exclusion list, so the
// page itself is excluded from the query. All members of the page look missing, are fetched from the
// server and inserted a second time, which fails on the unique key. The call works for no synced group.
// It should return the members that joined in the time range, without the excluded ones.
func TestKnownIssue_JoinTimeFilterFailsForLocalMembers(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.allMembers(grpMember("g1", "owner", constant.GroupOwner), grpMember("g1", "admin", constant.GroupAdmin),
		grpMember("g1", grpMe, constant.GroupOrdinaryUsers), grpMember("g1", "bob", constant.GroupOrdinaryUsers))
	_, err := f.g.GetGroupMemberListByJoinTimeFilter(f.ctx, "g1", 0, 2, 0, 0, []string{"owner"})
	if err == nil {
		t.Fatal("no error: the filter works now, update this test")
	}
	f.equal("fetched although local, exclusion ignored", grpSent(f.api, api.GetGroupMembersInfo).UserIDs, []string{"owner", "admin"})
}

func TestGroupMembers_OnlyForJoinedGroups(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	list, err := f.g.GetGroupMemberList(f.ctx, "left", constant.GroupFilterAll, 0, 10)
	f.must(err)
	f.equal("list", len(list), 0)
	list, err = f.g.GetSpecifiedGroupMembersInfo(f.ctx, "left", []string{"bob"})
	f.must(err)
	f.equal("specified", len(list), 0)
	users, err := f.g.GetUsersInGroup(f.ctx, "left", []string{"bob"})
	f.must(err)
	f.equal("users", len(users), 0)
	f.equal("requests", f.api.routes(), []string(nil))
}

func TestGroupMembers_BeforeTheFirstSync(t *testing.T) {
	f := newGrpFixture(t)
	calls := map[string]func() error{
		"GetGroupMemberList": func() error {
			_, err := f.g.GetGroupMemberList(f.ctx, "g1", constant.GroupFilterAll, 0, 1)
			return err
		},
		"GetSpecifiedGroupMembersInfo": func() error {
			_, err := f.g.GetSpecifiedGroupMembersInfo(f.ctx, "g1", []string{"bob"})
			return err
		},
		"GetUsersInGroup":          func() error { _, err := f.g.GetUsersInGroup(f.ctx, "g1", []string{"bob"}); return err },
		"IsJoinGroup":              func() error { _, err := f.g.IsJoinGroup(f.ctx, "g1"); return err },
		"CheckLocalGroupFullSync":  func() error { _, err := f.g.CheckLocalGroupFullSync(f.ctx); return err },
		"CheckGroupMemberFullSync": func() error { _, err := f.g.CheckGroupMemberFullSync(f.ctx, "g1"); return err },
	}
	for name, call := range calls {
		if err := call(); !errs.ErrRecordNotFound.Is(err) {
			t.Errorf("%s: got %v, want ErrRecordNotFound", name, err)
		}
	}
}

func TestGroupMembers_SyncedOnFirstUse(t *testing.T) {
	reads := map[string]func(f *grpFixture) ([]*model_struct.LocalGroupMember, error){
		"GetGroupMemberList": func(f *grpFixture) ([]*model_struct.LocalGroupMember, error) {
			return f.g.GetGroupMemberList(f.ctx, "g1", constant.GroupFilterAll, 0, 10)
		},
		"GetSpecifiedGroupMembersInfo": func(f *grpFixture) ([]*model_struct.LocalGroupMember, error) {
			return f.g.GetSpecifiedGroupMembersInfo(f.ctx, "g1", []string{"bob"})
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedGroups(grpInfo("g1"))
			f.allMembers(grpMember("g1", "bob", constant.GroupOwner))
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 1, Full: true}})
			got, err := read(f)
			f.must(err)
			f.equal("members", grpLocalIDs(got), []string{"bob"})
			f.wantMemberVersion("g1", "m1/1", "bob")

			f = newGrpFixture(t)
			f.seedGroups(grpInfo("g1"))
			f.api.fail(api.GetIncrementalGroupMemberBatch.Route())
			_, err = read(f)
			f.wantCode(err, grpErrCode)
		})
	}
}

func TestSpecifiedGroupMembers_SmallGroupTrustsTheLocalCopy(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	got, err := f.g.GetSpecifiedGroupMembersInfo(f.ctx, "g1", []string{"bob", "stranger"})
	f.must(err)
	f.equal("members", grpLocalIDs(got), []string{"bob"})
	f.equal("requests", f.api.routes(), []string(nil))

	// From 1000 members on the local copy can be incomplete.
	big := newGrpFixture(t)
	big.seedGroups(grpInfo("g1", func(g *sdkws.GroupInfo) { g.MemberCount = 1000 }))
	big.seedMembers(grpMember("g1", "bob", constant.GroupOwner))
	big.allMembers()
	got, err = big.g.GetSpecifiedGroupMembersInfo(big.ctx, "g1", []string{"bob", "stranger"})
	big.must(err)
	big.equal("members", grpLocalIDs(got), []string{"bob"})
	big.equal("asked for", grpSent(big.api, api.GetGroupMembersInfo).UserIDs, []string{"stranger"})
	big.api.fail(api.GetGroupMembersInfo.Route())
	_, err = big.g.GetSpecifiedGroupMembersInfo(big.ctx, "g1", []string{"stranger"})
	big.wantCode(err, grpErrCode)
}

func TestMembership_Checks(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	for id, want := range map[string]bool{"g1": true, "g2": false, "": false} {
		joined, err := f.g.IsJoinGroup(f.ctx, id)
		f.must(err)
		f.equal("joined "+id, joined, want)
	}
	users, err := f.g.GetUsersInGroup(f.ctx, "g1", []string{"bob", "stranger", "owner"})
	f.must(err)
	f.equal("users in the group", users, []string{"bob", "owner"})
	users, err = f.g.GetUsersInGroup(f.ctx, "g1", nil)
	f.must(err)
	f.equal("no users", len(users), 0)

	complete, err := f.g.CheckLocalGroupFullSync(f.ctx)
	f.must(err)
	f.equal("groups complete", complete, true)
	complete, err = f.g.CheckGroupMemberFullSync(f.ctx, "g1")
	f.must(err)
	f.equal("members complete", complete, true)
	f.must(f.db.DeleteGroupMember(f.ctx, "g1", "bob"))
	complete, err = f.g.CheckGroupMemberFullSync(f.ctx, "g1")
	f.must(err)
	f.equal("members complete after a loss", complete, false)
}

func TestGroupMembersInfo_CacheDatabaseServer(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.allMembers(grpMember("g1", "remote", constant.GroupOrdinaryUsers))
	for i := 0; i < 2; i++ {
		got, err := f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"bob", "remote"})
		f.must(err)
		f.equal("members", []any{len(got), got["bob"].Nickname, got["remote"].Nickname}, []any{2, "nick-bob", "nick-remote"})
	}
	f.equal("requests for two reads", f.api.count(api.GetGroupMembersInfo.Route()), 1)
	f.equal("asked for", grpSent(f.api, api.GetGroupMembersInfo).UserIDs, []string{"remote"})
	f.equal("stored members", len(f.storedMembers("g1")), 4)

	// An update must be visible at once.
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 2, Update: []*sdkws.GroupMemberFullInfo{
		grpMember("g1", "bob", constant.GroupOrdinaryUsers, func(m *sdkws.GroupMemberFullInfo) { m.Nickname = "Bobby" })}}})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
	got, err := f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"bob"})
	f.must(err)
	f.equal("nickname after an update", got["bob"].Nickname, "Bobby")

	got, err = f.g.GetGroupMembersInfo(f.ctx, "g1", nil)
	f.must(err)
	if got == nil || len(got) != 0 {
		t.Fatalf("got %v, want an empty map", got)
	}
	f.api.fail(api.GetGroupMembersInfo.Route())
	_, err = f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"stranger"})
	f.wantCode(err, grpErrCode)
	f.must(f.db.Close(f.ctx))
	if _, err = f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"stranger"}); err == nil {
		t.Fatal("the database error was lost")
	}
}

func TestGroupMembersInfo_LeavingClearsTheCache(t *testing.T) {
	leave := map[string]func(*grpFixture){
		"member left": func(f *grpFixture) {
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 2, Delete: []string{"bob"}}})
			f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
		},
		"full sync": func(f *grpFixture) {
			f.allMembers(grpMember("g1", "owner", constant.GroupOwner))
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m2", Version: 1, Full: true}})
			f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
		},
		"group left": func(f *grpFixture) {
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Delete: []string{"g1"}})
			f.must(f.g.IncrSyncJoinGroup(f.ctx))
		},
	}
	for name, run := range leave {
		t.Run(name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.g.groupMemberCache.Store(f.g.buildGroupMemberKey("g2", "bob"), &model_struct.LocalGroupMember{GroupID: "g2", UserID: "bob"})
			_, err := f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"bob"})
			f.must(err)
			run(f)
			_, cached := f.g.groupMemberCache.Load(f.g.buildGroupMemberKey("g1", "bob"))
			f.equal("still cached", cached, false)
			_, cached = f.g.groupMemberCache.Load(f.g.buildGroupMemberKey("g2", "bob"))
			f.equal("other group still cached", cached, true)
		})
	}
}

func TestGroupMembersInfo_RejoinedMemberHasTheNewNickname(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	_, err := f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"bob"})
	f.must(err)
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 2, Delete: []string{"bob"}}})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 3, Insert: []*sdkws.GroupMemberFullInfo{
		grpMember("g1", "bob", constant.GroupOrdinaryUsers, func(m *sdkws.GroupMemberFullInfo) { m.Nickname = "Bobby" })}}})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
	f.equal("stored nickname", f.storedMembers("g1")["bob"], "Bobby")
	got, err := f.g.GetGroupMembersInfo(f.ctx, "g1", []string{"bob"})
	f.must(err)
	f.equal("returned nickname", got["bob"].Nickname, "Bobby")
}

func TestGroupMembersInfoFunc_FetchesWhatIsNotCached(t *testing.T) {
	f := newGrpFixture(t)
	fetches := 0
	fetch := func(_ context.Context, missing []string) ([]*model_struct.LocalGroupMember, error) {
		fetches += len(missing)
		var got []*model_struct.LocalGroupMember
		for _, id := range missing {
			got = append(got, &model_struct.LocalGroupMember{GroupID: "g1", UserID: id})
		}
		return got, nil
	}
	for i := 0; i < 2; i++ {
		got, err := f.g.GetGroupMembersInfoFunc(f.ctx, "g1", []string{"bob"}, fetch)
		f.must(err)
		f.equal("members", len(got), 1)
	}
	f.equal("fetched", fetches, 1)
	_, err := f.g.GetGroupMembersInfoFunc(f.ctx, "g1", []string{"new"}, func(context.Context, []string) ([]*model_struct.LocalGroupMember, error) {
		return nil, errors.New("failed")
	})
	if err == nil {
		t.Fatal("the error was lost")
	}
}

func TestGroupMembersInfoFunc_AsksOnlyForMissingUsers(t *testing.T) {
	f := newGrpFixture(t)
	f.g.groupMemberCache.Store(f.g.buildGroupMemberKey("g1", "cached"), &model_struct.LocalGroupMember{GroupID: "g1", UserID: "cached"})
	var asked []string
	_, err := f.g.GetGroupMembersInfoFunc(f.ctx, "g1", []string{"cached", "a", "b"}, func(_ context.Context, missing []string) ([]*model_struct.LocalGroupMember, error) {
		asked = missing
		return nil, nil
	})
	f.must(err)
	f.equal("asked for", asked, []string{"a", "b"})
}

// grpBrokenMembers fails while the member version is read.
type grpBrokenMembers struct {
	db_interface.DataBase
	table string
}

func (b grpBrokenMembers) GetVersionSync(ctx context.Context, table, entityID string) (*model_struct.LocalVersionSync, error) {
	if table == b.table {
		return nil, errors.New("disk error")
	}
	return b.DataBase.GetVersionSync(ctx, table, entityID)
}

func TestGroupMembers_DatabaseErrorIsReturned(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.g.SetDataBase(grpBrokenMembers{f.db, f.g.groupAndMemberVersionTableName()})
	_, listErr := f.g.GetGroupMemberList(f.ctx, "g1", constant.GroupFilterAll, 0, 1)
	_, someErr := f.g.GetSpecifiedGroupMembersInfo(f.ctx, "g1", []string{"bob"})
	_, usersErr := f.g.GetUsersInGroup(f.ctx, "g1", []string{"bob"})
	for _, err := range []error{listErr, someErr, usersErr} {
		if err == nil {
			t.Fatal("the database error was lost")
		}
	}
	f.equal("requests", f.api.routes(), []string(nil))
}

func TestNotificationFilter(t *testing.T) {
	f := NewNotificationFilter(2, 40*time.Millisecond)
	ran := 0
	f.ExecuteIfNew("a", func() { ran++ })
	f.ExecuteIfNew("a", func() { ran++ })
	if ran != 1 {
		t.Fatalf("ran %d times, want 1", ran)
	}
	// The oldest entry is forgotten when the filter is full.
	if !f.ShouldExecute("b") || !f.ShouldExecute("c") || !f.ShouldExecute("a") {
		t.Fatal("a new ID was refused")
	}
	time.Sleep(50 * time.Millisecond)
	if !f.ShouldExecute("a") {
		t.Fatal("refused after the timeout")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("size 0 must panic")
		}
	}()
	NewNotificationFilter(0, time.Second)
}

func TestNotificationFilter_ConcurrentUseRunsOnce(t *testing.T) {
	f := NewNotificationFilter(NotificationFilterCacheSize, NotificationFilterTimeout)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ran := 0
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.ExecuteIfNew("same", func() { mu.Lock(); ran++; mu.Unlock() })
		}()
	}
	wg.Wait()
	if ran != 1 {
		t.Fatalf("ran %d times, want 1", ran)
	}
}

func TestGroupMemberList_OrdinaryPageSkipsMoreThanHundredAdmins(t *testing.T) {
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1"))
	members := []*sdkws.GroupMemberFullInfo{grpMember("g1", "owner", constant.GroupOwner)}
	for i := 0; i < 100; i++ {
		members = append(members, grpMember("g1", fmt.Sprintf("admin%03d", i), constant.GroupAdmin))
	}
	members = append(members, grpMember("g1", "bob", constant.GroupOrdinaryUsers))
	f.seedMembers(members...)
	f.allMembers(members...)
	got, err := f.g.GetGroupMemberList(f.ctx, "g1", constant.GroupFilterOrdinaryUsers, 0, 10)
	f.must(err)
	f.equal("ordinary members", grpLocalIDs(got), []string{"bob"})
	f.equal("requests", f.api.count(api.GetGroupMembersInfo.Route()), 0)
}
