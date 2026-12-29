package group

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
)

func grpConversationUpdate(groupID, name, face string) common.UpdateConNode {
	return common.UpdateConNode{Action: constant.UpdateConFaceUrlAndNickName, Args: common.SourceIDAndSessionType{
		SourceID: groupID, SessionType: constant.ReadGroupChatType, FaceURL: face, Nickname: name}}
}

func grpSenderInfo(m *sdkws.GroupMemberFullInfo) common.UpdateMessageInfo {
	return common.UpdateMessageInfo{SessionType: constant.ReadGroupChatType, UserID: m.UserID, FaceURL: m.FaceURL, Nickname: m.Nickname, GroupID: m.GroupID}
}

func TestSyncAllGroups_FirstLoginDownloadsGroupsAndMembers(t *testing.T) {
	for name, run := range map[string]func(*Group, context.Context) error{
		"with lock":    (*Group).SyncAllJoinedGroupsAndMembersWithLock,
		"without lock": (*Group).SyncAllJoinedGroupsAndMembers,
	} {
		t.Run(name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.allGroups(grpInfo("g2"), grpInfo("g1"))
			f.allMembers(grpMember("g1", "owner", constant.GroupOwner), grpMember("g1", grpMe, constant.GroupOrdinaryUsers), grpMember("g2", grpMe, constant.GroupOwner))
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 5, Full: true})
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{
				"g1": {VersionID: "m1", Version: 3, Full: true, Group: grpInfo("g1")},
				"g2": {VersionID: "m2", Version: 1, Full: true, Group: grpInfo("g2")},
			})
			f.must(run(f.g, f.ctx))
			f.equal("groups", f.storedGroups(), map[string]string{"g1": "name-g1", "g2": "name-g2"})
			f.equal("members of g1", f.storedMembers("g1"), map[string]string{"owner": "nick-owner", grpMe: "nick-me"})
			f.wantGroupVersion("j1/5", "g2", "g1")
			f.wantMemberVersion("g1", "m1/3", "owner", grpMe)
			f.wantMemberVersion("g2", "m2/1", grpMe)
			f.equal("callbacks", f.events(), []string(nil)) // OnSyncServerFinish tells the app to reload
		})
	}
}

func TestSyncAllGroups_NothingNew(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.must(f.g.SyncAllJoinedGroupsAndMembersWithLock(f.ctx))
	f.equal("callbacks", f.events(), []string(nil))
	f.wantGroupVersion("j1/1", "g1")
	req := grpSent(f.api, api.GetIncrementalJoinGroup)
	f.equal("asked with the local version", []any{req.UserID, req.VersionID, req.Version}, []any{grpMe, "j1", uint64(1)})
	members := grpSent(f.api, api.GetIncrementalGroupMemberBatch)
	f.equal("asked for", []any{members.UserID, len(members.ReqList), members.ReqList[0].GroupID, members.ReqList[0].VersionID, members.ReqList[0].Version},
		[]any{grpMe, 1, "g1", "m1", uint64(1)})
}

func TestIncrSyncJoinGroup_EachKindOfChange(t *testing.T) {
	renamed := grpInfo("g1", func(g *sdkws.GroupInfo) { g.GroupName = "new name" })
	newFace := grpInfo("g1", func(g *sdkws.GroupInfo) { g.FaceURL = "new face" })
	newNotice := grpInfo("g1", func(g *sdkws.GroupInfo) { g.Notification = "read this" })
	dismissed := grpInfo("g1", func(g *sdkws.GroupInfo) { g.Status = constant.GroupStatusDismissed })
	tests := []struct {
		name     string
		resp     *group.GetIncrementalJoinGroupResp
		events   []string
		commands []any
		ids      []string
		members  int // left in g1
	}{
		{"joined", &group.GetIncrementalJoinGroupResp{Insert: []*sdkws.GroupInfo{grpInfo("g2")}},
			[]string{"JoinedGroupAdded g2"}, []any{grpConversationUpdate("g2", "name-g2", "face-g2")}, []string{"g1", "g2"}, 4},
		{"renamed", &group.GetIncrementalJoinGroupResp{Update: []*sdkws.GroupInfo{renamed}},
			[]string{"GroupInfoChanged g1"}, []any{grpConversationUpdate("g1", "new name", "face-g1")}, []string{"g1"}, 4},
		{"new avatar", &group.GetIncrementalJoinGroupResp{Update: []*sdkws.GroupInfo{newFace}},
			[]string{"GroupInfoChanged g1"}, []any{grpConversationUpdate("g1", "name-g1", "new face")}, []string{"g1"}, 4},
		{"new announcement leaves the conversation alone", &group.GetIncrementalJoinGroupResp{Update: []*sdkws.GroupInfo{newNotice}},
			[]string{"GroupInfoChanged g1"}, nil, []string{"g1"}, 4},
		{"dismissed", &group.GetIncrementalJoinGroupResp{Update: []*sdkws.GroupInfo{dismissed}},
			[]string{"GroupDismissed g1"}, nil, []string{"g1"}, 0},
		{"left", &group.GetIncrementalJoinGroupResp{Delete: []string{"g1"}},
			[]string{"JoinedGroupDeleted g1"}, nil, nil, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			tt.resp.VersionID, tt.resp.Version = "j1", 2
			f.joinedResp(tt.resp)
			f.must(f.g.IncrSyncJoinGroup(f.ctx))
			f.equal("callbacks", f.events(), tt.events)
			f.equal("conversation updates", f.commands(), tt.commands)
			f.wantGroupVersion("j1/2", tt.ids...)
			f.equal("members left", len(f.storedMembers("g1")), tt.members)
		})
	}
}

func TestIncrSyncJoinGroup_LeavingRemovesEverythingAboutTheGroup(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Delete: []string{"g1"}})
	f.must(f.g.IncrSyncJoinGroup(f.ctx))
	f.equal("groups", f.storedGroups(), map[string]string{})
	f.wantMemberVersion("g1", "none")
	f.equal("member count in the callback", f.lastEvent("JoinedGroupDeleted")["memberCount"], any(float64(0)))
}

func TestIncrSyncJoinGroup_FullDownloadUsesPages(t *testing.T) {
	for _, total := range []int{1, 100, 101} {
		t.Run(fmt.Sprint(total), func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedGroups(grpInfo("left"))
			var all []*sdkws.GroupInfo
			for i := 0; i < total; i++ {
				all = append(all, grpInfo(fmt.Sprintf("g%03d", i)))
			}
			f.allGroups(all...)
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j2", Version: 1, Full: true})
			ids, err := f.g.IncrSyncJoinGroupAndGetIDs(f.ctx)
			f.must(err)
			f.equal("returned IDs", len(ids), total)
			f.equal("stored groups", len(f.storedGroups()), total)
			f.equal("pages", f.api.count(api.GetJoinedGroupList.Route()), total/100+1)
			version, _ := f.storedVersion(f.g.groupTableName(), grpMe)
			f.equal("version", version, "j2/1")
		})
	}
}

func TestIncrSyncJoinGroup_ErrorsKeepTheVersion(t *testing.T) {
	for name, route := range map[string]string{
		"incremental request": api.GetIncrementalJoinGroup.Route(),
		"group list":          api.GetJoinedGroupList.Route(),
		"ID list":             api.GetFullJoinedGroupIDs.Route(),
	} {
		t.Run(name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedGroups(grpInfo("g1"))
			f.allGroups(grpInfo("g2"))
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j2", Version: 1, Full: true})
			f.api.fail(route)
			if err := f.g.IncrSyncJoinGroup(f.ctx); err == nil {
				t.Fatal("the error was lost")
			}
			f.wantGroupVersion("j1/1", "g1")
			f.equal("callbacks", f.events(), []string(nil))
		})
	}
}

func TestMemberSync_EachKindOfChange(t *testing.T) {
	carol := grpMember("g1", "carol", constant.GroupOrdinaryUsers)
	bobRenamed := grpMember("g1", "bob", constant.GroupOrdinaryUsers, func(m *sdkws.GroupMemberFullInfo) { m.Nickname = "Bobby" })
	bobMuted := grpMember("g1", "bob", constant.GroupOrdinaryUsers, func(m *sdkws.GroupMemberFullInfo) { m.MuteEndTime = 999 })
	tests := []struct {
		name     string
		resp     *group.GetIncrementalGroupMemberResp
		events   []string
		commands []any
		ids      []string
	}{
		{"joined", &group.GetIncrementalGroupMemberResp{Insert: []*sdkws.GroupMemberFullInfo{carol}},
			[]string{"GroupMemberAdded g1/carol"},
			[]any{common.UpdateMessageNode{Action: constant.UpdateMsgFaceUrlAndNickName, Args: grpSenderInfo(carol)}},
			[]string{"owner", "admin", grpMe, "bob", "carol"}},
		{"renamed", &group.GetIncrementalGroupMemberResp{Update: []*sdkws.GroupMemberFullInfo{bobRenamed}},
			[]string{"GroupMemberInfoChanged g1/bob"},
			[]any{
				common.UpdateMessageNode{Action: constant.UpdateMsgFaceUrlAndNickName, Args: grpSenderInfo(bobRenamed)},
				common.UpdateConNode{Action: constant.UpdateLatestMessageFaceUrlAndNickName, Args: grpSenderInfo(bobRenamed)},
			},
			[]string{"owner", "admin", grpMe, "bob"}},
		{"muted: messages keep their sender info", &group.GetIncrementalGroupMemberResp{Update: []*sdkws.GroupMemberFullInfo{bobMuted}},
			[]string{"GroupMemberInfoChanged g1/bob"}, nil, []string{"owner", "admin", grpMe, "bob"}},
		{"left", &group.GetIncrementalGroupMemberResp{Delete: []string{"bob"}},
			[]string{"GroupMemberDeleted g1/bob"}, nil, []string{"owner", "admin", grpMe}},
		{"only the group info changed", &group.GetIncrementalGroupMemberResp{Group: grpInfo("g1", func(g *sdkws.GroupInfo) { g.MemberCount = 9 })},
			[]string{"GroupInfoChanged g1"}, nil, []string{"owner", "admin", grpMe, "bob"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			tt.resp.VersionID, tt.resp.Version = "m1", 2
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": tt.resp})
			f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
			f.equal("callbacks", f.events(), tt.events)
			f.equal("messages and conversations", f.commands(), tt.commands)
			f.wantMemberVersion("g1", "m1/2", tt.ids...)
			f.equal("stored members", len(f.storedMembers("g1")), len(tt.ids))
		})
	}
}

func TestMemberSync_RoleChangeReloadsTheOrder(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.allMembers(grpMember("g1", "owner", constant.GroupOwner), grpMember("g1", "admin", constant.GroupAdmin),
		grpMember("g1", "bob", constant.GroupAdmin), grpMember("g1", grpMe, constant.GroupOrdinaryUsers))
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 2, SortVersion: 2,
		Update: []*sdkws.GroupMemberFullInfo{grpMember("g1", "bob", constant.GroupAdmin)}}})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
	f.wantMemberVersion("g1", "m1/2", "owner", "admin", "bob", grpMe)
	f.equal("full downloads", f.api.count(api.GetGroupMemberList.Route()), 0)
}

func TestMemberSync_NoGroupsMeansNoRequest(t *testing.T) {
	f := newGrpFixture(t)
	f.must(f.g.IncrSyncGroupAndMember(f.ctx))
	f.must(f.g.IncrSyncJoinGroupMember(f.ctx)) // no local groups either
	f.equal("requests", f.api.routes(), []string(nil))

	f.seedGroups(grpInfo("g1"), grpInfo("g2"))
	f.must(f.g.IncrSyncJoinGroupMember(f.ctx)) // no IDs: all local groups
	f.equal("groups asked for", len(grpSent(f.api, api.GetIncrementalGroupMemberBatch).ReqList), 2)
}

func TestMemberSync_LargeGroupStoresTheFirstThousandMembers(t *testing.T) {
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1", func(g *sdkws.GroupInfo) { g.MemberCount = 1101 }))
	var all []*sdkws.GroupMemberFullInfo
	for i := 0; i < 1101; i++ {
		all = append(all, grpMember("g1", fmt.Sprintf("u%04d", i), constant.GroupOrdinaryUsers))
	}
	f.allMembers(all...)
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m9", Version: 1, Full: true}})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1"))
	f.equal("stored", len(f.storedMembers("g1")), 1000)
	f.wantMemberVersion("g1", "m9/1", grpMemberIDs(all)...)
	complete, err := f.g.CheckGroupMemberFullSync(f.ctx, "g1")
	f.must(err)
	f.equal("complete", complete, false)

	// The rest is fetched page by page when it is needed.
	page, err := f.g.GetGroupMemberList(f.ctx, "g1", constant.GroupFilterAll, 999, 2)
	f.must(err)
	f.equal("page", grpLocalIDs(page), []string{"u0999", "u1000"})
	f.equal("fetched", grpSent(f.api, api.GetGroupMembersInfo).UserIDs, []string{"u1000"})
	some, err := f.g.GetSpecifiedGroupMembersInfo(f.ctx, "g1", []string{"u1100", "u0001"})
	f.must(err)
	f.equal("specified", grpLocalIDs(some), []string{"u1100", "u0001"})
	f.equal("stored now", len(f.storedMembers("g1")), 1002)
}

func TestMemberSync_SplitsManyGroupsIntoRequests(t *testing.T) {
	const total = 501 // one more than one request may hold
	f := newGrpFixture(t)
	var ids []string
	for i := 0; i < total; i++ {
		ids = append(ids, fmt.Sprintf("g%d", i))
	}
	var mu sync.Mutex
	asked := map[string]int{}
	var sizes []int
	grpHandle(f.api, api.GetIncrementalGroupMemberBatch, func(req *group.BatchGetIncrementalGroupMemberReq) *group.BatchGetIncrementalGroupMemberResp {
		mu.Lock()
		defer mu.Unlock()
		list := map[string]*group.GetIncrementalGroupMemberResp{}
		for _, r := range req.ReqList {
			asked[r.GroupID]++
			list[r.GroupID] = &group.GetIncrementalGroupMemberResp{}
		}
		sizes = append(sizes, len(req.ReqList))
		return &group.BatchGetIncrementalGroupMemberResp{RespList: list}
	})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, ids...))
	f.equal("request sizes", sizes, []int{500, 1})
	f.equal("groups asked for", len(asked), total)
}

func TestMemberSync_AsksAgainForGroupsLeftOut(t *testing.T) {
	// The server stops after 500 changes and skips dismissed groups.
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1"), grpInfo("g2"), grpInfo("gone"))
	round := 0
	grpHandle(f.api, api.GetIncrementalGroupMemberBatch, func(req *group.BatchGetIncrementalGroupMemberReq) *group.BatchGetIncrementalGroupMemberResp {
		round++
		list := map[string]*group.GetIncrementalGroupMemberResp{}
		for _, r := range req.ReqList {
			if r.GroupID != "gone" && len(list) == 0 { // one group per answer
				list[r.GroupID] = &group.GetIncrementalGroupMemberResp{VersionID: "m1", Version: 1, Insert: []*sdkws.GroupMemberFullInfo{grpMember(r.GroupID, "bob", constant.GroupOrdinaryUsers)}}
			}
		}
		return &group.BatchGetIncrementalGroupMemberResp{RespList: list}
	})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1", "g2", "gone"))
	f.equal("requests", round, 3)
	f.equal("callbacks", f.events(), []string{"GroupMemberAdded g1/bob", "GroupMemberAdded g2/bob"})
	f.wantMemberVersion("gone", "none")
}

func TestMemberSync_RequestErrorIsReturned(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.api.fail(api.GetIncrementalGroupMemberBatch.Route())
	f.wantCode(f.g.IncrSyncGroupAndMember(f.ctx, "g1"), grpErrCode)
	f.wantCode(f.g.SyncAllJoinedGroupsAndMembersWithLock(f.ctx), grpErrCode)
	f.wantCode(f.g.SyncAllJoinedGroupsAndMembers(f.ctx), grpErrCode)
	f.wantMemberVersion("g1", "m1/1", "owner", "admin", grpMe, "bob")

	f.api.fail(api.GetIncrementalJoinGroup.Route())
	f.wantCode(f.g.SyncAllJoinedGroupsAndMembersWithLock(f.ctx), grpErrCode)
	f.wantCode(f.g.SyncAllJoinedGroupsAndMembers(f.ctx), grpErrCode)
}

func TestMemberSync_ConcurrentSyncsReportEachChangeOnce(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 2,
		Insert: []*sdkws.GroupMemberFullInfo{grpMember("g1", "carol", constant.GroupOrdinaryUsers)}, Group: grpInfo("g1", func(g *sdkws.GroupInfo) { g.MemberCount = 5 })}})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.g.SyncAllJoinedGroupsAndMembersWithLock(f.ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	f.equal("callbacks", f.events(), []string{"GroupInfoChanged g1", "GroupMemberAdded g1/carol"})
	f.wantMemberVersion("g1", "m1/2", "owner", "admin", grpMe, "bob", "carol")
}

func TestGetServerJoinGroup_ReadsAllPages(t *testing.T) {
	f := newGrpFixture(t)
	var all []*sdkws.GroupInfo
	for i := 0; i < 201; i++ {
		all = append(all, grpInfo(fmt.Sprintf("g%d", i)))
	}
	f.allGroups(all...)
	groups, err := f.g.GetServerJoinGroup(f.ctx)
	f.must(err)
	f.equal("groups", len(groups), 201)
	f.equal("pages", f.api.count(api.GetJoinedGroupList.Route()), 2)
	f.equal("stored", len(f.storedGroups()), 0)
	f.api.fail(api.GetJoinedGroupList.Route())
	_, err = f.g.GetServerJoinGroup(f.ctx)
	f.wantCode(err, grpErrCode)
}

// KNOWN ISSUE, current behavior. The error of a single group is only logged, because the goroutine drops
// its return value. CreateGroup, InviteUserToGroup, KickGroupMember and the others report success
// although the local members are out of date. The error should be returned.
func TestKnownIssue_MemberSyncErrorIsNotReturned(t *testing.T) {
	f := newGrpFixture(t)
	f.seedGroups(grpInfo("g1"), grpInfo("g2"))
	f.allMembers()
	f.api.fail(api.GetFullGroupMemberUserIDs.Route())
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{
		"g1": {VersionID: "m1", Version: 1, Full: true},
		"g2": {VersionID: "m2", Version: 1, Insert: []*sdkws.GroupMemberFullInfo{grpMember("g2", "bob", constant.GroupOrdinaryUsers)}},
	})
	f.must(f.g.IncrSyncGroupAndMember(f.ctx, "g1", "g2"))
	f.wantMemberVersion("g1", "none")
	f.wantMemberVersion("g2", "m2/1", "bob") // the other group is not affected
}

// KNOWN ISSUE, current behavior. When an answer is empty the next request is not rebuilt, so with more
// than 500 groups the same 500 are requested for ever. The server skips dismissed groups, so an answer is
// empty when all groups of a request are dismissed. It should go on with the remaining groups.
func TestKnownIssue_EmptyBatchAnswerLoopsForever(t *testing.T) {
	f := newGrpFixture(t)
	var ids []string
	for i := 0; i < 501; i++ {
		ids = append(ids, fmt.Sprintf("g%d", i))
	}
	ctx, cancel := context.WithCancel(ccontext.WithOperationID(f.ctx, "loop"))
	defer cancel()
	var requests atomic.Int32
	grpHandle(f.api, api.GetIncrementalGroupMemberBatch, func(req *group.BatchGetIncrementalGroupMemberReq) *group.BatchGetIncrementalGroupMemberResp {
		if len(req.ReqList) != 500 {
			t.Errorf("request with %d groups: the loop moved on, update this test", len(req.ReqList))
		}
		if requests.Add(1) == 6 { // two requests are enough for 501 groups
			cancel()
		}
		return &group.BatchGetIncrementalGroupMemberResp{}
	})
	if err := f.g.IncrSyncGroupAndMember(ctx, ids...); err == nil {
		t.Fatal("the loop ended: update this test")
	}
}

func TestSync_DatabaseFailureIsReturned(t *testing.T) {
	joined := map[string]*group.GetIncrementalJoinGroupResp{
		"insert group": {Insert: []*sdkws.GroupInfo{grpInfo("g2")}},
		"update group": {Update: []*sdkws.GroupInfo{grpInfo("g1", func(g *sdkws.GroupInfo) { g.GroupName = "new" })}},
		"delete group": {Delete: []string{"g1"}},
		"all groups":   {Full: true},
	}
	for name, resp := range joined {
		t.Run(name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.allGroups(grpInfo("g1"))
			resp.VersionID, resp.Version = "j1", 2
			// The file is closed while the request is running, as on a logout.
			grpHandle(f.api, api.GetIncrementalJoinGroup, func(*group.GetIncrementalJoinGroupReq) *group.GetIncrementalJoinGroupResp {
				_ = f.db.Close(context.Background())
				return resp
			})
			if err := f.g.SyncAllJoinedGroupsAndMembersWithLock(f.ctx); err == nil {
				t.Fatal("the database error was lost")
			}
			f.equal("callbacks", f.events(), []string(nil))
			f.equal("member requests", f.api.count(api.GetIncrementalGroupMemberBatch.Route()), 0)
		})
	}
	t.Run("before the request", func(t *testing.T) {
		f := newGrpFixture(t)
		f.must(f.db.Close(f.ctx))
		if f.g.IncrSyncJoinGroup(f.ctx) == nil || f.g.IncrSyncGroupAndMember(f.ctx, "g1") == nil || f.g.IncrSyncJoinGroupMember(f.ctx) == nil {
			t.Fatal("the database error was lost")
		}
		f.equal("requests", f.api.routes(), []string(nil))
	})
}

// KNOWN ISSUE, current behavior. The full group sync clears only the group table. Members and the member
// version of a group that was left meanwhile stay on the device, and a search in all groups still finds
// them. The incremental sync removes them, the full sync should do the same.
func TestKnownIssue_FullSyncKeepsMembersOfLeftGroups(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.allGroups(grpInfo("g2"))
	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j2", Version: 1, Full: true})
	f.must(f.g.IncrSyncJoinGroup(f.ctx))
	f.equal("groups", f.storedGroups(), map[string]string{"g2": "name-g2"})
	f.wantMemberVersion("g1", "m1/1", "owner", "admin", grpMe, "bob")
	found, err := f.g.SearchGroupMembers(f.ctx, &sdk_params_callback.SearchGroupMembersParam{KeywordList: []string{"bob"}, IsSearchUserID: true, Count: 10})
	f.must(err)
	f.equal("found in the group that was left", len(found), 1)
}

// KNOWN ISSUE, current behavior. See TestKnownIssue_FullSyncToEmptyKeepsOldIDs in pkg/syncer. After a full
// sync without groups the old group IDs stay in the version record. The group should not count as joined.
func TestKnownIssue_LeftGroupStillCountsAsJoined(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.allGroups()
	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j2", Version: 1, Full: true})
	f.must(f.g.IncrSyncJoinGroup(f.ctx))
	f.equal("groups", f.storedGroups(), map[string]string{})
	joined, err := f.g.IsJoinGroup(f.ctx, "g1")
	f.must(err)
	f.equal("joined", joined, true)
}
