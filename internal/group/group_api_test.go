package group

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
)

func TestCreateGroup_FillsInTheCreatorAndStoresTheGroup(t *testing.T) {
	for _, owner := range []string{"", "bob"} {
		t.Run("owner "+owner, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			created := grpInfo("g2")
			f.allMembers(grpMember("g2", grpMe, constant.GroupOwner), grpMember("g2", "bob", constant.GroupOrdinaryUsers))
			grpReply(f.api, api.CreateGroup, &group.CreateGroupResp{GroupInfo: created})
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Insert: []*sdkws.GroupInfo{created}})
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g2": {VersionID: "m2", Version: 1, Full: true}})

			got, err := f.g.CreateGroup(f.ctx, &group.CreateGroupReq{OwnerUserID: owner, MemberUserIDs: []string{"bob"}, AdminUserIDs: []string{"carol"},
				GroupInfo: &sdkws.GroupInfo{GroupName: "new", GroupType: constant.WorkingGroup}})
			f.must(err)
			f.equal("result", got.GroupID, "g2")
			sent := grpSent(f.api, api.CreateGroup)
			wantOwner := owner
			if owner == "" {
				wantOwner = grpMe
			}
			f.equal("request", []any{sent.OwnerUserID, sent.GroupInfo.CreatorUserID, sent.GroupInfo.GroupName, sent.MemberUserIDs, sent.AdminUserIDs},
				[]any{wantOwner, grpMe, "new", []string{"bob"}, []string{"carol"}})
			f.equal("callbacks", f.events(), []string{"JoinedGroupAdded g2"})
			f.wantGroupVersion("j1/2", "g1", "g2")
			f.wantMemberVersion("g2", "m2/1", grpMe, "bob")
		})
	}
}

func TestCreateGroup_OnlyWorkingGroupsAreAllowed(t *testing.T) {
	f := newGrpFixture(t)
	for _, groupType := range []int32{0, 1, 3, -1} {
		_, err := f.g.CreateGroup(f.ctx, &group.CreateGroupReq{GroupInfo: &sdkws.GroupInfo{GroupType: groupType}})
		f.wantCode(err, sdkerrs.GroupTypeErr)
	}
	f.equal("requests", f.api.routes(), []string(nil))
}

// grpAction is an API method that asks the server to change something.
type grpAction struct {
	name  string
	route string
	run   func(*Group, context.Context) error
	sync  string // route of the sync that must follow, empty for none
}

func grpActions() []grpAction {
	joined, members := api.GetIncrementalJoinGroup.Route(), api.GetIncrementalGroupMemberBatch.Route()
	return []grpAction{
		{"JoinGroup", api.JoinGroup.Route(), func(g *Group, ctx context.Context) error { return g.JoinGroup(ctx, "g1", "hi", 3, "ex") }, ""},
		{"QuitGroup", api.QuitGroup.Route(), func(g *Group, ctx context.Context) error { return g.QuitGroup(ctx, "g1") }, joined},
		{"DismissGroup", api.DismissGroup.Route(), func(g *Group, ctx context.Context) error { return g.DismissGroup(ctx, "g1") }, joined},
		{"SetGroupInfo", api.SetGroupInfoEx.Route(), func(g *Group, ctx context.Context) error {
			return g.SetGroupInfo(ctx, &group.SetGroupInfoExReq{GroupID: "g1", GroupName: wrapperspb.String("n")})
		}, members},
		{"ChangeGroupMute on", api.MuteGroup.Route(), func(g *Group, ctx context.Context) error { return g.ChangeGroupMute(ctx, "g1", true) }, members},
		{"ChangeGroupMute off", api.CancelMuteGroup.Route(), func(g *Group, ctx context.Context) error { return g.ChangeGroupMute(ctx, "g1", false) }, members},
		{"ChangeGroupMemberMute on", api.MuteGroupMember.Route(), func(g *Group, ctx context.Context) error { return g.ChangeGroupMemberMute(ctx, "g1", "bob", 60) }, ""},
		{"ChangeGroupMemberMute off", api.CancelMuteGroupMember.Route(), func(g *Group, ctx context.Context) error { return g.ChangeGroupMemberMute(ctx, "g1", "bob", 0) }, ""},
		{"TransferGroupOwner", api.TransferGroup.Route(), func(g *Group, ctx context.Context) error { return g.TransferGroupOwner(ctx, "g1", "bob") }, members},
		{"KickGroupMember", api.KickGroupMember.Route(), func(g *Group, ctx context.Context) error {
			return g.KickGroupMember(ctx, "g1", "spam", []string{"bob"})
		}, members},
		{"SetGroupMemberInfo", api.SetGroupMemberInfo.Route(), func(g *Group, ctx context.Context) error {
			return g.SetGroupMemberInfo(ctx, &group.SetGroupMemberInfo{GroupID: "g1", UserID: "bob", Nickname: wrapperspb.String("B")})
		}, members},
		{"InviteUserToGroup", api.InviteUserToGroup.Route(), func(g *Group, ctx context.Context) error {
			return g.InviteUserToGroup(ctx, "g1", "welcome", []string{"carol"})
		}, members},
		{"AcceptGroupApplication", api.AcceptGroupApplication.Route(), func(g *Group, ctx context.Context) error {
			return g.AcceptGroupApplication(ctx, "g1", "carol", "ok")
		}, ""},
		{"RefuseGroupApplication", api.AcceptGroupApplication.Route(), func(g *Group, ctx context.Context) error {
			return g.RefuseGroupApplication(ctx, "g1", "carol", "no")
		}, ""},
	}
}

// accept makes the server answer every changing request with success.
func (a *grpAPI) accept() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, action := range grpActions() {
		a.handlers[action.route] = func([]byte) (any, int) { return struct{}{}, 0 }
	}
}

func TestActions_SendOneRequestAndThenSync(t *testing.T) {
	for _, action := range grpActions() {
		t.Run(action.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.api.accept()
			f.must(action.run(f.g, f.ctx))
			want := []string{action.route}
			if action.sync != "" {
				want = append(want, action.sync)
			}
			f.equal("requests", f.api.routes(), want)
		})
	}
}

func TestActions_RefusedByTheServerChangeNothing(t *testing.T) {
	for _, action := range grpActions() {
		t.Run(action.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.api.fail(action.route)
			f.wantCode(action.run(f.g, f.ctx), grpErrCode)
			f.equal("requests", f.api.routes(), []string{action.route})
			f.equal("callbacks", f.events(), []string(nil))
			f.equal("members", len(f.storedMembers("g1")), 4)
			f.wantGroupVersion("j1/1", "g1")
		})
	}
	t.Run("CreateGroup", func(t *testing.T) {
		f := newGrpFixture(t)
		f.api.fail(api.CreateGroup.Route())
		_, err := f.g.CreateGroup(f.ctx, &group.CreateGroupReq{GroupInfo: &sdkws.GroupInfo{GroupType: constant.WorkingGroup}})
		f.wantCode(err, grpErrCode)
		f.equal("requests", len(f.api.routes()), 1)
	})
}

func TestActions_SyncErrorIsReturned(t *testing.T) {
	for _, action := range grpActions() {
		if action.sync == "" {
			continue
		}
		t.Run(action.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.api.accept()
			f.api.fail(action.sync)
			f.wantCode(action.run(f.g, f.ctx), grpErrCode)
			if !f.g.groupSyncMutex.TryLock() {
				t.Fatal("the lock was not released")
			}
		})
	}
	for _, route := range []string{api.GetIncrementalJoinGroup.Route(), api.GetIncrementalGroupMemberBatch.Route()} {
		t.Run("CreateGroup "+route, func(t *testing.T) {
			f := newGrpFixture(t)
			grpReply(f.api, api.CreateGroup, &group.CreateGroupResp{GroupInfo: grpInfo("g2")})
			f.api.fail(route)
			_, err := f.g.CreateGroup(f.ctx, &group.CreateGroupReq{GroupInfo: &sdkws.GroupInfo{GroupType: constant.WorkingGroup}})
			f.wantCode(err, grpErrCode)
		})
	}
}

func TestActions_RequestContent(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.api.accept()
	for _, action := range grpActions() {
		f.must(action.run(f.g, f.ctx))
		switch action.name {
		case "AcceptGroupApplication", "RefuseGroupApplication":
			sent, msg, result := grpSent(f.api, api.AcceptGroupApplication), "ok", int32(constant.GroupResponseAgree)
			if action.name == "RefuseGroupApplication" {
				msg, result = "no", constant.GroupResponseRefuse
			}
			f.equal(action.name, []any{sent.GroupID, sent.FromUserID, sent.HandledMsg, sent.HandleResult}, []any{"g1", "carol", msg, result})
		}
	}
	join := grpSent(f.api, api.JoinGroup)
	f.equal("JoinGroup", []any{join.GroupID, join.ReqMessage, join.JoinSource, join.InviterUserID, join.Ex}, []any{"g1", "hi", int32(3), grpMe, "ex"})
	quit := grpSent(f.api, api.QuitGroup)
	f.equal("QuitGroup", []any{quit.GroupID, quit.UserID}, []any{"g1", grpMe})
	f.equal("DismissGroup", grpSent(f.api, api.DismissGroup).GroupID, "g1")
	info := grpSent(f.api, api.SetGroupInfoEx)
	f.equal("SetGroupInfo", []any{info.GroupID, info.GroupName.GetValue(), info.Notification == nil}, []any{"g1", "n", true})
	f.equal("MuteGroup", grpSent(f.api, api.MuteGroup).GroupID, "g1")
	f.equal("CancelMuteGroup", grpSent(f.api, api.CancelMuteGroup).GroupID, "g1")
	mute := grpSent(f.api, api.MuteGroupMember)
	f.equal("MuteGroupMember", []any{mute.GroupID, mute.UserID, mute.MutedSeconds}, []any{"g1", "bob", uint32(60)})
	cancel := grpSent(f.api, api.CancelMuteGroupMember)
	f.equal("CancelMuteGroupMember", []any{cancel.GroupID, cancel.UserID}, []any{"g1", "bob"})
	transfer := grpSent(f.api, api.TransferGroup)
	f.equal("TransferGroup", []any{transfer.GroupID, transfer.OldOwnerUserID, transfer.NewOwnerUserID}, []any{"g1", grpMe, "bob"})
	kick := grpSent(f.api, api.KickGroupMember)
	f.equal("KickGroupMember", []any{kick.GroupID, kick.Reason, kick.KickedUserIDs}, []any{"g1", "spam", []string{"bob"}})
	member := grpSent(f.api, api.SetGroupMemberInfo).Members
	f.equal("SetGroupMemberInfo", []any{len(member), member[0].GroupID, member[0].UserID, member[0].Nickname.GetValue(), member[0].RoleLevel == nil},
		[]any{1, "g1", "bob", "B", true})
	invite := grpSent(f.api, api.InviteUserToGroup)
	f.equal("InviteUserToGroup", []any{invite.GroupID, invite.Reason, invite.InvitedUserIDs}, []any{"g1", "welcome", []string{"carol"}})
}

func TestQuitGroup_RemovesTheGroupLocally(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.api.accept()
	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Delete: []string{"g1"}})
	f.must(f.g.QuitGroup(f.ctx, "g1"))
	f.equal("callbacks", f.events(), []string{"JoinedGroupDeleted g1"})
	joined, err := f.g.IsJoinGroup(f.ctx, "g1")
	f.must(err)
	f.equal("joined", joined, false)
}

// Converted to uint32, -1 would mute the member for 136 years.
func TestChangeGroupMemberMute_SecondsOutOfRangeAreRejected(t *testing.T) {
	f := newGrpFixture(t)
	f.api.accept()
	for _, seconds := range []int{-1, math.MinInt32, math.MaxUint32 + 1} {
		if err := f.g.ChangeGroupMemberMute(f.ctx, "g1", "bob", seconds); !sdkerrs.ErrArgs.Is(err) {
			t.Fatalf("%d seconds: err = %v, want ErrArgs", seconds, err)
		}
	}
	f.equal("requests", f.api.routes(), []string(nil))
	f.must(f.g.ChangeGroupMemberMute(f.ctx, "g1", "bob", math.MaxUint32))
	f.equal("seconds", grpSent(f.api, api.MuteGroupMember).MutedSeconds, uint32(math.MaxUint32))
}

// The server raises only the member version when the group info changes.
func TestSetGroupInfo_UpdatesTheLocalGroup(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.api.accept()
	f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: "m1", Version: 2,
		Group: grpInfo("g1", func(g *sdkws.GroupInfo) { g.GroupName = "new" })}})
	f.must(f.g.SetGroupInfo(f.ctx, &group.SetGroupInfoExReq{GroupID: "g1", GroupName: wrapperspb.String("new")}))
	f.equal("group", f.storedGroups(), map[string]string{"g1": "new"})

	// An administrator of the app can change a group without being in it; it must not appear as joined.
	members := f.api.count(api.GetIncrementalGroupMemberBatch.Route())
	f.must(f.g.SetGroupInfo(f.ctx, &group.SetGroupInfoExReq{GroupID: "foreign", GroupName: wrapperspb.String("new")}))
	f.equal("member requests", f.api.count(api.GetIncrementalGroupMemberBatch.Route()), members)
}

func TestGroupApplications_PagesAndFilters(t *testing.T) {
	list := []*sdkws.GroupRequest{{UserInfo: &sdkws.PublicUserInfo{UserID: "carol"}, GroupInfo: grpInfo("g1"), ReqMsg: "hi"}}
	f := newGrpFixture(t)
	grpReply(f.api, api.GetRecvGroupApplicationList, &group.GetGroupApplicationListResp{GroupRequests: list})
	grpReply(f.api, api.GetSendGroupApplicationList, &group.GetUserReqApplicationListResp{GroupRequests: list})
	tests := []struct {
		name                  string
		offset, count         int32
		pageNumber, showCount int32
	}{
		{"first page", 0, 10, 1, 10},
		{"second page", 10, 10, 2, 10},
		{"negative offset is the first page", -5, 10, 1, 10},
		{"no count reads everything", 0, 0, 1, 200},
		{"negative count reads everything", 0, -1, 1, 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.g.GetGroupApplicationListAsRecipient(f.ctx, &sdk_params_callback.GetGroupApplicationListAsRecipientReq{
				GroupIDs: []string{"g1"}, HandleResults: []int32{0}, Offset: tt.offset, Count: tt.count})
			f.must(err)
			f.equal("received", []any{len(got), got[0].UserID, got[0].GroupName, got[0].ReqMsg}, []any{1, "carol", "name-g1", "hi"})
			recv := grpSent(f.api, api.GetRecvGroupApplicationList)
			f.equal("request", []any{recv.FromUserID, recv.GroupIDs, recv.HandleResults, recv.Pagination.PageNumber, recv.Pagination.ShowNumber},
				[]any{grpMe, []string{"g1"}, []int32{0}, tt.pageNumber, tt.showCount})

			got, err = f.g.GetGroupApplicationListAsApplicant(f.ctx, &sdk_params_callback.GetGroupApplicationListAsApplicantReq{
				GroupIDs: []string{"g1"}, HandleResults: []int32{1, -1}, Offset: tt.offset, Count: tt.count})
			f.must(err)
			f.equal("sent", len(got), 1)
			send := grpSent(f.api, api.GetSendGroupApplicationList)
			f.equal("request", []any{send.UserID, send.GroupIDs, send.HandleResults, send.Pagination.PageNumber, send.Pagination.ShowNumber},
				[]any{grpMe, []string{"g1"}, []int32{1, -1}, tt.pageNumber, tt.showCount})
		})
	}
	f.api.fail(api.GetRecvGroupApplicationList.Route())
	f.api.fail(api.GetSendGroupApplicationList.Route())
	for _, count := range []int32{0, 10} {
		_, err := f.g.GetGroupApplicationListAsRecipient(f.ctx, &sdk_params_callback.GetGroupApplicationListAsRecipientReq{Count: count})
		f.wantCode(err, grpErrCode)
		_, err = f.g.GetGroupApplicationListAsApplicant(f.ctx, &sdk_params_callback.GetGroupApplicationListAsApplicantReq{Count: count})
		f.wantCode(err, grpErrCode)
	}
}

func TestGroupApplications_UnalignedOffsetStartsAtTheOffset(t *testing.T) {
	f := newGrpFixture(t)
	var all []*sdkws.GroupRequest
	for i := 0; i < 13; i++ {
		all = append(all, &sdkws.GroupRequest{UserInfo: &sdkws.PublicUserInfo{UserID: "carol"}, GroupInfo: grpInfo("g1"), ReqMsg: fmt.Sprint(i)})
	}
	grpHandle(f.api, api.GetRecvGroupApplicationList, func(req *group.GetGroupApplicationListReq) *group.GetGroupApplicationListResp {
		return &group.GetGroupApplicationListResp{GroupRequests: grpPage(all, req.Pagination)}
	})
	grpHandle(f.api, api.GetSendGroupApplicationList, func(req *group.GetUserReqApplicationListReq) *group.GetUserReqApplicationListResp {
		return &group.GetUserReqApplicationListResp{GroupRequests: grpPage(all, req.Pagination)}
	})
	recv, err := f.g.GetGroupApplicationListAsRecipient(f.ctx, &sdk_params_callback.GetGroupApplicationListAsRecipientReq{Offset: 5, Count: 10})
	f.must(err)
	sent, err := f.g.GetGroupApplicationListAsApplicant(f.ctx, &sdk_params_callback.GetGroupApplicationListAsApplicantReq{Offset: 2, Count: 10})
	f.must(err)
	f.equal("received", []any{len(recv), recv[0].ReqMsg}, []any{8, "5"})
	f.equal("sent", []any{len(sent), sent[0].ReqMsg, sent[9].ReqMsg}, []any{10, "2", "11"})
}

func TestGroupApplicationUnhandledCount(t *testing.T) {
	f := newGrpFixture(t)
	grpReply(f.api, api.GetGroupApplicationUnhandledCount, &group.GetGroupApplicationUnhandledCountResp{Count: 7})
	n, err := f.g.GetGroupApplicationUnhandledCount(f.ctx, &sdk_params_callback.GetGroupApplicationUnhandledCountReq{Time: 123})
	f.must(err)
	f.equal("count", n, int32(7))
	sent := grpSent(f.api, api.GetGroupApplicationUnhandledCount)
	f.equal("request", []any{sent.UserID, sent.Time}, []any{grpMe, int64(123)})
	f.api.fail(api.GetGroupApplicationUnhandledCount.Route())
	_, err = f.g.GetGroupApplicationUnhandledCount(f.ctx, &sdk_params_callback.GetGroupApplicationUnhandledCountReq{})
	f.wantCode(err, grpErrCode)
}

func TestMissingArgumentsAreRejected(t *testing.T) {
	f := newGrpFixture(t)
	if _, err := f.g.CreateGroup(f.ctx, &group.CreateGroupReq{}); !sdkerrs.ErrArgs.Is(err) {
		t.Fatalf("create without group info: err = %v, want ErrArgs", err)
	}
	if _, err := f.g.SearchGroupMembers(f.ctx, &sdk_params_callback.SearchGroupMembersParam{GroupID: "g1", IsSearchUserID: true}); !sdkerrs.ErrArgs.Is(err) {
		t.Fatalf("member search without keyword: err = %v, want ErrArgs", err)
	}
	f.equal("requests", f.api.routes(), []string(nil))
}

// An application whose applicant or group no longer exists must not hide the others.
func TestGroupApplications_DeletedUserOrGroup(t *testing.T) {
	f := newGrpFixture(t)
	grpReply(f.api, api.GetRecvGroupApplicationList, &group.GetGroupApplicationListResp{GroupRequests: []*sdkws.GroupRequest{
		{GroupInfo: grpInfo("g1"), ReqMsg: "no user"},
		{UserInfo: &sdkws.PublicUserInfo{UserID: "carol"}, ReqMsg: "no group"},
		{GroupInfo: grpInfo("g1"), UserInfo: &sdkws.PublicUserInfo{UserID: "carol"}, ReqMsg: "hi"}}})
	got, err := f.g.GetGroupApplicationListAsRecipient(f.ctx, &sdk_params_callback.GetGroupApplicationListAsRecipientReq{Count: 10})
	f.must(err)
	var rows []string
	for _, r := range got {
		rows = append(rows, r.GroupID+"/"+r.UserID+"/"+r.ReqMsg)
	}
	f.equal("applications", rows, []string{"g1//no user", "/carol/no group", "g1/carol/hi"})
}
