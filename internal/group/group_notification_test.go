package group

import (
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
)

func TestNotification_AppliedDirectlyWhenTheVersionFollows(t *testing.T) {
	changed := func(edit func(*sdkws.GroupInfo)) *sdkws.GroupInfo { return grpInfo("g1", edit) }
	bob := func(edit func(*sdkws.GroupMemberFullInfo)) *sdkws.GroupMemberFullInfo {
		return grpMember("g1", "bob", constant.GroupOrdinaryUsers, edit)
	}
	carol := grpMember("g1", "carol", constant.GroupOrdinaryUsers)
	fewer := changed(func(g *sdkws.GroupInfo) { g.MemberCount = 2 })
	more := changed(func(g *sdkws.GroupInfo) { g.MemberCount = 4 })
	renamed := changed(func(g *sdkws.GroupInfo) { g.GroupName = "new" })
	muted := changed(func(g *sdkws.GroupInfo) { g.Status = constant.GroupStatusMuted })
	all := []string{"owner", "admin", grpMe, "bob"}
	tests := []struct {
		name        string
		contentType int32
		tips        any
		events      []string
		ids         []string
	}{
		{"1502 group info", constant.GroupInfoSetNotification,
			&sdkws.GroupInfoSetTips{Group: renamed, GroupMemberVersion: 2, GroupMemberVersionID: "m1"}, []string{"GroupInfoChanged g1"}, all},
		{"1504 member quit", constant.MemberQuitNotification,
			&sdkws.MemberQuitTips{Group: fewer, QuitUser: bob(func(*sdkws.GroupMemberFullInfo) {}), GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupInfoChanged g1", "GroupMemberDeleted g1/bob"}, []string{"owner", "admin", grpMe}},
		{"1508 members kicked", constant.MemberKickedNotification,
			&sdkws.MemberKickedTips{Group: fewer, KickedUserList: []*sdkws.GroupMemberFullInfo{bob(func(*sdkws.GroupMemberFullInfo) {}), grpMember("g1", "admin", constant.GroupAdmin)},
				GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupInfoChanged g1", "GroupMemberDeleted g1/admin", "GroupMemberDeleted g1/bob"}, []string{"owner", grpMe}},
		{"1509 member invited", constant.MemberInvitedNotification,
			&sdkws.MemberInvitedTips{Group: more, InvitedUserList: []*sdkws.GroupMemberFullInfo{carol}, GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupInfoChanged g1", "GroupMemberAdded g1/carol"}, append(all[:4:4], "carol")},
		{"1510 member entered", constant.MemberEnterNotification,
			&sdkws.MemberEnterTips{Group: more, EntrantUser: carol, GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupInfoChanged g1", "GroupMemberAdded g1/carol"}, append(all[:4:4], "carol")},
		{"1512 member muted", constant.GroupMemberMutedNotification,
			&sdkws.GroupMemberMutedTips{Group: grpInfo("g1"), MutedUser: bob(func(m *sdkws.GroupMemberFullInfo) { m.MuteEndTime = 9 }), GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupMemberInfoChanged g1/bob"}, all},
		{"1513 member mute cancelled", constant.GroupMemberCancelMutedNotification,
			&sdkws.GroupMemberCancelMutedTips{Group: grpInfo("g1"), MutedUser: bob(func(m *sdkws.GroupMemberFullInfo) { m.MuteEndTime = 1 }), GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupMemberInfoChanged g1/bob"}, all},
		{"1514 group muted", constant.GroupMutedNotification,
			&sdkws.GroupMutedTips{Group: muted, GroupMemberVersion: 2, GroupMemberVersionID: "m1"}, []string{"GroupInfoChanged g1"}, all},
		{"1515 group mute cancelled", constant.GroupCancelMutedNotification,
			&sdkws.GroupCancelMutedTips{Group: changed(func(g *sdkws.GroupInfo) { g.Ex = "x" }), GroupMemberVersion: 2, GroupMemberVersionID: "m1"}, []string{"GroupInfoChanged g1"}, all},
		{"1516 member info", constant.GroupMemberInfoSetNotification,
			&sdkws.GroupMemberInfoSetTips{Group: grpInfo("g1"), ChangedUser: bob(func(m *sdkws.GroupMemberFullInfo) { m.Nickname = "B" }), GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupMemberInfoChanged g1/bob"}, all},
		{"1519 announcement", constant.GroupInfoSetAnnouncementNotification,
			&sdkws.GroupInfoSetAnnouncementTips{Group: changed(func(g *sdkws.GroupInfo) { g.Notification = "read" }), GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupInfoChanged g1"}, all},
		{"1520 group name", constant.GroupInfoSetNameNotification,
			&sdkws.GroupInfoSetNameTips{Group: renamed, GroupMemberVersion: 2, GroupMemberVersionID: "m1"}, []string{"GroupInfoChanged g1"}, all},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.must(f.notify(tt.contentType, tt.tips))
			f.equal("callbacks", f.events(), tt.events)
			f.equal("requests", f.api.routes(), []string(nil))
			f.wantMemberVersion("g1", "m1/2", tt.ids...)

			// The same notification again changes nothing.
			f.must(f.notify(tt.contentType, tt.tips))
			f.equal("callbacks for the repeated notification", f.events(), []string(nil))
			f.wantMemberVersion("g1", "m1/2", tt.ids...)
		})
	}
}

func TestNotification_RoleChangesReloadTheMemberOrder(t *testing.T) {
	tests := []struct {
		name        string
		contentType int32
		tips        any
		events      []string
		order       []*sdkws.GroupMemberFullInfo
	}{
		{"1507 owner transferred", constant.GroupOwnerTransferredNotification,
			&sdkws.GroupOwnerTransferredTips{Group: grpInfo("g1", func(g *sdkws.GroupInfo) { g.OwnerUserID = "bob" }),
				NewGroupOwner: grpMember("g1", "bob", constant.GroupOwner), OldGroupOwnerInfo: grpMember("g1", "owner", constant.GroupOrdinaryUsers),
				GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupInfoChanged g1", "GroupMemberInfoChanged g1/bob", "GroupMemberInfoChanged g1/owner"},
			[]*sdkws.GroupMemberFullInfo{grpMember("g1", "bob", 0), grpMember("g1", "admin", 0), grpMember("g1", "owner", 0), grpMember("g1", grpMe, 0)}},
		{"1517 set to admin", constant.GroupMemberSetToAdminNotification,
			&sdkws.GroupMemberInfoSetTips{Group: grpInfo("g1"), ChangedUser: grpMember("g1", "bob", constant.GroupAdmin), GroupSortVersion: 2, GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupMemberInfoChanged g1/bob"},
			[]*sdkws.GroupMemberFullInfo{grpMember("g1", "owner", 0), grpMember("g1", "admin", 0), grpMember("g1", "bob", 0), grpMember("g1", grpMe, 0)}},
		{"1518 set to ordinary", constant.GroupMemberSetToOrdinaryUserNotification,
			&sdkws.GroupMemberInfoSetTips{Group: grpInfo("g1"), ChangedUser: grpMember("g1", "admin", constant.GroupOrdinaryUsers), GroupSortVersion: 2, GroupMemberVersion: 2, GroupMemberVersionID: "m1"},
			[]string{"GroupMemberInfoChanged g1/admin"},
			[]*sdkws.GroupMemberFullInfo{grpMember("g1", "owner", 0), grpMember("g1", grpMe, 0), grpMember("g1", "bob", 0), grpMember("g1", "admin", 0)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.allMembers(tt.order...)
			f.must(f.notify(tt.contentType, tt.tips))
			f.equal("callbacks", f.events(), tt.events)
			f.equal("requests", f.api.routes(), []string{api.GetFullGroupMemberUserIDs.Route()})
			f.wantMemberVersion("g1", "m1/2", grpMemberIDs(tt.order)...)
		})
	}
}

func TestNotification_MissedVersionTriggersASync(t *testing.T) {
	tests := []struct {
		name      string
		versionID string
		version   uint64
		syncs     int
	}{
		{"gap", "m1", 4, 1},
		{"other version log", "m2", 2, 1},
		{"older than local", "m1", 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g1": {VersionID: tt.versionID, Version: 5, Delete: []string{"admin", "bob"}}})
			f.must(f.notify(constant.MemberQuitNotification, &sdkws.MemberQuitTips{Group: grpInfo("g1"), QuitUser: grpMember("g1", "bob", 0),
				GroupMemberVersion: tt.version, GroupMemberVersionID: tt.versionID}))
			f.equal("requests", f.api.count(api.GetIncrementalGroupMemberBatch.Route()), tt.syncs)
			if tt.syncs == 0 {
				f.equal("callbacks", f.events(), []string(nil))
				f.wantMemberVersion("g1", "m1/1", "owner", "admin", grpMe, "bob")
			} else {
				f.equal("callbacks", f.events(), []string{"GroupMemberDeleted g1/admin", "GroupMemberDeleted g1/bob"})
				f.wantMemberVersion("g1", tt.versionID+"/5", "owner", grpMe)
			}
		})
	}
	t.Run("server does not know the group", func(t *testing.T) {
		f := newGrpFixture(t)
		f.seedTeam()
		f.memberResp(nil)
		if err := f.notify(constant.GroupMutedNotification, &sdkws.GroupMutedTips{Group: grpInfo("g1"), GroupMemberVersion: 9, GroupMemberVersionID: "m1"}); err == nil {
			t.Fatal("the error was lost")
		}
		f.wantMemberVersion("g1", "m1/1", "owner", "admin", grpMe, "bob")
	})
}

func TestNotification_IJoinAGroup(t *testing.T) {
	me := grpMember("g2", grpMe, constant.GroupOrdinaryUsers)
	tests := []struct {
		name        string
		contentType int32
		tips        any
	}{
		{"1501 created", constant.GroupCreatedNotification, &sdkws.GroupCreatedTips{Group: grpInfo("g2")}},
		{"1509 invited together with others", constant.MemberInvitedNotification,
			&sdkws.MemberInvitedTips{Group: grpInfo("g2"), InvitedUserList: []*sdkws.GroupMemberFullInfo{grpMember("g2", "bob", 0), me}}},
		{"1510 application accepted", constant.MemberEnterNotification, &sdkws.MemberEnterTips{Group: grpInfo("g2"), EntrantUser: me}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.allMembers(grpMember("g2", "bob", constant.GroupOwner), me)
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Insert: []*sdkws.GroupInfo{grpInfo("g2")}})
			f.memberResp(map[string]*group.GetIncrementalGroupMemberResp{"g2": {VersionID: "m2", Version: 1, Full: true}})
			f.must(f.notify(tt.contentType, tt.tips))
			f.equal("callbacks", f.events(), []string{"JoinedGroupAdded g2"})
			f.wantGroupVersion("j1/2", "g1", "g2")
			f.wantMemberVersion("g2", "m2/1", "bob", grpMe)
			f.equal("members", f.storedMembers("g2"), map[string]string{"bob": "nick-bob", grpMe: "nick-me"})
		})
	}
	for _, contentType := range []int32{constant.GroupCreatedNotification, constant.MemberEnterNotification, constant.MemberInvitedNotification} {
		f := newGrpFixture(t)
		f.api.fail(api.GetIncrementalJoinGroup.Route())
		tips := &sdkws.MemberEnterTips{Group: grpInfo("g2"), EntrantUser: me}
		if contentType == constant.MemberInvitedNotification {
			f.wantCode(f.notify(contentType, &sdkws.MemberInvitedTips{Group: grpInfo("g2"), InvitedUserList: []*sdkws.GroupMemberFullInfo{me}}), grpErrCode)
		} else {
			f.wantCode(f.notify(contentType, tips), grpErrCode)
		}
	}
}

func TestNotification_ILeaveAGroup(t *testing.T) {
	me := grpMember("g1", grpMe, constant.GroupOrdinaryUsers)
	tests := []struct {
		name        string
		contentType int32
		tips        any
	}{
		{"1504 I quit on another device", constant.MemberQuitNotification, &sdkws.MemberQuitTips{Group: grpInfo("g1"), QuitUser: me}},
		{"1508 I was kicked with others", constant.MemberKickedNotification,
			&sdkws.MemberKickedTips{Group: grpInfo("g1"), KickedUserList: []*sdkws.GroupMemberFullInfo{grpMember("g1", "bob", 0), me}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.seedTeam()
			f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Delete: []string{"g1"}})
			f.must(f.notify(tt.contentType, tt.tips))
			f.equal("callbacks", f.events(), []string{"JoinedGroupDeleted g1"})
			f.equal("member requests", f.api.count(api.GetIncrementalGroupMemberBatch.Route()), 0)
			f.wantGroupVersion("j1/2")
			f.equal("members", f.storedMembers("g1"), map[string]string{})
		})
	}
}

func TestNotification_GroupDismissed(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	dismissed := grpInfo("g1", func(g *sdkws.GroupInfo) { g.Status = constant.GroupStatusDismissed })
	f.joinedResp(&group.GetIncrementalJoinGroupResp{VersionID: "j1", Version: 2, Delete: []string{"g1"}})
	f.must(f.notify(constant.GroupDismissedNotification, &sdkws.GroupDismissedTips{Group: dismissed}))
	f.equal("callbacks", f.events(), []string{"GroupDismissed g1", "JoinedGroupDeleted g1"})
	f.equal("status in the callback", f.lastEvent("GroupDismissed")["status"], any(float64(constant.GroupStatusDismissed)))
}

// KNOWN ISSUE, current behavior. Dismissing a group without removing its members raises only the member
// version on the server (groupDatabase.DismissGroup), and the member sync skips dismissed groups. So the
// joined group sync finds nothing and the local group stays "normal" with all members until the next full
// sync, although the notification holds the new status. The local group should become dismissed.
func TestKnownIssue_DismissedGroupStaysNormalLocally(t *testing.T) {
	f := newGrpFixture(t)
	f.seedTeam()
	f.memberResp(nil) // dismissed groups are left out
	dismissed := grpInfo("g1", func(g *sdkws.GroupInfo) { g.Status = constant.GroupStatusDismissed })
	f.must(f.notify(constant.GroupDismissedNotification, &sdkws.GroupDismissedTips{Group: dismissed}))
	f.equal("callbacks", f.events(), []string{"GroupDismissed g1"})
	f.must(f.g.SyncAllJoinedGroupsAndMembersWithLock(f.ctx)) // reconnecting does not help
	groups, err := f.g.GetJoinedGroupList(f.ctx)
	f.must(err)
	f.equal("local status", groups[0].Status, int32(0))
	f.equal("local members", len(f.storedMembers("g1")), 4)
}

func TestNotification_GroupApplications(t *testing.T) {
	request := &sdkws.GroupRequest{UserInfo: &sdkws.PublicUserInfo{UserID: "carol", Nickname: "Carol"}, ReqMsg: "hi", HandleMsg: "ok", HandleResult: 1}
	tests := []struct {
		name        string
		contentType int32
		tips        func(uuid string) any
		event       string
	}{
		{"1503 added", constant.JoinGroupApplicationNotification, func(id string) any {
			return &sdkws.JoinGroupApplicationTips{Group: grpInfo("g1"), Request: request, Uuid: id}
		}, "GroupApplicationAdded"},
		{"1505 accepted", constant.GroupApplicationAcceptedNotification, func(id string) any {
			return &sdkws.GroupApplicationAcceptedTips{Group: grpInfo("g1"), Request: request, Uuid: id}
		}, "GroupApplicationAccepted"},
		{"1506 rejected", constant.GroupApplicationRejectedNotification, func(id string) any {
			return &sdkws.GroupApplicationRejectedTips{Group: grpInfo("g1"), Request: request, Uuid: id}
		}, "GroupApplicationRejected"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			f.must(f.notify(tt.contentType, tt.tips("u1")))
			f.equal("callbacks", f.events(), []string{tt.event + " g1/carol"})
			got := f.lastEvent(tt.event)
			f.equal("content", []any{got["groupName"], got["nickname"], got["reqMsg"], got["handledMsg"], got["handleResult"]},
				[]any{"name-g1", "Carol", "hi", "ok", float64(1)})
			// An owner who also applied gets the notification twice with the same uuid.
			f.must(f.notify(tt.contentType, tt.tips("u1")))
			f.equal("callbacks for the same uuid", f.events(), []string(nil))
			f.must(f.notify(tt.contentType, tt.tips("u2")))
			f.equal("callbacks for a new uuid", f.events(), []string{tt.event + " g1/carol"})
			f.equal("requests", f.api.routes(), []string(nil))
		})
	}
}

func TestNotification_BadContent(t *testing.T) {
	for contentType := int32(constant.GroupCreatedNotification); contentType <= constant.GroupInfoSetNameNotification; contentType++ {
		f := newGrpFixture(t)
		for _, content := range []string{"", "not json", `{"detail":"not json"}`} {
			msg := &sdkws.MsgData{ContentType: contentType, Content: []byte(content)}
			if err := f.g.doNotification(f.ctx, msg); err == nil {
				t.Errorf("type %d, content %q: no error", contentType, content)
			}
			f.g.DoNotification(f.ctx, msg) // logs the error and returns
		}
		f.equal("callbacks", f.events(), []string(nil))
		f.equal("requests", f.api.routes(), []string(nil))
	}
	f := newGrpFixture(t)
	if err := f.notify(1598, struct{}{}); err == nil {
		t.Error("an unknown type must be an error")
	}
}

// KNOWN ISSUE, current behavior. A notification without a required field panics instead of returning an
// error. Notifications run in the only goroutine that handles messages, and common.DoListener ends after a
// panic, so nothing more arrives until the next login. For a transfer without group the nil check itself
// reads the nil group.
func TestKnownIssue_IncompleteNotificationPanics(t *testing.T) {
	tests := []struct {
		name        string
		contentType int32
		tips        any
	}{
		{"owner transferred without group", constant.GroupOwnerTransferredNotification, &sdkws.GroupOwnerTransferredTips{}},
		{"application without request", constant.JoinGroupApplicationNotification, &sdkws.JoinGroupApplicationTips{Group: grpInfo("g1")}},
		{"quit without user", constant.MemberQuitNotification, &sdkws.MemberQuitTips{Group: grpInfo("g1")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGrpFixture(t)
			defer func() {
				if recover() == nil {
					t.Fatal("no panic: the content is checked now, update this test")
				}
				if !f.g.groupSyncMutex.TryLock() {
					t.Fatal("the lock was not released")
				}
			}()
			_ = f.notify(tt.contentType, tt.tips)
		})
	}
}

// KNOWN ISSUE, current behavior. Duplicates are found by uuid only. A server that does not send a uuid
// makes all applications look the same, so the second one within ten seconds is dropped without a callback.
// An empty uuid should not be used for the comparison.
func TestKnownIssue_ApplicationsWithoutUuidAreDropped(t *testing.T) {
	f := newGrpFixture(t)
	for _, user := range []string{"carol", "dave"} {
		f.must(f.notify(constant.JoinGroupApplicationNotification, &sdkws.JoinGroupApplicationTips{Group: grpInfo("g1"),
			Request: &sdkws.GroupRequest{UserInfo: &sdkws.PublicUserInfo{UserID: user}}}))
	}
	f.equal("callbacks", f.events(), []string{"GroupApplicationAdded g1/carol"})
}
