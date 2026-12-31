package relation

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
)

func TestFriendSync_FirstSyncDownloadsAllPages(t *testing.T) {
	for _, total := range []int{0, 1, 100, 101} {
		t.Run(fmt.Sprint(total), func(t *testing.T) {
			f := newRelFixture(t)
			var all []*sdkws.FriendInfo
			for i := 0; i < total; i++ {
				all = append(all, relFriend(fmt.Sprintf("u%03d", i)))
			}
			f.allFriends(all...)
			f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 3, Full: true})
			f.must(f.r.IncrSyncFriendsWithLock(f.ctx))
			f.equal("stored", len(f.storedFriends()), total)
			f.equal("pages", f.api.count(api.GetFriendList.Route()), total/100+1)
			f.equal("callbacks", f.events(), []string(nil)) // OnSyncServerFinish tells the app to reload
			lvs, err := f.db.GetVersionSync(f.ctx, f.r.friendListTableName(), relMe)
			f.must(err)
			f.equal("version", []any{lvs.VersionID, lvs.Version, len(lvs.UIDList)}, []any{"f1", uint64(3), total})
		})
	}
}

func TestFriendSync_EachKindOfChange(t *testing.T) {
	named := func(nick, face, remark, ex string, pinned bool) *sdkws.FriendInfo {
		return relFriend("bob", func(f *sdkws.FriendInfo) {
			f.FriendUser.Nickname, f.FriendUser.FaceURL, f.Remark, f.Ex, f.IsPinned = nick, face, remark, ex, pinned
		})
	}
	carolWithRemark := relFriend("carol", func(f *sdkws.FriendInfo) { f.Remark = "sis" })
	tests := []struct {
		name     string
		resp     *relation.GetIncrementalFriendsResp
		events   []string
		commands []any
		ids      []string
	}{
		{"nothing new", &relation.GetIncrementalFriendsResp{}, nil, nil, []string{"alice", "bob"}},
		{"added", &relation.GetIncrementalFriendsResp{Insert: []*sdkws.FriendInfo{relFriend("carol")}},
			[]string{"FriendAdded carol"}, relNameUpdates("carol", "nick-carol", "face-carol"), []string{"alice", "bob", "carol"}},
		{"added with a remark", &relation.GetIncrementalFriendsResp{Insert: []*sdkws.FriendInfo{carolWithRemark}},
			[]string{"FriendAdded carol"}, relNameUpdates("carol", "sis", "face-carol"), []string{"alice", "bob", "carol"}},
		{"nickname", &relation.GetIncrementalFriendsResp{Update: []*sdkws.FriendInfo{named("B", "face-bob", "", "", false)}},
			[]string{"FriendInfoChanged bob"}, relNameUpdates("bob", "B", "face-bob"), []string{"alice", "bob"}},
		{"avatar", &relation.GetIncrementalFriendsResp{Update: []*sdkws.FriendInfo{named("nick-bob", "new", "", "", false)}},
			[]string{"FriendInfoChanged bob"}, relNameUpdates("bob", "nick-bob", "new"), []string{"alice", "bob"}},
		{"remark is shown instead of the nickname", &relation.GetIncrementalFriendsResp{Update: []*sdkws.FriendInfo{named("nick-bob", "face-bob", "bro", "", false)}},
			[]string{"FriendInfoChanged bob"}, relNameUpdates("bob", "bro", "face-bob"), []string{"alice", "bob"}},
		{"pin and ex leave the conversation alone", &relation.GetIncrementalFriendsResp{Update: []*sdkws.FriendInfo{named("nick-bob", "face-bob", "", "x", true)}},
			[]string{"FriendInfoChanged bob"}, nil, []string{"alice", "bob"}},
		{"deleted", &relation.GetIncrementalFriendsResp{Delete: []string{"bob"}}, []string{"FriendDeleted bob"}, nil, []string{"alice"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRelFixture(t)
			f.seedFriends(relFriend("alice"), relFriend("bob"))
			tt.resp.VersionID, tt.resp.Version = "f1", 2
			f.friendsResp(tt.resp)
			f.must(f.r.IncrSyncFriends(f.ctx))
			f.equal("callbacks", f.events(), tt.events)
			f.equal("messages and conversations", f.commands(), tt.commands)
			f.equal("stored", f.storedFriends(), tt.ids)
			if tt.events != nil {
				f.wantVersion("f1/2", tt.ids...)
			}
			sent := relSent(f.api, api.GetIncrementalFriends)
			f.equal("request", []any{sent.UserID, sent.VersionID, sent.Version}, []any{relMe, "f1", uint64(1)})
		})
	}
}

func TestFriendSync_ClearedFieldsAreCleared(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("bob", func(i *sdkws.FriendInfo) { i.Remark, i.Ex, i.IsPinned = "bro", "x", true }))
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 2, Update: []*sdkws.FriendInfo{relFriend("bob")}})
	f.must(f.r.IncrSyncFriends(f.ctx))
	list, err := f.r.GetFriendList(f.ctx, false)
	f.must(err)
	f.equal("friend", []any{list[0].Remark, list[0].Ex, list[0].IsPinned}, []any{"", "", false})
	f.equal("conversation name", f.commands(), relNameUpdates("bob", "nick-bob", "face-bob"))
}

func TestFriendSync_PinningReloadsTheOrder(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("alice"), relFriend("bob"))
	pinned := relFriend("bob", func(i *sdkws.FriendInfo) { i.IsPinned = true })
	f.allFriends(pinned, relFriend("alice"))
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 2, SortVersion: 2, Update: []*sdkws.FriendInfo{pinned}})
	f.must(f.r.IncrSyncFriends(f.ctx))
	f.wantVersion("f1/2", "bob", "alice")
	page, err := f.r.GetFriendListPage(f.ctx, 0, 1, false)
	f.must(err)
	f.equal("first friend", relFriendIDs(page), []string{"bob"})
}

func TestFriendSync_ServerVersionReset(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("alice"), relFriend("bob"))
	f.allFriends(relFriend("carol"))
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f2", Version: 1, Full: true})
	f.must(f.r.IncrSyncFriends(f.ctx))
	f.equal("stored", f.storedFriends(), []string{"carol"})
	f.wantVersion("f2/1", "carol")
}

// KNOWN ISSUE, current behavior. See TestKnownIssue_FullSyncToEmptyKeepsOldIDs in pkg/syncer. After a full
// sync without friends the old IDs stay in the version record, so the paged friend list asks the server for
// people who are no friends any more. The ID list should be empty.
func TestKnownIssue_FullSyncToNoFriendsKeepsOldIDs(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("alice"))
	f.allFriends()
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f2", Version: 1, Full: true})
	f.must(f.r.IncrSyncFriends(f.ctx))
	f.equal("stored", f.storedFriends(), []string{})
	f.wantVersion("f2/1", "alice")
}

func TestFriendSync_ErrorsKeepTheVersion(t *testing.T) {
	for name, route := range map[string]string{
		"incremental request": api.GetIncrementalFriends.Route(),
		"friend list":         api.GetFriendList.Route(),
		"ID list":             api.GetFullFriendUserIDs.Route(),
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.seedFriends(relFriend("alice"))
			f.allFriends(relFriend("bob"))
			f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f2", Version: 1, Full: true})
			f.api.fail(route)
			if err := f.r.IncrSyncFriendsWithLock(f.ctx); err == nil {
				t.Fatal("the error was lost")
			}
			f.wantVersion("f1/1", "alice")
			if !f.r.relationSyncMutex.TryLock() {
				t.Fatal("the lock was not released")
			}
		})
	}
}

func TestFriendSync_ConcurrentSyncsReportEachChangeOnce(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("alice"))
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 2, Insert: []*sdkws.FriendInfo{relFriend("bob")}})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.r.IncrSyncFriendsWithLock(f.ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	f.equal("callbacks", f.events(), []string{"FriendAdded bob"})
	f.wantVersion("f1/2", "alice", "bob")
}

func TestFriendSync_UpdateClearsTheUserCache(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("bob"))
	f.r.user.UserCache().Store("bob", &model_struct.LocalUser{UserID: "bob", Nickname: "old"})
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 2, Update: []*sdkws.FriendInfo{relFriend("bob", func(i *sdkws.FriendInfo) { i.Ex = "x" })}})
	f.must(f.r.IncrSyncFriends(f.ctx))
	if _, ok := f.r.user.UserCache().Load("bob"); ok {
		t.Fatal("the old user is still cached")
	}
}

func TestBlackSync_AddsAndRemoves(t *testing.T) {
	syncs := map[string]func(*Relation, context.Context) error{
		"with callbacks":    (*Relation).SyncAllBlackList,
		"without callbacks": (*Relation).SyncAllBlackListWithoutNotice,
	}
	for name, sync := range syncs {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.seedBlacks("stays", "goes")
			f.serverBlacks(relBlack("stays"), relBlack("comes"))
			f.must(sync(f.r, f.ctx))
			f.equal("stored", f.storedBlacks(), []string{"comes", "stays"})
			want := []string{"BlackAdded comes", "BlackDeleted goes"}
			if name == "without callbacks" {
				want = nil
			}
			f.equal("callbacks", f.events(), want)

			f.serverBlacks()
			f.must(sync(f.r, f.ctx))
			f.equal("stored after the list was emptied", f.storedBlacks(), []string{})

			f.seedBlacks("stays")
			f.api.fail(api.GetBlackList.Route())
			f.wantCode(sync(f.r, f.ctx), relErrCode)
			f.equal("stored after an error", f.storedBlacks(), []string{"stays"})
			f.serverBlacks()
			f.must(f.db.Close(f.ctx))
			if err := sync(f.r, f.ctx); err == nil {
				t.Fatal("the database error was lost")
			}
		})
	}
}

func TestBlackSync_ReadsAllPages(t *testing.T) {
	f := newRelFixture(t)
	var all []*sdkws.BlackInfo
	for i := 0; i < 201; i++ {
		all = append(all, relBlack(fmt.Sprintf("u%d", i)))
	}
	f.serverBlacks(all...)
	f.must(f.r.SyncAllBlackListWithoutNotice(f.ctx))
	f.equal("stored", len(f.storedBlacks()), 201)
	f.equal("pages", f.api.count(api.GetBlackList.Route()), 2)
}

// KNOWN ISSUE, current behavior. UpdateBlack skips empty fields, so an extension field that was emptied on
// the server is never emptied locally, and every sync tries the same update again. It should become empty.
func TestKnownIssue_EmptiedBlackFieldKeepsItsOldValue(t *testing.T) {
	f := newRelFixture(t)
	f.seedBlacks("bob")
	emptied := relBlack("bob")
	emptied.Ex = ""
	f.serverBlacks(emptied)
	f.must(f.r.SyncAllBlackList(f.ctx))
	list, err := f.r.GetBlackList(f.ctx)
	f.must(err)
	f.equal("ex", list[0].Ex, "ex")
}

func TestNotification_WhichOnesSyncTheFriends(t *testing.T) {
	fromTo := func(from, to string) *sdkws.FromToUserID { return &sdkws.FromToUserID{FromUserID: from, ToUserID: to} }
	owned := func(owner, id string) *sdkws.FriendInfo {
		return relFriend(id, func(i *sdkws.FriendInfo) { i.OwnerUserID = owner })
	}
	friends, blacks := api.GetIncrementalFriends.Route(), api.GetBlackList.Route()
	tests := []struct {
		name        string
		contentType int32
		tips        any
		request     string
	}{
		{"1204 added by me", constant.FriendAddedNotification, &sdkws.FriendAddedTips{Friend: owned(relMe, "bob")}, friends},
		{"1204 I was added", constant.FriendAddedNotification, &sdkws.FriendAddedTips{Friend: owned("bob", relMe)}, friends},
		{"1204 others", constant.FriendAddedNotification, &sdkws.FriendAddedTips{Friend: owned("bob", "carol")}, ""},
		{"1204 without friend", constant.FriendAddedNotification, &sdkws.FriendAddedTips{}, ""},
		{"1204 without user", constant.FriendAddedNotification, &sdkws.FriendAddedTips{Friend: &sdkws.FriendInfo{OwnerUserID: relMe}}, ""},
		{"1205 deleted by me", constant.FriendDeletedNotification, &sdkws.FriendDeletedTips{FromToUserID: fromTo(relMe, "bob")}, friends},
		{"1205 deleted by the other", constant.FriendDeletedNotification, &sdkws.FriendDeletedTips{FromToUserID: fromTo("bob", relMe)}, ""},
		{"1205 without IDs", constant.FriendDeletedNotification, &sdkws.FriendDeletedTips{}, ""},
		{"1206 remark set by me", constant.FriendRemarkSetNotification, &sdkws.FriendInfoChangedTips{FromToUserID: fromTo(relMe, "bob")}, friends},
		{"1206 remark set by the other", constant.FriendRemarkSetNotification, &sdkws.FriendInfoChangedTips{FromToUserID: fromTo("bob", relMe)}, ""},
		{"1206 without IDs", constant.FriendRemarkSetNotification, &sdkws.FriendInfoChangedTips{}, ""},
		{"1207 blocked by me", constant.BlackAddedNotification, &sdkws.BlackAddedTips{FromToUserID: fromTo(relMe, "bob")}, blacks},
		{"1207 blocked by the other", constant.BlackAddedNotification, &sdkws.BlackAddedTips{FromToUserID: fromTo("bob", relMe)}, ""},
		{"1208 unblocked by me", constant.BlackDeletedNotification, &sdkws.BlackDeletedTips{FromToUserID: fromTo(relMe, "bob")}, blacks},
		{"1208 unblocked by the other", constant.BlackDeletedNotification, &sdkws.BlackDeletedTips{FromToUserID: fromTo("bob", relMe)}, ""},
		{"1209 a friend changed", constant.FriendInfoUpdatedNotification, &sdkws.UserInfoUpdatedTips{UserID: "bob"}, friends},
		{"1209 I changed", constant.FriendInfoUpdatedNotification, &sdkws.UserInfoUpdatedTips{UserID: relMe}, ""},
		{"1210 my friends changed", constant.FriendsInfoUpdateNotification, &sdkws.FriendsInfoUpdateTips{FromToUserID: fromTo(relMe, relMe)}, friends},
		{"1210 others", constant.FriendsInfoUpdateNotification, &sdkws.FriendsInfoUpdateTips{FromToUserID: fromTo("bob", "carol")}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRelFixture(t)
			f.must(f.notify(tt.contentType, tt.tips))
			var want []string
			if tt.request != "" {
				want = []string{tt.request}
			}
			f.equal("requests", f.api.routes(), want)
			if tt.request != "" {
				f.api.fail(tt.request)
				f.wantCode(f.notify(tt.contentType, tt.tips), relErrCode)
			}
		})
	}
}

func TestNotification_FriendApplications(t *testing.T) {
	request := &sdkws.FriendRequest{FromUserID: "bob", ToUserID: relMe, ReqMsg: "hi", HandleMsg: "ok", HandleResult: 1}
	f := newRelFixture(t)
	f.must(f.notify(constant.FriendApplicationNotification, &sdkws.FriendApplicationTips{Request: request}))
	f.equal("1203", f.events(), []string{"ApplicationAdded bob"})
	f.must(f.notify(constant.FriendApplicationRejectedNotification, &sdkws.FriendApplicationRejectedTips{Request: request}))
	f.equal("1202", f.events(), []string{"ApplicationRejected me"})
	f.equal("requests", f.api.routes(), []string(nil))

	// An accepted application also brings the new friend.
	f.seedFriends(relFriend("alice"))
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 2, Insert: []*sdkws.FriendInfo{relFriend("bob")}})
	f.must(f.notify(constant.FriendApplicationApprovedNotification, &sdkws.FriendApplicationApprovedTips{Request: request}))
	f.equal("1201", f.events(), []string{"ApplicationAccepted me", "FriendAdded bob"})
	f.must(f.notify(constant.FriendApplicationApprovedNotification, &sdkws.FriendApplicationApprovedTips{}))
	f.equal("1201 without request", f.events(), []string(nil))
	f.equal("syncs", f.api.count(api.GetIncrementalFriends.Route()), 2)
	f.api.fail(api.GetIncrementalFriends.Route())
	f.wantCode(f.notify(constant.FriendApplicationApprovedNotification, &sdkws.FriendApplicationApprovedTips{}), relErrCode)
}

func TestNotification_BadContent(t *testing.T) {
	f := newRelFixture(t)
	for contentType := int32(constant.FriendApplicationApprovedNotification); contentType <= constant.FriendsInfoUpdateNotification; contentType++ {
		for _, content := range []string{"", "not json", `{"detail":"not json"}`} {
			msg := &sdkws.MsgData{ContentType: contentType, Content: []byte(content)}
			if err := f.r.doNotification(f.ctx, msg); err == nil {
				t.Errorf("type %d, content %q: no error", contentType, content)
			}
			f.r.DoNotification(f.ctx, msg) // logs the error and returns
		}
	}
	if err := f.notify(1298, struct{}{}); err == nil {
		t.Error("an unknown type must be an error")
	}
	f.equal("callbacks", f.events(), []string(nil))
	f.equal("requests", f.api.routes(), []string(nil))
}

// KNOWN ISSUE, current behavior. These notifications are not checked for missing data and panic, while the
// approved, deleted and remark ones are. A panic ends the goroutine that handles messages until the next
// login. They should be ignored or return an error.
func TestKnownIssue_IncompleteNotificationPanics(t *testing.T) {
	tests := []struct {
		name        string
		contentType int32
		tips        any
	}{
		{"application without request", constant.FriendApplicationNotification, &sdkws.FriendApplicationTips{}},
		{"rejection without request", constant.FriendApplicationRejectedNotification, &sdkws.FriendApplicationRejectedTips{}},
		{"black added without IDs", constant.BlackAddedNotification, &sdkws.BlackAddedTips{}},
		{"black deleted without IDs", constant.BlackDeletedNotification, &sdkws.BlackDeletedTips{}},
		{"friends changed without IDs", constant.FriendsInfoUpdateNotification, &sdkws.FriendsInfoUpdateTips{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRelFixture(t)
			defer func() {
				if recover() == nil {
					t.Fatal("no panic: the content is checked now, update this test")
				}
			}()
			_ = f.notify(tt.contentType, tt.tips)
		})
	}
}

// KNOWN ISSUE, current behavior. The black list is read page by page without a version. When somebody is
// blocked on another device between two pages, the last person of the first page is sent again. Sync does not
// skip repeated entries, inserts the person twice and stops with an error, so the rest of the list is
// missing until the next sync. Repeated entries should be ignored.
func TestKnownIssue_ShiftedBlackListPageStopsTheSync(t *testing.T) {
	f := newRelFixture(t)
	relHandle(f.api, api.GetBlackList, func(req *relation.GetPaginationBlacksReq) *relation.GetPaginationBlacksResp {
		var all []*sdkws.BlackInfo
		for i := 0; i < 202; i++ {
			all = append(all, relBlack(fmt.Sprintf("u%03d", i)))
		}
		if req.Pagination.PageNumber == 2 { // a new entry at the front moves everything by one
			all = append([]*sdkws.BlackInfo{relBlack("newest")}, all...)
		}
		return &relation.GetPaginationBlacksResp{Blacks: relPage(all, req.Pagination)}
	})
	if err := f.r.SyncAllBlackList(f.ctx); err == nil {
		t.Fatal("no error: repeated entries are ignored now, update this test")
	}
	f.equal("stored of 203", len(f.storedBlacks()), 200)
}

func TestFriendSync_DatabaseFailureIsReturned(t *testing.T) {
	for name, resp := range map[string]*relation.GetIncrementalFriendsResp{
		"insert": {Insert: []*sdkws.FriendInfo{relFriend("bob")}},
		"delete": {Delete: []string{"alice"}},
		"full":   {Full: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRelFixture(t)
			f.seedFriends(relFriend("alice"))
			f.allFriends(relFriend("bob"))
			resp.VersionID, resp.Version = "f1", 2
			// The file is closed while the request is running, as on a logout.
			relHandle(f.api, api.GetIncrementalFriends, func(*relation.GetIncrementalFriendsReq) *relation.GetIncrementalFriendsResp {
				_ = f.db.Close(context.Background())
				return resp
			})
			if err := f.r.IncrSyncFriendsWithLock(f.ctx); err == nil {
				t.Fatal("the database error was lost")
			}
			f.equal("callbacks", f.events(), []string(nil))
		})
	}
}
