package relation

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/api"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	sdk "github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/protocol/relation"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/wrapperspb"
)

// relAction is an API method that asks the server to change something.
type relAction struct {
	name  string
	route string
	run   func(*Relation, context.Context) error
	sync  string // route of the sync that must follow, empty for none
}

func relActions() []relAction {
	friends, blacks := api.GetIncrementalFriends.Route(), api.GetBlackList.Route()
	return []relAction{
		{"AddFriend", api.AddFriend.Route(), func(r *Relation, ctx context.Context) error {
			return r.AddFriend(ctx, &relation.ApplyToAddFriendReq{FromUserID: "forged", ToUserID: "bob", ReqMsg: "hi", Ex: "ex"})
		}, ""},
		{"AcceptFriendApplication", api.AddFriendResponse.Route(), func(r *Relation, ctx context.Context) error {
			return r.AcceptFriendApplication(ctx, &sdk.ProcessFriendApplicationParams{ToUserID: "bob", HandleMsg: "ok"})
		}, friends},
		{"RefuseFriendApplication", api.AddFriendResponse.Route(), func(r *Relation, ctx context.Context) error {
			return r.RefuseFriendApplication(ctx, &sdk.ProcessFriendApplicationParams{ToUserID: "bob", HandleMsg: "no"})
		}, ""},
		{"DeleteFriend", api.DeleteFriend.Route(), func(r *Relation, ctx context.Context) error { return r.DeleteFriend(ctx, "bob") }, friends},
		{"UpdateFriends", api.UpdateFriends.Route(), func(r *Relation, ctx context.Context) error {
			return r.UpdateFriends(ctx, &relation.UpdateFriendsReq{OwnerUserID: "forged", FriendUserIDs: []string{"bob"}, Remark: wrapperspb.String("bro")})
		}, friends},
		{"AddBlack", api.AddBlack.Route(), func(r *Relation, ctx context.Context) error { return r.AddBlack(ctx, "bob", "ex") }, blacks},
		{"RemoveBlack", api.RemoveBlack.Route(), func(r *Relation, ctx context.Context) error { return r.RemoveBlack(ctx, "bob") }, blacks},
	}
}

func (a *relAPI) accept() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, action := range relActions() {
		a.handlers[action.route] = func([]byte) (any, int) { return struct{}{}, 0 }
	}
}

func TestActions_SendOneRequestAndThenSync(t *testing.T) {
	for _, action := range relActions() {
		t.Run(action.name, func(t *testing.T) {
			f := newRelFixture(t)
			f.api.accept()
			f.must(action.run(f.r, f.ctx))
			want := []string{action.route}
			if action.sync != "" {
				want = append(want, action.sync)
			}
			f.equal("requests", f.api.routes(), want)
		})
	}
}

func TestActions_RefusedByTheServerChangeNothing(t *testing.T) {
	for _, action := range relActions() {
		t.Run(action.name, func(t *testing.T) {
			f := newRelFixture(t)
			f.seedFriends(relFriend("bob"))
			f.seedBlacks("bob")
			f.api.fail(action.route)
			f.wantCode(action.run(f.r, f.ctx), relErrCode)
			f.equal("requests", f.api.routes(), []string{action.route})
			f.equal("callbacks", f.events(), []string(nil))
			f.equal("friends", f.storedFriends(), []string{"bob"})
			f.equal("blacks", f.storedBlacks(), []string{"bob"})
		})
	}
}

func TestActions_SyncError(t *testing.T) {
	for _, action := range relActions() {
		if action.sync == "" {
			continue
		}
		t.Run(action.name, func(t *testing.T) {
			f := newRelFixture(t)
			f.api.accept()
			f.api.fail(action.sync)
			err := action.run(f.r, f.ctx)
			if action.name == "AcceptFriendApplication" {
				f.must(err) // the friend arrives with the notification
			} else {
				f.wantCode(err, relErrCode)
			}
			if !f.r.relationSyncMutex.TryLock() {
				t.Fatal("the lock was not released")
			}
		})
	}
}

func TestActions_RequestContent(t *testing.T) {
	f := newRelFixture(t)
	f.api.accept()
	for _, action := range relActions() {
		f.must(action.run(f.r, f.ctx))
		if action.route == api.AddFriendResponse.Route() {
			sent, msg, result := relSent(f.api, api.AddFriendResponse), "ok", int32(constant.FriendResponseAgree)
			if action.name == "RefuseFriendApplication" {
				msg, result = "no", constant.FriendResponseRefuse
			}
			f.equal(action.name, []any{sent.FromUserID, sent.ToUserID, sent.HandleMsg, sent.HandleResult}, []any{"bob", relMe, msg, result})
		}
	}
	add := relSent(f.api, api.AddFriend)
	f.equal("AddFriend, always from me", []any{add.FromUserID, add.ToUserID, add.ReqMsg, add.Ex}, []any{relMe, "bob", "hi", "ex"})
	del := relSent(f.api, api.DeleteFriend)
	f.equal("DeleteFriend", []any{del.OwnerUserID, del.FriendUserID}, []any{relMe, "bob"})
	update := relSent(f.api, api.UpdateFriends)
	f.equal("UpdateFriends, always mine", []any{update.OwnerUserID, update.FriendUserIDs, update.Remark.GetValue(), update.IsPinned == nil},
		[]any{relMe, []string{"bob"}, "bro", true})
	black := relSent(f.api, api.AddBlack)
	f.equal("AddBlack", []any{black.OwnerUserID, black.BlackUserID, black.Ex}, []any{relMe, "bob", "ex"})
	unblack := relSent(f.api, api.RemoveBlack)
	f.equal("RemoveBlack", []any{unblack.OwnerUserID, unblack.BlackUserID}, []any{relMe, "bob"})
}

func TestActions_LocalResult(t *testing.T) {
	f := newRelFixture(t)
	f.api.accept()
	f.seedFriends(relFriend("alice"), relFriend("bob"))
	f.friendsResp(&relation.GetIncrementalFriendsResp{VersionID: "f1", Version: 2, Delete: []string{"bob"}})
	f.must(f.r.DeleteFriend(f.ctx, "bob"))
	f.equal("friends", f.storedFriends(), []string{"alice"})
	f.serverBlacks(relBlack("bob"))
	f.must(f.r.AddBlack(f.ctx, "bob", ""))
	f.equal("blacks", f.storedBlacks(), []string{"bob"})
	f.serverBlacks()
	f.must(f.r.RemoveBlack(f.ctx, "bob"))
	f.equal("blacks", f.storedBlacks(), []string{})
	f.equal("callbacks", f.events(), []string{"BlackAdded bob", "BlackDeleted bob", "FriendDeleted bob"})
}

func TestFriendApplications_PagesAndFilters(t *testing.T) {
	list := []*sdkws.FriendRequest{{FromUserID: "bob", ToUserID: relMe, ReqMsg: "hi", HandleResult: -1}}
	f := newRelFixture(t)
	relReply(f.api, api.GetRecvFriendApplicationList, &relation.GetPaginationFriendsApplyToResp{FriendRequests: list})
	relReply(f.api, api.GetSelfFriendApplicationList, &relation.GetPaginationFriendsApplyFromResp{FriendRequests: list})
	tests := []struct {
		name                  string
		offset, count         int32
		pageNumber, showCount int32
	}{
		{"first page", 0, 10, 1, 10},
		{"third page", 20, 10, 3, 10},
		{"negative offset is the first page", -5, 10, 1, 10},
		{"no count reads everything", 0, 0, 1, 200},
		{"negative count reads everything", 0, -1, 1, 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.r.GetFriendApplicationListAsRecipient(f.ctx, &sdk.GetFriendApplicationListAsRecipientReq{HandleResults: []int32{0, 1}, Offset: tt.offset, Count: tt.count})
			f.must(err)
			f.equal("received", []any{len(got), got[0].FromUserID, got[0].ReqMsg, got[0].HandleResult}, []any{1, "bob", "hi", int32(-1)})
			recv := relSent(f.api, api.GetRecvFriendApplicationList)
			f.equal("request", []any{recv.UserID, recv.HandleResults, recv.Pagination.PageNumber, recv.Pagination.ShowNumber}, []any{relMe, []int32{0, 1}, tt.pageNumber, tt.showCount})
			got, err = f.r.GetFriendApplicationListAsApplicant(f.ctx, &sdk.GetFriendApplicationListAsApplicantReq{Offset: tt.offset, Count: tt.count})
			f.must(err)
			f.equal("sent", len(got), 1)
			self := relSent(f.api, api.GetSelfFriendApplicationList)
			f.equal("request", []any{self.UserID, self.Pagination.PageNumber, self.Pagination.ShowNumber}, []any{relMe, tt.pageNumber, tt.showCount})
		})
	}
	f.api.fail(api.GetRecvFriendApplicationList.Route())
	f.api.fail(api.GetSelfFriendApplicationList.Route())
	for _, count := range []int32{0, 10} {
		_, err := f.r.GetFriendApplicationListAsRecipient(f.ctx, &sdk.GetFriendApplicationListAsRecipientReq{Count: count})
		f.wantCode(err, relErrCode)
		_, err = f.r.GetFriendApplicationListAsApplicant(f.ctx, &sdk.GetFriendApplicationListAsApplicantReq{Count: count})
		f.wantCode(err, relErrCode)
	}
}

func TestFriendApplications_UnalignedOffsetStartsAtTheOffset(t *testing.T) {
	f := newRelFixture(t)
	var all []*sdkws.FriendRequest
	for i := 0; i < 23; i++ {
		all = append(all, &sdkws.FriendRequest{ReqMsg: fmt.Sprint(i)})
	}
	relHandle(f.api, api.GetRecvFriendApplicationList, func(req *relation.GetPaginationFriendsApplyToReq) *relation.GetPaginationFriendsApplyToResp {
		return &relation.GetPaginationFriendsApplyToResp{FriendRequests: relPage(all, req.Pagination)}
	})
	relHandle(f.api, api.GetSelfFriendApplicationList, func(req *relation.GetPaginationFriendsApplyFromReq) *relation.GetPaginationFriendsApplyFromResp {
		return &relation.GetPaginationFriendsApplyFromResp{FriendRequests: relPage(all, req.Pagination)}
	})
	for _, tt := range []struct {
		offset, first int32
		rows          int
	}{{5, 5, 10}, {15, 15, 8}, {20, 20, 3}, {22, 22, 1}} {
		recv, err := f.r.GetFriendApplicationListAsRecipient(f.ctx, &sdk.GetFriendApplicationListAsRecipientReq{Offset: tt.offset, Count: 10})
		f.must(err)
		self, err := f.r.GetFriendApplicationListAsApplicant(f.ctx, &sdk.GetFriendApplicationListAsApplicantReq{Offset: tt.offset, Count: 10})
		f.must(err)
		want := []any{tt.rows, fmt.Sprint(tt.first)}
		f.equal("received", []any{len(recv), recv[0].ReqMsg}, want)
		f.equal("sent", []any{len(self), self[0].ReqMsg}, want)
	}
	got, err := f.r.GetFriendApplicationListAsRecipient(f.ctx, &sdk.GetFriendApplicationListAsRecipientReq{Offset: 25, Count: 10})
	f.must(err)
	f.equal("beyond the end", len(got), 0)
}

func TestFriendApplicationUnhandledCount(t *testing.T) {
	f := newRelFixture(t)
	relReply(f.api, api.GetSelfUnhandledApplyCount, &relation.GetSelfUnhandledApplyCountResp{Count: 4})
	n, err := f.r.GetFriendApplicationUnhandledCount(f.ctx, &sdk.GetSelfUnhandledApplyCountReq{Time: 123})
	f.must(err)
	f.equal("count", n, int32(4))
	sent := relSent(f.api, api.GetSelfUnhandledApplyCount)
	f.equal("request", []any{sent.UserID, sent.Time}, []any{relMe, int64(123)})
	f.api.fail(api.GetSelfUnhandledApplyCount.Route())
	_, err = f.r.GetFriendApplicationUnhandledCount(f.ctx, &sdk.GetSelfUnhandledApplyCountReq{})
	f.wantCode(err, relErrCode)
}

func TestSpecifiedFriends_LocalFirstThenServer(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("alice"), relFriend("bob"))
	f.must(f.db.DeleteFriendDB(f.ctx, "bob")) // listed, but the row is missing
	f.allFriends(relFriend("alice"), relFriend("bob"))
	got, err := f.r.GetSpecifiedFriendsInfo(f.ctx, []string{"bob", "alice", "stranger"}, false)
	f.must(err)
	f.equal("friends", relFriendIDs(got), []string{"bob", "alice"})
	sent := relSent(f.api, api.GetDesignatedFriends)
	f.equal("request", []any{sent.OwnerUserID, sent.FriendUserIDs}, []any{relMe, []string{"bob", "stranger"}})
	f.equal("stored", f.storedFriends(), []string{"alice", "bob"})

	got, err = f.r.GetSpecifiedFriendsInfo(f.ctx, nil, true)
	f.must(err)
	f.equal("no IDs", len(got), 0)
	f.api.fail(api.GetDesignatedFriends.Route())
	_, err = f.r.GetSpecifiedFriendsInfo(f.ctx, []string{"stranger"}, false)
	f.wantCode(err, relErrCode)
}

func TestFriendLists_BlackFilter(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("alice"), relFriend("bob"), relFriend("carol"))
	reads := map[string]func(filter bool) []string{
		"GetSpecifiedFriendsInfo": func(filter bool) []string {
			got, err := f.r.GetSpecifiedFriendsInfo(f.ctx, []string{"alice", "bob", "carol"}, filter)
			f.must(err)
			return relFriendIDs(got)
		},
		"GetFriendList": func(filter bool) []string {
			got, err := f.r.GetFriendList(f.ctx, filter)
			f.must(err)
			return relFriendIDs(got)
		},
		"GetFriendListPage": func(filter bool) []string {
			got, err := f.r.GetFriendListPage(f.ctx, 0, 10, filter)
			f.must(err)
			return relFriendIDs(got)
		},
	}
	all := []string{"alice", "bob", "carol"}
	for name, read := range reads {
		f.equal(name+" with an empty black list", read(true), all)
	}
	f.seedBlacks("bob", "stranger")
	for name, read := range reads {
		f.equal(name+" filtered", read(true), []string{"alice", "carol"})
		f.equal(name+" not filtered", read(false), all)
	}
	f.equal("requests", f.api.routes(), []string(nil))
	f.must(f.db.Close(f.ctx))
	_, listErr := f.r.GetFriendList(f.ctx, true)
	_, pageErr := f.r.GetFriendListPage(f.ctx, 0, 1, true)
	_, someErr := f.r.GetSpecifiedFriendsInfo(f.ctx, all, true)
	_, checkErr := f.r.CheckFriend(f.ctx, all)
	_, searchErr := f.r.SearchFriends(f.ctx, &sdk.SearchFriendsParam{KeywordList: []string{"a"}, IsSearchUserID: true})
	for _, err := range []error{listErr, pageErr, someErr, checkErr, searchErr} {
		if err == nil {
			t.Fatal("a database error was lost")
		}
	}
}

func TestFriendListPage_Pages(t *testing.T) {
	f := newRelFixture(t)
	empty, err := f.r.GetFriendListPage(f.ctx, 0, 10, false) // before the first sync
	f.must(err)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("got %v, want an empty list", empty)
	}
	f.seedFriends(relFriend("c"), relFriend("a"), relFriend("b"))
	for _, tt := range []struct {
		offset, count int32
		want          []string
	}{{0, 2, []string{"c", "a"}}, {2, 2, []string{"b"}}, {3, 2, []string{}}, {0, 0, []string{}}} {
		got, err := f.r.GetFriendListPage(f.ctx, tt.offset, tt.count, false)
		f.must(err)
		f.equal("page", relFriendIDs(got), tt.want)
	}
	if _, err := f.r.GetFriendListPage(f.ctx, 4, 1, false); err == nil {
		t.Fatal("an offset beyond the list must be an error")
	}
	// Friends beyond the full sync limit are loaded when their page is read.
	f.must(f.db.DeleteFriendDB(f.ctx, "b"))
	f.allFriends(relFriend("b"))
	got, err := f.r.GetFriendListPage(f.ctx, 0, 10, false)
	f.must(err)
	f.equal("page", relFriendIDs(got), []string{"c", "a", "b"})
	f.equal("stored", f.storedFriends(), []string{"a", "b", "c"})
}

func TestFriendListPage_FilteredPagesNeitherOverlapNorEndEarly(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("x"), relFriend("a"), relFriend("b"), relFriend("c"))
	f.seedBlacks("x")
	var pages [][]string
	for offset := int32(0); offset < 4; offset += 2 {
		got, err := f.r.GetFriendListPage(f.ctx, offset, 2, true)
		f.must(err)
		pages = append(pages, relFriendIDs(got))
	}
	f.equal("pages", pages, [][]string{{"a", "b"}, {"c"}})

	f.seedBlacks("a")
	got, err := f.r.GetFriendListPage(f.ctx, 0, 1, true)
	f.must(err)
	f.equal("first page", relFriendIDs(got), []string{"b"})
	got, err = f.r.GetFriendListPage(f.ctx, 4, 2, true)
	f.must(err)
	f.equal("beyond the end", len(got), 0)
}

func TestFriendListPage_FilteredArguments(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("a"), relFriend("x"), relFriend("b"))
	f.seedBlacks("x")
	got, err := f.r.GetFriendListPage(f.ctx, 1, math.MaxInt32, true)
	f.must(err)
	f.equal("a huge count means the rest", relFriendIDs(got), []string{"b"})
	for _, args := range [][2]int32{{-1, 1}, {0, -1}} {
		if _, err := f.r.GetFriendListPage(f.ctx, args[0], args[1], true); !sdkerrs.ErrArgs.Is(err) {
			t.Fatalf("%v: err = %v, want ErrArgs", args, err)
		}
	}
}

func TestCheckFriend(t *testing.T) {
	f := newRelFixture(t)
	f.seedFriends(relFriend("friend"), relFriend("blocked friend"))
	f.seedBlacks("blocked friend", "blocked stranger")
	got, err := f.r.CheckFriend(f.ctx, []string{"friend", "blocked friend", "stranger", "blocked stranger", "", "friend"})
	f.must(err)
	var results []any
	for _, r := range got {
		results = append(results, r.UserID, r.Result)
	}
	f.equal("results", results, []any{"friend", int32(1), "blocked friend", int32(0), "stranger", int32(0), "blocked stranger", int32(0), "", int32(0), "friend", int32(1)})
	got, err = f.r.CheckFriend(f.ctx, nil)
	f.must(err)
	if got == nil || len(got) != 0 {
		t.Fatalf("got %v, want an empty list", got)
	}
}

func TestSearchFriends(t *testing.T) {
	f := newRelFixture(t)
	person := func(id, nick, remark string, created int64) *sdkws.FriendInfo {
		return relFriend(id, func(i *sdkws.FriendInfo) { i.FriendUser.Nickname, i.Remark, i.CreateTime = nick, remark, created })
	}
	f.seedFriends(person("100", "ann", "boss", 1), person("200", "ben 100", "", 2), person("300", "boss", "x100", 3))
	f.seedBlacks("200")
	tests := []struct {
		name                 string
		keyword              string
		id, nickname, remark bool
		want                 []string
	}{
		{"by ID", "100", true, false, false, []string{"100"}},
		{"by nickname", "100", false, true, false, []string{"200"}},
		{"by remark", "100", false, false, true, []string{"300"}},
		{"by everything, newest first", "100", true, true, true, []string{"300", "200", "100"}},
		{"nickname or remark", "boss", false, true, true, []string{"300", "100"}},
		{"no match", "zzz", true, true, true, []string{}},
		{"quote is data", "' OR 1=1 --", true, true, true, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.r.SearchFriends(f.ctx, &sdk.SearchFriendsParam{KeywordList: []string{tt.keyword}, IsSearchUserID: tt.id, IsSearchNickname: tt.nickname, IsSearchRemark: tt.remark})
			f.must(err)
			ids := []string{}
			for _, item := range got {
				ids = append(ids, item.FriendUserID)
				want := constant.FriendRelationship
				if item.FriendUserID == "200" {
					want = constant.BlackRelationship
				}
				f.equal("relationship of "+item.FriendUserID, item.Relationship, want)
			}
			f.equal("friends", ids, tt.want)
		})
	}
	for _, param := range []sdk.SearchFriendsParam{{IsSearchUserID: true}, {KeywordList: []string{"a"}}} {
		_, err := f.r.SearchFriends(f.ctx, &param)
		f.wantCode(err, sdkerrs.ArgsError)
	}
}
