package db

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/tools/errs"
)

func TestLocalDBUser(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	_, err := d.GetLoginUser(ctx, ldbUser)
	if !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("missing user: %v", err)
	}
	full := model_struct.LocalUser{UserID: ldbUser, Nickname: "n", FaceURL: "f", CreateTime: 1, AppMangerLevel: 2, Ex: "ex", AttachedInfo: "a", GlobalRecvMsgOpt: 2}
	row := full
	ldbNoErr(t, d.InsertLoginUser(ctx, &row))
	if err := d.InsertLoginUser(ctx, &row); err == nil {
		t.Error("duplicate accepted")
	}
	get := func(want model_struct.LocalUser) {
		t.Helper()
		u, err := d.GetLoginUser(ctx, ldbUser)
		ldbNoErr(t, err)
		ldbEqual(t, "user", *u, want)
	}
	get(full)
	ldbNoErr(t, d.UpdateLoginUserByMap(ctx, &model_struct.LocalUser{UserID: ldbUser}, map[string]any{"global_recv_msg_opt": 0, "name": "n2"}))
	full.GlobalRecvMsgOpt, full.Nickname = 0, "n2"
	get(full)
	ldbNoErr(t, d.UpdateLoginUser(ctx, &model_struct.LocalUser{UserID: ldbUser, Nickname: "n3"}))
	get(model_struct.LocalUser{UserID: ldbUser, Nickname: "n3"})
	ldbWantErr(t, d.UpdateLoginUser(ctx, &model_struct.LocalUser{UserID: "none"}), "no update")
	ldbWantErr(t, d.UpdateLoginUserByMap(ctx, &model_struct.LocalUser{UserID: "none"}, map[string]any{"name": "x"}), "no update")
}

func TestLocalDBNotificationSeq(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	all := func(want string) {
		t.Helper()
		seqs, err := d.GetNotificationAllSeqs(ctx)
		ldbNoErr(t, err)
		got := []string{}
		for _, s := range seqs {
			got = append(got, fmt.Sprintf("%s=%d", s.ConversationID, s.Seq))
		}
		ldbEqual(t, "seqs", fmt.Sprint(ldbSorted(got)), want)
	}
	all("[]")
	ldbNoErr(t, d.SetNotificationSeq(ctx, "n_1", 5))
	ldbNoErr(t, d.SetNotificationSeq(ctx, "n_1", 6))
	ldbNoErr(t, d.SetNotificationSeq(ctx, "n_1", 6))
	ldbNoErr(t, d.BatchInsertNotificationSeq(ctx, []*model_struct.NotificationSeqs{{ConversationID: "n_2", Seq: 1}, {ConversationID: "n_3", Seq: 1 << 40}}))
	all("[n_1=6 n_2=1 n_3=1099511627776]")
	ldbNoErr(t, d.SetNotificationSeq(ctx, "n_2", 0))
	if err := d.BatchInsertNotificationSeq(ctx, []*model_struct.NotificationSeqs{{ConversationID: "n_4"}, {ConversationID: "n_1", Seq: 1}}); err == nil {
		t.Error("duplicate accepted")
	}
	all("[n_1=6 n_2=0 n_3=1099511627776]")
}

func TestLocalDBSendingMessages(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	for _, m := range []model_struct.LocalSendingMessages{{ConversationID: "c1", ClientMsgID: "m1", Ex: "e"}, {ConversationID: "c1", ClientMsgID: "m2"}, {ConversationID: "c2", ClientMsgID: "m1"}} {
		ldbNoErr(t, d.InsertSendingMessage(ctx, &m))
	}
	if err := d.InsertSendingMessage(ctx, &model_struct.LocalSendingMessages{ConversationID: "c1", ClientMsgID: "m1"}); err == nil {
		t.Error("duplicate accepted")
	}
	ldbNoErr(t, d.DeleteSendingMessage(ctx, "c1", "m1"))
	ldbNoErr(t, d.DeleteSendingMessage(ctx, "c1", "none"))
	left, err := d.GetAllSendingMessages(ctx)
	ldbNoErr(t, err)
	got := []string{}
	for _, m := range left {
		got = append(got, m.ConversationID+m.ClientMsgID)
	}
	ldbEqual(t, "left", fmt.Sprint(ldbSorted(got)), "[c1m2 c2m1]")
}

func TestLocalDBUpload(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	if u, err := d.GetUpload(ctx, "none"); err == nil || u != nil {
		t.Errorf("missing upload: %v %v", u, err)
	}
	now := time.Now().UnixMilli()
	for _, u := range []model_struct.LocalUpload{
		{PartHash: "old", UploadID: "1", ExpireTime: now - 1000}, {PartHash: "zero", UploadID: "2"},
		{PartHash: "live", UploadID: "3", UploadInfo: "AA", ExpireTime: now + 60_000, CreateTime: now}} {
		ldbNoErr(t, d.InsertUpload(ctx, &u))
	}
	if err := d.InsertUpload(ctx, &model_struct.LocalUpload{PartHash: "live"}); err == nil {
		t.Error("duplicate accepted")
	}
	ldbNoErr(t, d.DeleteExpireUpload(ctx))
	for hash, want := range map[string]bool{"old": false, "zero": false, "live": true} {
		_, err := d.GetUpload(ctx, hash)
		ldbEqual(t, "kept "+hash, err == nil, want)
	}
	ldbNoErr(t, d.UpdateUpload(ctx, &model_struct.LocalUpload{PartHash: "live", UploadInfo: "BB"}))
	u, err := d.GetUpload(ctx, "live")
	ldbNoErr(t, err)
	ldbEqual(t, "upload", *u, model_struct.LocalUpload{PartHash: "live", UploadID: "3", UploadInfo: "BB", ExpireTime: now + 60_000, CreateTime: now})
	ldbNoErr(t, d.DeleteUpload(ctx, "live"))
	ldbNoErr(t, d.DeleteUpload(ctx, "live"))
	if _, err := d.GetUpload(ctx, "live"); err == nil {
		t.Error("deleted upload still there")
	}
}

func TestLocalDBVersionSync(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	v, err := d.GetVersionSync(ctx, "friend", ldbUser)
	if !errors.Is(err, errs.ErrRecordNotFound) || v == nil || v.Version != 0 {
		t.Fatalf("missing row: %v %v", v, err)
	}
	set := func(lv model_struct.LocalVersionSync) {
		t.Helper()
		ldbNoErr(t, d.SetVersionSync(ctx, &lv))
	}
	check := func(table, entity, want string) {
		t.Helper()
		v, err := d.GetVersionSync(ctx, table, entity)
		ldbNoErr(t, err)
		ldbEqual(t, "row", fmt.Sprintf("%s %d %q", v.VersionID, v.Version, []string(v.UIDList)), want)
	}
	set(model_struct.LocalVersionSync{Table: "friend", EntityID: ldbUser, VersionID: "a", Version: 1, UIDList: []string{"u1", "用户,\"2\""}})
	set(model_struct.LocalVersionSync{Table: "group", EntityID: ldbUser, VersionID: "g", Version: 9})
	check("friend", ldbUser, `a 1 ["u1" "用户,\"2\""]`)
	set(model_struct.LocalVersionSync{Table: "friend", EntityID: ldbUser, VersionID: "b", Version: 2, UIDList: []string{}})
	check("friend", ldbUser, `b 2 []`)
	check("group", ldbUser, `g 9 []`)
	ldbNoErr(t, d.DeleteVersionSync(ctx, "friend", ldbUser))
	ldbNoErr(t, d.DeleteVersionSync(ctx, "friend", ldbUser))
	if _, err := d.GetVersionSync(ctx, "friend", ldbUser); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("deleted row: %v", err)
	}
	check("group", ldbUser, `g 9 []`)
}

// KNOWN ISSUE, current behavior. SetVersionSync skips nil lists and zero versions when the row exists. The full ID
// list from the server can be nil once the last friend or group is gone; the removed IDs then stay in the local record.
// Right behavior: the row is replaced by what the caller passes.
func TestKnownIssue_LocalDBVersionSyncCannotBeResetToEmpty(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.SetVersionSync(ctx, &model_struct.LocalVersionSync{Table: "friend", EntityID: "e", VersionID: "a", Version: 5, UIDList: []string{"gone"}}))
	ldbNoErr(t, d.SetVersionSync(ctx, &model_struct.LocalVersionSync{Table: "friend", EntityID: "e", VersionID: "b", Version: 0, UIDList: nil}))
	v, err := d.GetVersionSync(ctx, "friend", "e")
	ldbNoErr(t, err)
	ldbEqual(t, "row", fmt.Sprint(v.VersionID, v.Version, v.UIDList), "b5 [gone]")
}

// KNOWN ISSUE, current behavior. These methods exist, two of them in db_interface, but their tables are never created.
// Nothing calls them today. Right behavior: create the tables or remove the methods.
func TestKnownIssue_LocalDBMethodsWithoutTable(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	row := &model_struct.LocalConversationUnreadMessage{ConversationID: "c", ClientMsgID: "m", SendTime: 1}
	ldbWantErr(t, d.BatchInsertConversationUnreadMessageList(ctx, []*model_struct.LocalConversationUnreadMessage{row}), "no such table")
	ldbEqual(t, "deleted", d.DeleteConversationUnreadMessageList(ctx, "c", 9), int64(0))
	ldbWantErr(t, d.SetMinSeq(ctx, "c", 1), "no such table")
	_, err := d.GetMinSeq(ctx, "c")
	ldbWantErr(t, err, "no such table")
	ldbWantErr(t, d.InsertAdminGroupRequest(ctx, &model_struct.LocalAdminGroupRequest{}), "no such table")
	_, err = d.GetAdminGroupApplication(ctx)
	ldbWantErr(t, err, "no such table")
}

// The tables below are created by the test, see TestKnownIssue_LocalDBMethodsWithoutTable.
func TestLocalDBUnreadMessageList(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.conn.AutoMigrate(&model_struct.LocalConversationUnreadMessage{}))
	ldbNoErr(t, d.BatchInsertConversationUnreadMessageList(ctx, nil))
	ldbNoErr(t, d.BatchInsertConversationUnreadMessageList(ctx, []*model_struct.LocalConversationUnreadMessage{
		{ConversationID: "c", ClientMsgID: "1", SendTime: 1}, {ConversationID: "c", ClientMsgID: "2", SendTime: 2},
		{ConversationID: "c", ClientMsgID: "3", SendTime: 3}, {ConversationID: "other", ClientMsgID: "1", SendTime: 1}}))
	ldbEqual(t, "deleted up to and including the time", d.DeleteConversationUnreadMessageList(ctx, "c", 2), int64(2))
	ldbEqual(t, "deleted again", d.DeleteConversationUnreadMessageList(ctx, "c", 2), int64(0))
}

func TestLocalDBAdminGroupRequest(t *testing.T) {
	ctx := context.Background()
	d := ldbNew(t)
	ldbNoErr(t, d.conn.AutoMigrate(&model_struct.LocalAdminGroupRequest{}))
	req := func(user string, created int64, result int32) *model_struct.LocalAdminGroupRequest {
		return &model_struct.LocalAdminGroupRequest{LocalGroupRequest: model_struct.LocalGroupRequest{GroupID: "g", UserID: user, CreateTime: created, HandleResult: result}}
	}
	ldbNoErr(t, d.InsertAdminGroupRequest(ctx, req("a", 1, 1)))
	ldbNoErr(t, d.InsertAdminGroupRequest(ctx, req("b", 2, 0)))
	ldbNoErr(t, d.UpdateAdminGroupRequest(ctx, req("a", 3, 0)))
	ldbWantErr(t, d.UpdateAdminGroupRequest(ctx, req("none", 3, 0)), "no update")
	list, err := d.GetAdminGroupApplication(ctx)
	ldbNoErr(t, err)
	ldbIDs(t, "newest first", list, func(r *model_struct.LocalAdminGroupRequest) string { return r.UserID }, "a", "b")
	ldbEqual(t, "handle result can become 0", list[0].HandleResult, int32(0))
	ldbNoErr(t, d.DeleteAdminGroupRequest(ctx, "g", "a"))
	list, err = d.GetAdminGroupApplication(ctx)
	ldbNoErr(t, err)
	ldbEqual(t, "left", len(list), 1)
}

func TestLocalDBStringArray(t *testing.T) {
	v, err := model_struct.StringArray{"a", "b"}.Value()
	ldbNoErr(t, err)
	ldbEqual(t, "value", string(v.([]byte)), `["a","b"]`)
	var a model_struct.StringArray
	ldbNoErr(t, a.Scan([]byte(`["x"]`)))
	ldbEqual(t, "scanned", fmt.Sprint(a), "[x]")
	for _, bad := range []any{nil, "text", 5, []byte("{")} {
		if err := a.Scan(bad); err == nil {
			t.Errorf("Scan(%v) succeeded", bad)
		}
	}
}
