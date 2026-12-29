package conversation_msg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	pbConversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
)

const cmsgIncrRoute = "/conversation/get_incremental_conversations"

func cmsgServerConv(id string, pinned bool) *pbConversation.Conversation {
	c := &pbConversation.Conversation{ConversationID: id, IsPinned: pinned, ConversationType: constant.SingleChatType, UserID: cmsgPeer}
	if strings.HasPrefix(id, "sg_") {
		c.ConversationType, c.UserID, c.GroupID = constant.ReadGroupChatType, "", strings.TrimPrefix(id, "sg_")
	}
	return c
}

func (e *cmsgEnv) serveIncr(resp *pbConversation.GetIncrementalConversationResp) {
	e.api.on(cmsgIncrRoute, func([]byte) (any, error) { return resp, nil })
}

func TestIncrementalSync(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.UnreadCount, lc.DraftText = 3, "draft" })
	e.seedConv("gone", nil)
	e.must(e.db.SetVersionSync(e.ctx, &model_struct.LocalVersionSync{Table: "local_conversations", EntityID: cmsgSelf, VersionID: "v1", Version: 4,
		UIDList: []string{cmsgSingle, "gone"}}))
	update := cmsgServerConv(cmsgSingle, true)
	update.RecvMsgOpt, update.Ex, update.IsPrivateChat, update.BurnDuration, update.MsgDestructTime, update.IsMsgDestruct = 2, "ex", true, 9, 8, true
	e.serveIncr(&pbConversation.GetIncrementalConversationResp{VersionID: "v1", Version: 5, Delete: []string{"gone"},
		Update: []*pbConversation.Conversation{update}, Insert: []*pbConversation.Conversation{cmsgServerConv(cmsgGroup, false)}})
	e.must(e.c.IncrSyncConversationsWithLock(e.ctx))

	req := cmsgDecode[pbConversation.GetIncrementalConversationReq](t, e.api.bodies(cmsgIncrRoute)[0])
	if req.UserID != cmsgSelf || req.Version != 4 || req.VersionID != "v1" {
		t.Errorf("request = %+v", &req)
	}
	lc := e.conv(cmsgSingle)
	if !lc.IsPinned || lc.RecvMsgOpt != 2 || lc.Ex != "ex" || !lc.IsPrivateChat || lc.BurnDuration != 9 || lc.MsgDestructTime != 8 || !lc.IsMsgDestruct {
		t.Errorf("updated = %+v", lc)
	}
	// Local values are kept.
	if lc.UnreadCount != 3 || lc.DraftText != "draft" || lc.ShowName != "Peer" {
		t.Errorf("local values = %+v", lc)
	}
	// The sync is asked to skip deletions, the local conversation and its messages stay.
	cmsgEq(t, "deleted on the server", e.hasConv("gone"), true)
	if g := e.conv(cmsgGroup); g.ShowName != "Group" || g.FaceURL != "group.png" || g.GroupID != cmsgGroupID {
		t.Errorf("inserted = %+v", g)
	}
	version, err := e.db.GetVersionSync(e.ctx, "local_conversations", cmsgSelf)
	e.must(err)
	cmsgEq(t, "version", version.Version, uint64(5))
	cmsgEq(t, "IDs", strings.Join(version.UIDList, ","), cmsgSingle+","+cmsgGroup)
}

func TestIncrementalSync_NothingNew(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	before := *e.conv(cmsgSingle)
	e.must(e.db.SetVersionSync(e.ctx, &model_struct.LocalVersionSync{Table: "local_conversations", EntityID: cmsgSelf, VersionID: "v1", Version: 4, UIDList: []string{cmsgSingle}}))
	e.serveIncr(&pbConversation.GetIncrementalConversationResp{VersionID: "v1", Version: 4})
	e.must(e.c.IncrSyncConversations(e.ctx))
	cmsgEq(t, "conversation", *e.conv(cmsgSingle), before)
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestFullSync(t *testing.T) {
	t.Parallel()
	t.Run("empty database", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t)
		e.serveIncr(&pbConversation.GetIncrementalConversationResp{Full: true, VersionID: "v2", Version: 9})
		e.api.on("/conversation/get_owner_conversation", func([]byte) (any, error) {
			return &pbConversation.GetOwnerConversationResp{Total: 1, Conversations: []*pbConversation.Conversation{cmsgServerConv(cmsgSingle, true)}}, nil
		})
		e.api.on("/conversation/get_full_conversation_ids", func([]byte) (any, error) {
			return &pbConversation.GetFullOwnerConversationIDsResp{ConversationIDs: []string{cmsgSingle}}, nil
		})
		e.must(e.c.IncrSyncConversations(e.ctx))
		if lc := e.conv(cmsgSingle); !lc.IsPinned || lc.ShowName != "Peer" {
			t.Errorf("conversation = %+v", lc)
		}
	})
	t.Run("existing conversations", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t)
		e.seedStdGroup()
		e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 3 })
		e.seedConv("gone", nil)
		e.serveIncr(&pbConversation.GetIncrementalConversationResp{Full: true, VersionID: "v2", Version: 9})
		e.api.on("/conversation/get_all_conversations", func([]byte) (any, error) {
			return &pbConversation.GetAllConversationsResp{Conversations: []*pbConversation.Conversation{cmsgServerConv(cmsgSingle, true), cmsgServerConv(cmsgGroup, false)}}, nil
		})
		e.must(e.c.IncrSyncConversations(e.ctx))
		lc := e.conv(cmsgSingle)
		if !lc.IsPinned || lc.UnreadCount != 3 {
			t.Errorf("conversation = %+v", lc)
		}
		cmsgEq(t, "inserted", e.hasConv(cmsgGroup), true)
		cmsgEq(t, "deleted on the server", e.hasConv("gone"), true)
	})
}

func TestIncrementalSync_ServerErrorChangesNothing(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	e.api.fail(cmsgIncrRoute, 500, "down")
	cmsgEq(t, "code", cmsgErrCode(e.c.IncrSyncConversationsWithLock(e.ctx)), 500)
	cmsgEq(t, "conversation", e.hasConv(cmsgSingle), true)
	// The all-conversations request of a full sync fails.
	e.serveIncr(&pbConversation.GetIncrementalConversationResp{Full: true, VersionID: "v2", Version: 9})
	e.api.fail("/conversation/get_all_conversations", 501, "down")
	cmsgEq(t, "code of the full sync", cmsgErrCode(e.c.IncrSyncConversations(e.ctx)), 501)
	cmsgEq(t, "conversation after the full sync", e.hasConv(cmsgSingle), true)
}

func TestSyncNotifications(t *testing.T) {
	t.Parallel()
	for name, m := range map[string]*sdkws.MsgData{
		"conversation changed": cmsgNotice(constant.ConversationChangeNotification, &sdkws.ConversationUpdateTips{UserID: cmsgSelf}),
		"private chat":         cmsgNotice(constant.ConversationPrivateChatNotification, &sdkws.ConversationSetPrivateTips{RecvID: cmsgSelf, SendID: cmsgPeer, IsPrivate: true}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.seedConv(cmsgSingle, nil)
			e.serveIncr(&pbConversation.GetIncrementalConversationResp{VersionID: "v", Version: 1, Update: []*pbConversation.Conversation{cmsgServerConv(cmsgSingle, true)}})
			bad := &sdkws.MsgData{ContentType: m.ContentType, Content: []byte("{")}
			e.notify(bad)
			cmsgEq(t, "requests for invalid content", len(e.api.bodies(cmsgIncrRoute)), 0)
			e.notify(m)
			cmsgEq(t, "pinned", e.conv(cmsgSingle).IsPinned, true)
			e.api.fail(cmsgIncrRoute, 500, "down")
			cmsgEq(t, "code", cmsgErrCode(e.c.doNotification(e.ctx, m)), 500)
		})
	}
}

func TestSyncReadPositions(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.seedStdGroup()
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 1 })
	e.seedConv("same", func(lc *model_struct.LocalConversation) { lc.UnreadCount = 2 })
	e.seedConv("ahead", func(lc *model_struct.LocalConversation) { lc.UnreadCount = 2 })
	e.ws.on(constant.GetConvMaxReadSeq, func([]byte) (proto.Message, error) {
		return &msg.GetConversationsHasReadAndMaxSeqResp{Seqs: map[string]*msg.Seqs{cmsgSingle: {MaxSeq: 10, HasReadSeq: 4}, "same": {MaxSeq: 2},
			"ahead": {MaxSeq: 2, HasReadSeq: 5}, cmsgGroup: {MaxSeq: 7, HasReadSeq: 0}, "unknown": {MaxSeq: 1}}}, nil
	})
	e.api.on("/conversation/get_conversations", func(body []byte) (any, error) {
		req := cmsgDecode[pbConversation.GetConversationsReq](t, string(body))
		cmsgEq(t, "requested conversations", len(req.ConversationIDs), 2)
		return &pbConversation.GetConversationsResp{Conversations: []*pbConversation.Conversation{cmsgServerConv(cmsgGroup, true)}}, nil
	})
	e.must(e.c.SyncAllConversationHashReadSeqs(e.ctx))
	e.pump()
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(6))
	cmsgEq(t, "read further than the maximum", e.conv("ahead").UnreadCount, int32(0))
	cmsgEq(t, "recorded maximum", e.c.maxSeqRecorder.Get(cmsgSingle), int64(10))
	if g := e.conv(cmsgGroup); g.UnreadCount != 7 || g.ShowName != "Group" || !g.IsPinned {
		t.Errorf("new conversation = %+v", g)
	}
	cmsgEq(t, "changed", len(e.lastConvs("ConversationChanged")), 2)
	cmsgEq(t, "total unread events", len(e.rec.of("TotalUnread")), 1)
}

func TestSyncReadPositions_Failures(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 1 })
	e.ws.fail(constant.GetConvMaxReadSeq, 500, "down")
	cmsgEq(t, "code", cmsgErrCode(e.c.SyncAllConversationHashReadSeqs(e.ctx)), 500)
	e.ws.on(constant.GetConvMaxReadSeq, func([]byte) (proto.Message, error) { return &msg.GetConversationsHasReadAndMaxSeqResp{}, nil })
	e.must(e.c.SyncAllConversationHashReadSeqs(e.ctx))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
	e.ws.on(constant.GetConvMaxReadSeq, func([]byte) (proto.Message, error) {
		return &msg.GetConversationsHasReadAndMaxSeqResp{Seqs: map[string]*msg.Seqs{cmsgGroup: {MaxSeq: 1}}}, nil
	})
	e.api.fail("/conversation/get_conversations", 501, "down")
	cmsgEq(t, "code of the conversations", cmsgErrCode(e.c.SyncAllConversationHashReadSeqs(e.ctx)), 501)
	cmsgEq(t, "stored", e.hasConv(cmsgGroup), false)
	cmsgEq(t, "queued events", len(e.queue), 0)
}

func (e *cmsgEnv) syncFlag(flag int) {
	e.c.Work(common.Cmd2Value{Cmd: constant.CmdSyncFlag, Ctx: e.ctx, Value: sdk_struct.CmdNewMsgComeToConversation{SyncFlag: flag}})
}

func (e *cmsgEnv) progress() string {
	var out []string
	for _, ev := range []string{"SyncStart", "SyncProgress", "SyncFinish", "SyncFailed"} {
		out = append(out, ev+fmt.Sprint(e.rec.of(ev)))
	}
	return strings.Join(out, " ")
}

func TestSyncFlags(t *testing.T) {
	t.Parallel()
	t.Run("first login", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t).connect()
		e.syncFlag(constant.AppDataSyncStart)
		cmsgEq(t, "events", e.progress(), "SyncStart[true] SyncProgress[1 4 10] SyncFinish[] SyncFailed[]")
		for _, route := range []string{"/group/get_incremental_join_groups", "/friend/get_incremental_friends", cmsgIncrRoute} {
			cmsgEq(t, "requests to "+route, len(e.api.bodies(route)), 1)
		}
		cmsgEq(t, "read position requests", len(e.ws.requests(constant.GetConvMaxReadSeq)), 1)
		cmsgEventually(t, "the user and the black list", func() bool {
			return len(e.api.bodies("/user/get_users_info")) == 1 && len(e.api.bodies("/friend/get_black_list")) == 1
		})
		e.rec.reset()
		e.syncFlag(constant.AppDataSyncFinish)
		cmsgEq(t, "events at the end", e.progress(), "SyncStart[] SyncProgress[100] SyncFinish[true] SyncFailed[]")
	})
	t.Run("first login repeated after a failure", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t).connect()
		e.syncFlag(constant.AppDataSyncStart)
		e.c.msgOffset = 5 // conversations delivered before the failure
		e.syncFlag(constant.MsgSyncFailed)
		e.rec.reset()
		e.syncFlag(constant.AppDataSyncStart)
		cmsgEq(t, "events", e.progress(), "SyncStart[true] SyncProgress[1 4 10] SyncFinish[] SyncFailed[]")
		cmsgEq(t, "delivered", e.c.msgOffset, 0)
	})
	t.Run("later logins", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t).connect()
		e.syncFlag(constant.MsgSyncBegin)
		e.syncFlag(constant.MsgSyncFailed)
		e.syncFlag(constant.MsgSyncEnd)
		e.syncFlag(constant.MsgSyncProcessing)
		cmsgEq(t, "events", e.progress(), "SyncStart[false] SyncProgress[] SyncFinish[false] SyncFailed[false]")
		cmsgEq(t, "read position requests", len(e.ws.requests(constant.GetConvMaxReadSeq)), 1)
		cmsgEventually(t, "all requests", func() bool {
			for _, route := range []string{"/group/get_incremental_join_groups", "/friend/get_incremental_friends", cmsgIncrRoute, "/user/get_users_info", "/friend/get_black_list"} {
				if len(e.api.bodies(route)) != 1 {
					return false
				}
			}
			return true
		})
	})
	t.Run("data only", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t).connect()
		e.c.Work(common.Cmd2Value{Cmd: constant.CmdSyncData, Ctx: e.ctx})
		cmsgEventually(t, "the conversations", func() bool { return len(e.api.bodies(cmsgIncrRoute)) == 1 })
		cmsgEq(t, "events", len(e.rec.names()), 0)
	})
}

func TestRunSyncFunctions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ran := make(chan string, 4)
	ok := func(context.Context) error { ran <- "ok"; return nil }
	bad := func(context.Context) error { ran <- "bad"; return errors.New("x") }
	// An error does not stop the functions after it.
	for _, mode := range []int{syncWait, asyncWait} {
		runSyncFunctions(ctx, []func(context.Context) error{bad, ok}, mode)
		cmsgEq(t, "functions that ran", len(ran), 2)
		<-ran
		<-ran
	}
	gate := make(chan struct{})
	runSyncFunctions(ctx, []func(context.Context) error{func(context.Context) error { <-gate; ran <- "late"; return nil }}, asyncNoWait)
	cmsgEq(t, "ran before the call returned", len(ran), 0)
	close(gate)
	cmsgEventually(t, "the function", func() bool { return len(ran) == 1 })
}

func TestAddInitProgress(t *testing.T) {
	t.Parallel()
	c := &Conversation{}
	c.addInitProgress(60)
	c.addInitProgress(30)
	cmsgEq(t, "sum", c.progress, 90)
	c.addInitProgress(30)
	cmsgEq(t, "limit", c.progress, 100)
}

func (e *cmsgEnv) reinstall(total int, msgs map[string]*sdkws.PullMsgs) {
	e.c.Work(common.Cmd2Value{Cmd: constant.CmdMsgSyncInReinstall, Ctx: e.ctx, Value: sdk_struct.CmdMsgSyncInReinstall{Msgs: msgs, Total: total}})
}

func TestReinstall(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) {
		lc.LatestMsg, lc.LatestMsgSendTime, lc.UnreadCount = "", 0, 4
	})
	e.seedConv(cmsgGroup, func(lc *model_struct.LocalConversation) { lc.LatestMsg, lc.LatestMsgSendTime = "", 0 })
	deleted, bad := cmsgData(cmsgSingle, cmsgPeer, 3), cmsgData(cmsgSingle, cmsgPeer, 4)
	deleted.Status, bad.Content = constant.MsgStatusHasDeleted, []byte("{")
	e.reinstall(4, map[string]*sdkws.PullMsgs{
		cmsgSingle: {Msgs: []*sdkws.MsgData{cmsgData(cmsgSingle, cmsgPeer, 1), cmsgData(cmsgSingle, cmsgSelf, 2), deleted, bad}},
		"empty":    {},
	})
	cmsgEq(t, "progress", fmt.Sprint(e.rec.of("SyncProgress")), "[55]")
	var rows []string
	for _, r := range e.messages(cmsgSingle) {
		rows = append(rows, fmt.Sprint(r.Seq, r.SenderNickname, r.Status))
	}
	cmsgEq(t, "rows", strings.Join(rows, " "), "1Peer2 2Self2 3N-u_peer4")
	lc := e.conv(cmsgSingle)
	if e.latest(cmsgSingle).ClientMsgID != "m2" || lc.LatestMsgSendTime != cmsgTime(2) || lc.UnreadCount != 4 || lc.ShowName != "Peer" {
		t.Errorf("conversation = %+v", lc)
	}
	cmsgEq(t, "message callbacks", len(e.rec.of("RecvNew")), 0)
	e.reinstall(4, map[string]*sdkws.PullMsgs{cmsgGroup: {Msgs: []*sdkws.MsgData{cmsgData(cmsgGroup, cmsgOther, 1)}}, "x": {}})
	cmsgEq(t, "progress at the end", fmt.Sprint(e.rec.of("SyncProgress")), "[55 100]")
	cmsgEq(t, "group nickname", e.message(cmsgGroup, "m1").SenderNickname, "OtherInGroup")
}

// KNOWN ISSUE, current behavior. The preview of a conversation must not depend on others. One
// conversation that is not stored stops the update, so the ones after it stay hidden.
func TestKnownIssue_ReinstallStopsAtAnUnknownConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.LatestMsg, lc.LatestMsgSendTime = "", 0 })
	err := e.db.BatchUpdateConversationList(e.ctx, []*model_struct.LocalConversation{{ConversationID: "unknown", LatestMsgSendTime: 5},
		{ConversationID: cmsgSingle, LatestMsgSendTime: 5}})
	if err == nil {
		t.Error("no error, the issue looks fixed")
	}
	cmsgEq(t, "time", e.conv(cmsgSingle).LatestMsgSendTime, int64(0))
}

// KNOWN ISSUE, current behavior. Attached info such as the private chat setting must survive a
// reinstallation. It is not read from the server message, so "null" is stored.
func TestKnownIssue_ReinstallDropsAttachedInfo(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	m := cmsgData(cmsgSingle, cmsgPeer, 1)
	m.AttachedInfo = `{"isPrivateChat":true,"burnDuration":30}`
	e.reinstall(1, map[string]*sdkws.PullMsgs{cmsgSingle: {Msgs: []*sdkws.MsgData{m}}})
	cmsgEq(t, "attached info", e.message(cmsgSingle, "m1").AttachedInfo, "null")
}

func TestNotifications_RoutingAndSeq(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	seq := func(id string) int64 {
		all, err := e.db.GetNotificationAllSeqs(e.ctx)
		e.must(err)
		for _, s := range all {
			if s.ConversationID == id {
				return s.Seq
			}
		}
		return 0
	}
	work := func(id string, list ...*sdkws.MsgData) {
		e.c.Work(common.Cmd2Value{Cmd: constant.CmdNotification, Ctx: e.ctx, Value: sdk_struct.CmdNewMsgComeToConversation{Msgs: map[string]*sdkws.PullMsgs{id: {Msgs: list}}}})
	}
	business := cmsgNotice(constant.BusinessNotification, nil)
	business.Content, business.Seq = []byte(`{"detail":"custom"}`), 3
	bad := cmsgNotice(constant.BusinessNotification, nil)
	bad.Content, bad.Seq = []byte("{"), 4
	unknown := cmsgNotice(9999, nil)
	unknown.Seq = 5
	work("n_a", business, bad, unknown)
	cmsgEq(t, "business", fmt.Sprint(e.rec.of("Business")), "[custom]")
	// A notification that fails does not block the ones after it.
	cmsgEq(t, "seq", seq("n_a"), int64(5))
	online := cmsgNotice(9999, nil)
	work("n_b", online)
	work("n_c")
	cmsgEq(t, "seq of an online notification", seq("n_b"), int64(0))
	if e.c.doNotification(e.ctx, unknown) == nil {
		t.Error("no error for an unknown type")
	}
	// Other modules get their notifications, the network shows it.
	e.must(e.db.SetVersionSync(e.ctx, &model_struct.LocalVersionSync{Table: "local_friends", EntityID: cmsgSelf, VersionID: "v", Version: 1}))
	for _, tt := range []struct {
		m     *sdkws.MsgData
		route string
	}{
		{cmsgNotice(constant.FriendApplicationApprovedNotification, &sdkws.FriendApplicationApprovedTips{FromToUserID: &sdkws.FromToUserID{FromUserID: cmsgPeer, ToUserID: cmsgSelf}}), "/friend/get_incremental_friends"},
		{cmsgNotice(constant.UserInfoUpdatedNotification, &sdkws.UserInfoUpdatedTips{UserID: cmsgSelf}), "/user/get_users_info"},
		{cmsgNotice(constant.GroupCreatedNotification, &sdkws.GroupCreatedTips{Group: &sdkws.GroupInfo{GroupID: cmsgGroupID}}), "/group/get_incremental_join_groups"},
	} {
		work("n_d", tt.m)
		cmsgEventually(t, "a request to "+tt.route, func() bool { return len(e.api.bodies(tt.route)) > 0 })
	}
}

func TestDiff_MergesUnreadAndPreview(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	local := map[string]*model_struct.LocalConversation{"a": {ConversationID: "a", UnreadCount: 1, LatestMsgSendTime: 5, LatestMsg: "old"},
		"b": {ConversationID: "b", UnreadCount: 1, LatestMsgSendTime: 5, LatestMsg: "old"}}
	generated := map[string]*model_struct.LocalConversation{"a": {ConversationID: "a", UnreadCount: 2, LatestMsgSendTime: 6, LatestMsg: "new"},
		"b":        {ConversationID: "b", UnreadCount: 2, LatestMsgSendTime: 5, LatestMsg: "new"},
		cmsgSingle: {ConversationID: cmsgSingle, ConversationType: constant.SingleChatType, UserID: cmsgPeer, UnreadCount: 1}}
	changed, created := map[string]*model_struct.LocalConversation{}, map[string]*model_struct.LocalConversation{}
	e.c.diff(e.ctx, local, generated, changed, created)
	cmsgEq(t, "a", fmt.Sprint(changed["a"].UnreadCount, changed["a"].LatestMsg), "3new")
	cmsgEq(t, "b", fmt.Sprint(changed["b"].UnreadCount, changed["b"].LatestMsg), "3old")
	cmsgEq(t, "new", created[cmsgSingle].ShowName, "Peer")
	cmsgEq(t, "sizes", fmt.Sprint(len(changed), len(created)), "2 1")
}

func TestNamesAndAvatarsOfNewConversations(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.must(e.db.InsertFriend(e.ctx, &model_struct.LocalFriend{OwnerUserID: cmsgSelf, FriendUserID: cmsgOther, Nickname: "Friend", Remark: "Bob", FaceURL: "f.png"}))
	list := []*model_struct.LocalConversation{
		{ConversationID: "1", ConversationType: constant.SingleChatType, UserID: cmsgPeer},
		{ConversationID: "2", ConversationType: constant.SingleChatType, UserID: cmsgOther},
		{ConversationID: "3", ConversationType: constant.ReadGroupChatType, GroupID: cmsgGroupID},
		{ConversationID: "4", ConversationType: constant.NotificationChatType, UserID: cmsgPeer},
		{ConversationID: "5", ConversationType: constant.SingleChatType, UserID: "unknown"},
	}
	e.must(e.c.batchAddFaceURLAndName(e.ctx, list...))
	var got []string
	for _, lc := range list {
		got = append(got, lc.ShowName+"/"+lc.FaceURL)
	}
	cmsgEq(t, "names", strings.Join(got, " "), "Peer/peer.png Bob/f.png Group/group.png Peer/peer.png UserNotFound/")
	e.must(e.c.batchAddFaceURLAndName(e.ctx))
}

func TestConversationConversion(t *testing.T) {
	t.Parallel()
	server := &pbConversation.Conversation{ConversationID: "c", ConversationType: 1, UserID: "u", GroupID: "g", RecvMsgOpt: 2, GroupAtType: 3,
		IsPinned: true, BurnDuration: 4, IsPrivateChat: true, AttachedInfo: "a", Ex: "e", MsgDestructTime: 5, IsMsgDestruct: true}
	if got := LocalConversationToServer(ServerConversationToLocal(server)); !proto.Equal(got, server) {
		t.Errorf("after the round trip = %v", got)
	}
}
