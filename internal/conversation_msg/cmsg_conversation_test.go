package conversation_msg

import (
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/cliconf"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	pbConversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/wrapperspb"
)

func cmsgConvIDs(list []*model_struct.LocalConversation) string {
	var ids []string
	for _, lc := range list {
		ids = append(ids, lc.ConversationID)
	}
	return strings.Join(ids, ",")
}

// cmsgListEnv has the visible conversations a (pinned, old), b, c and the hidden conversation h.
func cmsgListEnv(t *testing.T) *cmsgEnv {
	t.Helper()
	e := newCmsgEnv(t)
	for i, id := range []string{"h", "a", "b", "c"} {
		e.seedConv(id, func(lc *model_struct.LocalConversation) {
			lc.LatestMsgSendTime, lc.ShowName, lc.UnreadCount, lc.IsPinned = int64(i), "Name "+id, 1, id == "a"
		})
	}
	return e
}

func TestConversationList(t *testing.T) {
	t.Parallel()
	e := cmsgListEnv(t)
	all, err := e.c.GetAllConversationList(e.ctx)
	e.must(err)
	cmsgEq(t, "all", cmsgConvIDs(all), "a,c,b")
	for _, tt := range []struct {
		offset, count int
		want          string
	}{{0, 2, "a,c"}, {2, 2, "b"}, {3, 2, ""}, {0, 0, ""}} {
		got, err := e.c.GetConversationListSplit(e.ctx, tt.offset, tt.count)
		e.must(err)
		cmsgEq(t, "page", cmsgConvIDs(got), tt.want)
	}
	some, err := e.c.GetMultipleConversation(e.ctx, []string{"b", "h", "ghost"})
	e.must(err)
	cmsgEq(t, "by ID", len(some), 2)
	none, err := e.c.GetMultipleConversation(e.ctx, nil)
	e.must(err)
	cmsgEq(t, "no ID", len(none), 0)
	total, err := e.c.GetTotalUnreadMsgCount(e.ctx)
	e.must(err)
	cmsgEq(t, "unread of visible conversations", total, int32(3))
	e.must(e.c.OnTotalUnreadMessageCountChanged(e.ctx))
	cmsgEq(t, "reported unread", e.rec.of("TotalUnread")[0], "3")
}

func TestSearchConversation(t *testing.T) {
	t.Parallel()
	e := cmsgListEnv(t)
	_, err := e.c.SearchConversation(e.ctx, "")
	cmsgEq(t, "code", cmsgErrCode(err), sdkerrs.ArgsError)
	for word, want := range map[string]string{"name c": "c", "ame b": "b", "x": ""} {
		got, err := e.c.SearchConversation(e.ctx, word)
		e.must(err)
		cmsgEq(t, "found for "+word, cmsgConvIDs(got), want)
	}
}

func TestHideConversation(t *testing.T) {
	t.Parallel()
	e := cmsgListEnv(t)
	e.must(e.c.HideConversation(e.ctx, "b"))
	lc := e.conv("b")
	if lc.LatestMsg != "" || lc.LatestMsgSendTime != 0 || lc.UnreadCount != 0 || lc.ShowName != "Name b" {
		t.Errorf("conversation = %+v", lc)
	}
	list, _ := e.c.GetAllConversationList(e.ctx)
	cmsgEq(t, "visible", cmsgConvIDs(list), "a,c")
	if e.c.HideConversation(e.ctx, "ghost") == nil {
		t.Error("no error for an unknown conversation")
	}
	e.must(e.c.HideAllConversations(e.ctx))
	list, _ = e.c.GetAllConversationList(e.ctx)
	cmsgEq(t, "visible after hiding all", len(list), 0)
	cmsgEq(t, "rows", e.hasConv("a"), true)
}

// KNOWN ISSUE, current behavior. Hiding all conversations when there is none must succeed, there is
// nothing left to do. The call reports an error.
func TestKnownIssue_HidingNothingIsAnError(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	if e.c.HideAllConversations(e.ctx) == nil {
		t.Error("no error, the issue looks fixed")
	}
}

func TestSetConversationDraft(t *testing.T) {
	t.Parallel()
	e := cmsgListEnv(t)
	for _, id := range []string{"b", "h"} {
		e.must(e.c.SetConversationDraft(e.ctx, id, "hello"))
		e.pump()
		lc := e.lastConvs("ConversationChanged")[id]
		// A draft brings a hidden conversation back.
		if lc == nil || lc.DraftText != "hello" || lc.DraftTextTime == 0 || lc.LatestMsgSendTime == 0 {
			t.Fatalf("conversation = %+v", lc)
		}
		// Drafts are ordered by milliseconds.
		cmsgEventually(t, "the next millisecond", func() bool { return time.Now().UnixMilli() > lc.DraftTextTime })
	}
	list, _ := e.c.GetAllConversationList(e.ctx)
	cmsgEq(t, "order", cmsgConvIDs(list), "a,h,b,c")
	e.must(e.c.SetConversationDraft(e.ctx, "b", ""))
	if lc := e.conv("b"); lc.DraftText != "" || lc.DraftTextTime != 0 || lc.LatestMsgSendTime != 2 {
		t.Errorf("conversation without draft = %+v", lc)
	}
	for _, text := range []string{"x", ""} {
		if e.c.SetConversationDraft(e.ctx, "ghost", text) == nil {
			t.Errorf("no error for an unknown conversation, draft %q", text)
		}
	}
}

func TestGetOneConversation(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		session int32
		source  string
		want    model_struct.LocalConversation
	}{
		{"single", constant.SingleChatType, cmsgPeer, model_struct.LocalConversation{ConversationID: cmsgSingle, UserID: cmsgPeer, ShowName: "Peer", FaceURL: "peer.png"}},
		{"group", constant.ReadGroupChatType, cmsgGroupID, model_struct.LocalConversation{ConversationID: cmsgGroup, GroupID: cmsgGroupID, ShowName: "Group", FaceURL: "group.png"}},
		{"write group", constant.WriteGroupChatType, cmsgGroupID, model_struct.LocalConversation{ConversationID: "g_g1", GroupID: cmsgGroupID, ShowName: "Group", FaceURL: "group.png"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.seedStdGroup()
			got, err := e.c.GetOneConversation(e.ctx, tt.session, tt.source)
			e.must(err)
			if got.ConversationID != tt.want.ConversationID || got.UserID != tt.want.UserID || got.GroupID != tt.want.GroupID ||
				got.ShowName != tt.want.ShowName || got.FaceURL != tt.want.FaceURL || got.ConversationType != tt.session {
				t.Errorf("conversation = %+v", got)
			}
			// It is stored, but not shown before the first message.
			cmsgEq(t, "stored", e.conv(tt.want.ConversationID).ShowName, tt.want.ShowName)
			list, _ := e.c.GetAllConversationList(e.ctx)
			cmsgEq(t, "visible", len(list), 0)
			// The stored one is returned the next time.
			e.must(e.db.UpdateColumnsConversation(e.ctx, tt.want.ConversationID, map[string]any{"ex": "kept"}))
			got, err = e.c.GetOneConversation(e.ctx, tt.session, tt.source)
			e.must(err)
			cmsgEq(t, "ex", got.Ex, "kept")
		})
	}
	t.Run("unknown group", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t)
		if _, err := e.c.GetOneConversation(e.ctx, constant.ReadGroupChatType, "ghost"); err == nil {
			t.Error("no error")
		}
		cmsgEq(t, "stored", e.hasConv("sg_ghost"), false)
	})
}

// KNOWN ISSUE, current behavior. An unknown session type must be an error. A conversation without an
// ID is stored and returned.
func TestKnownIssue_UnknownSessionTypeCreatesAConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	got, err := e.c.GetOneConversation(e.ctx, 99, cmsgPeer)
	e.must(err)
	cmsgEq(t, "ID", got.ConversationID, "")
	cmsgEq(t, "stored", e.hasConv(""), true)
}

// KNOWN ISSUE, current behavior. When the user cannot be looked up the call must fail, so that it can
// be repeated. The error is dropped and a conversation without a name is stored for good.
func TestKnownIssue_FailedUserLookupCreatesANamelessConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.api.fail("/user/get_users_info", 500, "down")
	got, err := e.c.GetOneConversation(e.ctx, constant.SingleChatType, cmsgPeer)
	e.must(err)
	cmsgEq(t, "name", got.ShowName, "")
	cmsgEq(t, "stored", e.hasConv(cmsgSingle), true)
}

func TestConversationID(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for _, tt := range []struct {
		source  string
		session int
		want    string
	}{
		{cmsgPeer, constant.SingleChatType, "si_u_peer_u_self"},
		{"zoe", constant.SingleChatType, "si_u_self_zoe"},
		{cmsgSelf, constant.SingleChatType, "si_u_self_u_self"},
		{"g", constant.WriteGroupChatType, "g_g"},
		{"g", constant.ReadGroupChatType, "sg_g"},
		{"sys", constant.NotificationChatType, "sn_sys_u_self"},
		{"x", 0, ""},
	} {
		cmsgEq(t, "ID", e.c.GetConversationIDBySessionType(e.ctx, tt.source, tt.session), tt.want)
	}
	cmsgEq(t, "tag", e.c.GetAtAllTag(e.ctx), "AtAllTag")
}

func TestSetConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	e.api.on("/conversation/get_incremental_conversations", func([]byte) (any, error) {
		return &pbConversation.GetIncrementalConversationResp{Full: false, VersionID: "v", Version: 1, Update: []*pbConversation.Conversation{
			{ConversationID: cmsgSingle, ConversationType: constant.SingleChatType, UserID: cmsgPeer, IsPinned: true, Ex: "ex"}}}, nil
	})
	e.must(e.c.SetConversation(e.ctx, cmsgSingle, &pbConversation.ConversationReq{IsPinned: wrapperspb.Bool(true), Ex: wrapperspb.String("ex")}))
	req := cmsgDecode[struct {
		UserIDs      []string
		Conversation struct {
			ConversationID, UserID, GroupID string
			ConversationType                int
			IsPinned, RecvMsgOpt            any
		}
	}](t, e.api.bodies("/conversation/set_conversations")[0])
	c := req.Conversation
	if strings.Join(req.UserIDs, ",") != cmsgSelf || c.ConversationID != cmsgSingle || c.UserID != cmsgPeer || c.GroupID != "" ||
		c.ConversationType != constant.SingleChatType || c.IsPinned == nil || c.RecvMsgOpt != nil {
		t.Errorf("request = %+v", req)
	}
	lc := e.conv(cmsgSingle)
	if !lc.IsPinned || lc.Ex != "ex" || lc.ShowName != "Peer" {
		t.Errorf("conversation = %+v", lc)
	}
	cmsgEq(t, "changed", e.lastConvs("ConversationChanged")[cmsgSingle].IsPinned, true)
}

func TestSetConversation_Failures(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	if e.c.SetConversation(e.ctx, "ghost", &pbConversation.ConversationReq{}) == nil {
		t.Error("no error for an unknown conversation")
	}
	cmsgEq(t, "requests", len(e.api.bodies("/conversation/set_conversations")), 0)
	e.seedConv(cmsgSingle, nil)
	e.api.fail("/conversation/set_conversations", 1001, "bad")
	cmsgEq(t, "code", cmsgErrCode(e.c.SetConversation(e.ctx, cmsgSingle, &pbConversation.ConversationReq{IsPinned: wrapperspb.Bool(true)})), 1001)
	cmsgEq(t, "pinned", e.conv(cmsgSingle).IsPinned, false)
	cmsgEq(t, "syncs", len(e.api.bodies("/conversation/get_incremental_conversations")), 0)
}

func TestInsertSingleMessage(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, send, recv, nickname string
	}{{"from the peer", cmsgPeer, cmsgSelf, "Peer"}, {"from self", cmsgSelf, cmsgPeer, "Self"}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.messages(cmsgSingle) // creates the message table
			got, err := e.c.InsertSingleMessageToLocalStorage(e.ctx, e.text("hi"), tt.recv, tt.send)
			e.must(err)
			e.pump()
			if got.SendID != tt.send || got.RecvID != tt.recv || got.SenderNickname != tt.nickname || got.Status != constant.MsgStatusSendSuccess || got.SendTime == 0 {
				t.Errorf("message = %+v", got)
			}
			row := e.message(cmsgSingle, got.ClientMsgID)
			if row.Content != `{"content":"hi"}` || row.Seq != 0 || row.SendID != tt.send {
				t.Errorf("row = %+v", row)
			}
			lc := e.conv(cmsgSingle)
			if lc.UserID != cmsgPeer || lc.ShowName != "Peer" || lc.UnreadCount != 0 || e.latest(cmsgSingle).ClientMsgID != got.ClientMsgID {
				t.Errorf("conversation = %+v", lc)
			}
			cmsgEq(t, "new conversations", len(e.rec.of("NewConversation")), 1)
			// The next one only moves the preview.
			got, err = e.c.InsertSingleMessageToLocalStorage(e.ctx, e.text("again"), tt.recv, tt.send)
			e.must(err)
			e.pump()
			cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, got.ClientMsgID)
			cmsgEq(t, "name", e.conv(cmsgSingle).ShowName, "Peer")
			cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 1)
		})
	}
}

func TestInsertGroupMessage(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.seedConv(cmsgGroup, nil)
	e.messages(cmsgGroup)
	for _, from := range []string{cmsgPeer, cmsgSelf} {
		got, err := e.c.InsertGroupMessageToLocalStorage(e.ctx, e.text("hi"), cmsgGroupID, from)
		e.must(err)
		e.pump()
		if got.GroupID != cmsgGroupID || got.SendID != from || got.SessionType != constant.ReadGroupChatType || got.SenderNickname == "" {
			t.Errorf("message = %+v", got)
		}
		row := e.message(cmsgGroup, got.ClientMsgID)
		cmsgEq(t, "stored group", row.RecvID, cmsgGroupID)
		cmsgEq(t, "preview", e.latest(cmsgGroup).ClientMsgID, got.ClientMsgID)
		cmsgEq(t, "name", e.conv(cmsgGroup).ShowName, "Group")
	}
}

func TestInsertMessage_BadArguments(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for _, args := range [][2]string{{"", cmsgSelf}, {cmsgPeer, ""}, {"", ""}} {
		_, err := e.c.InsertSingleMessageToLocalStorage(e.ctx, e.text("x"), args[0], args[1])
		cmsgEq(t, "single", cmsgErrCode(err), sdkerrs.ArgsError)
		_, err = e.c.InsertGroupMessageToLocalStorage(e.ctx, e.text("x"), args[0], args[1])
		cmsgEq(t, "group", cmsgErrCode(err), sdkerrs.ArgsError)
	}
	if _, err := e.c.InsertGroupMessageToLocalStorage(e.ctx, e.text("x"), "ghost", cmsgSelf); err == nil {
		t.Error("no error for an unknown group")
	}
}

// KNOWN ISSUE, current behavior. A message must also be inserted into a new conversation. Its message
// table is only created by reading or receiving, so the first insert fails.
func TestKnownIssue_InsertIntoANewConversationFails(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	if _, err := e.c.InsertSingleMessageToLocalStorage(e.ctx, e.text("x"), cmsgSelf, cmsgPeer); err == nil {
		t.Error("single: no error, the issue looks fixed")
	}
	if _, err := e.c.InsertGroupMessageToLocalStorage(e.ctx, e.text("x"), cmsgGroupID, cmsgPeer); err == nil {
		t.Error("group: no error, the issue looks fixed")
	}
	cmsgEq(t, "queued changes", len(e.queue), 0)
}

// KNOWN ISSUE, current behavior. A new group conversation must show the group. It has no group ID and
// shows the name and avatar of the sender.
func TestKnownIssue_InsertedGroupMessageCreatesAWrongConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.messages(cmsgGroup)
	_, err := e.c.InsertGroupMessageToLocalStorage(e.ctx, e.text("x"), cmsgGroupID, cmsgPeer)
	e.must(err)
	e.pump()
	lc := e.conv(cmsgGroup)
	cmsgEq(t, "group ID", lc.GroupID, "")
	cmsgEq(t, "name", lc.ShowName, "Peer")
}

func TestSetMessageLocalEx(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.SetMessageLocalEx(e.ctx, cmsgSingle, "m1", "one"))
	cmsgEq(t, "stored", e.message(cmsgSingle, "m1").LocalEx, "one")
	cmsgEq(t, "events", len(e.rec.names()), 0)
	e.must(e.c.SetMessageLocalEx(e.ctx, cmsgSingle, "m3", "three"))
	cmsgEq(t, "preview", e.latest(cmsgSingle).LocalEx, "three")
	cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 1)
	e.must(e.c.SetMessageLocalEx(e.ctx, cmsgSingle, "m3", ""))
	cmsgEq(t, "cleared", e.message(cmsgSingle, "m3").LocalEx, "")
	for _, args := range [][2]string{{cmsgSingle, "ghost"}, {"si_a_b", "m1"}} {
		if e.c.SetMessageLocalEx(e.ctx, args[0], args[1], "x") == nil {
			t.Errorf("no error for %v", args)
		}
	}
}

func (e *cmsgEnv) update(action int, conv string, args any) {
	e.c.Work(common.Cmd2Value{Cmd: constant.CmdUpdateConversation, Ctx: e.ctx, Value: common.UpdateConNode{ConID: conv, Action: action, Args: args}})
}

func TestConversationEvents(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	t.Run("changed and new", func(t *testing.T) {
		e.must(e.db.InsertConversation(e.ctx, &model_struct.LocalConversation{ConversationID: "hidden"}))
		e.update(constant.ConChange, "", []string{cmsgSingle, "hidden", "ghost"})
		cmsgEq(t, "changed", len(e.lastConvs("ConversationChanged")), 1)
		e.update(constant.NewCon, "", []string{cmsgSingle})
		cmsgEq(t, "new", len(e.lastConvs("NewConversation")), 1)
		e.update(constant.NewCon, "", []string{"ghost"})
		cmsgEq(t, "new events", len(e.rec.of("NewConversation")), 1)
		e.update(constant.ConChangeDirect, "", "raw1")
		e.update(constant.NewConDirect, "", "raw2")
		cmsgEq(t, "raw change", e.rec.of("ConversationChanged")[1], "raw1")
		cmsgEq(t, "raw new", e.rec.of("NewConversation")[1], "raw2")
	})
	t.Run("latest message", func(t *testing.T) {
		msg := func(id string, at int64) model_struct.LocalConversation {
			return model_struct.LocalConversation{ConversationID: cmsgSingle, LatestMsg: `{"clientMsgID":"` + id + `"}`, LatestMsgSendTime: at}
		}
		e.update(constant.AddConOrUpLatMsg, cmsgSingle, msg("new", cmsgTime(5)))
		cmsgEq(t, "newer", e.latest(cmsgSingle).ClientMsgID, "new")
		e.update(constant.AddConOrUpLatMsg, cmsgSingle, msg("old", cmsgTime(4)))
		cmsgEq(t, "older", e.latest(cmsgSingle).ClientMsgID, "new")
		e.update(constant.AddConOrUpLatMsg, cmsgSingle, msg("new", cmsgTime(3)))
		cmsgEq(t, "same message with an earlier time", e.conv(cmsgSingle).LatestMsgSendTime, cmsgTime(3))
	})
	t.Run("read state", func(t *testing.T) {
		e.update(constant.UpdateLatestMessageReadState, cmsgGroup, nil)
		cmsgEq(t, "read", e.latest(cmsgGroup).IsRead, true)
		e.rec.reset()
		e.update(constant.UpdateLatestMessageReadState, "ghost", nil)
		cmsgEq(t, "events", len(e.rec.names()), 0)
	})
}

func TestConversationEvents_NameAndAvatar(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.seedConv("sn_u_peer_u_self", nil)
	for _, tt := range []struct {
		session int32
		source  string
		conv    string
	}{{constant.SingleChatType, cmsgPeer, cmsgSingle}, {constant.ReadGroupChatType, cmsgGroupID, cmsgGroup}, {constant.NotificationChatType, cmsgPeer, "sn_u_peer_u_self"}} {
		e.rec.reset()
		e.update(constant.UpdateConFaceUrlAndNickName, "", common.SourceIDAndSessionType{SourceID: tt.source, SessionType: tt.session, Nickname: "New", FaceURL: "new.png"})
		lc := e.lastConvs("ConversationChanged")[tt.conv]
		if lc.ShowName != "New" || lc.FaceURL != "new.png" {
			t.Errorf("%s = %+v", tt.conv, lc)
		}
	}
	e.rec.reset()
	for _, st := range []common.SourceIDAndSessionType{{SourceID: "ghost", SessionType: constant.SingleChatType, Nickname: "x"},
		{SourceID: "ghost", SessionType: constant.ReadGroupChatType, Nickname: "x"}, {SourceID: cmsgPeer, SessionType: 99}} {
		e.update(constant.UpdateConFaceUrlAndNickName, "", st)
	}
	cmsgEq(t, "events for unknown ones", len(e.rec.names()), 0)
	// The sender of the preview changes the name in the group.
	info := common.UpdateMessageInfo{SessionType: constant.ReadGroupChatType, UserID: cmsgPeer, GroupID: cmsgGroupID, Nickname: "Nick", FaceURL: "n.png"}
	e.update(constant.UpdateLatestMessageFaceUrlAndNickName, "", info)
	if m := e.latest(cmsgGroup); m.SenderNickname != "Nick" || m.SenderFaceURL != "n.png" {
		t.Errorf("preview = %+v", m)
	}
	cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 1)
	info.UserID = cmsgOther
	e.update(constant.UpdateLatestMessageFaceUrlAndNickName, "", info)
	info.GroupID = "ghost"
	e.update(constant.UpdateLatestMessageFaceUrlAndNickName, "", info)
	cmsgEq(t, "changed by others", len(e.rec.of("ConversationChanged")), 1)
}

// KNOWN ISSUE, current behavior. When a user or group removes the avatar, the conversation must lose
// it too. Empty values are skipped by the update, so the old avatar stays.
func TestKnownIssue_RemovedAvatarStaysInTheConversation(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.update(constant.UpdateConFaceUrlAndNickName, "", common.SourceIDAndSessionType{SourceID: cmsgPeer, SessionType: constant.SingleChatType, Nickname: "Peer", FaceURL: ""})
	cmsgEq(t, "avatar", e.conv(cmsgSingle).FaceURL, "peer.png")
}

func TestMessageEvents_SenderNameAndAvatar(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	second := "si_u_other_u_self"
	e.seedConv(second, func(lc *model_struct.LocalConversation) { lc.UserID = cmsgOther })
	e.seedMsgs(second, cmsgLog(cmsgSingle, cmsgSelf, 1))
	notice := cmsgLog(cmsgSingle, cmsgPeer, 1)
	e.seedMsgs("sn_u_peer_u_self", notice)
	change := func(session int32, user, group, nickname string) {
		e.c.Work(common.Cmd2Value{Cmd: constant.CmdUpdateMessage, Ctx: e.ctx, Value: common.UpdateMessageNode{Action: constant.UpdateMsgFaceUrlAndNickName,
			Args: common.UpdateMessageInfo{SessionType: session, UserID: user, GroupID: group, Nickname: nickname, FaceURL: nickname + ".png"}}})
	}
	change(constant.SingleChatType, cmsgPeer, "", "P")
	change(constant.SingleChatType, cmsgSelf, "", "S")
	change(constant.ReadGroupChatType, cmsgPeer, cmsgGroupID, "G")
	change(constant.NotificationChatType, cmsgPeer, "", "N")
	change(99, cmsgPeer, "", "X")
	for _, tt := range []struct{ conv, id, want string }{{cmsgSingle, "m1", "P"}, {cmsgSingle, "m2", "S"}, {second, "m1", "S"},
		{cmsgGroup, "m1", "G"}, {cmsgGroup, "m2", ""}, {"sn_u_peer_u_self", "m1", "N"}} {
		row := e.message(tt.conv, tt.id)
		cmsgEq(t, "nickname of "+tt.conv+" "+tt.id, row.SenderNickname, tt.want)
		if tt.want != "" {
			cmsgEq(t, "avatar", row.SenderFaceURL, tt.want+".png")
		}
	}
}

func TestGroupAtType(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for _, tt := range []struct {
		name string
		ct   int32
		at   []string
		want int32
	}{
		{"me", constant.AtText, []string{cmsgPeer, cmsgSelf}, constant.AtMe},
		{"all", constant.AtText, []string{constant.AtAllString}, constant.AtAll},
		{"all and me", constant.AtText, []string{constant.AtAllString, cmsgSelf}, constant.AtAllAtMe},
		{"others", constant.AtText, []string{cmsgPeer}, constant.AtNormal},
		{"text", constant.Text, []string{cmsgSelf}, constant.AtNormal},
	} {
		lc := &model_struct.LocalConversation{}
		e.c.genConversationGroupAtType(lc, &sdk_struct.MsgStruct{ContentType: tt.ct, AtTextElem: &sdk_struct.AtTextElem{AtUserList: tt.at}})
		cmsgEq(t, tt.name, lc.GroupAtType, tt.want)
	}
}

// The client configuration is cached for the process, so this test does not run in parallel.
func TestGetActiveConversations(t *testing.T) {
	cliconf.SetLoginUserID(cmsgSelf)
	t.Cleanup(cliconf.ClearConfig)
	e := newCmsgEnv(t)
	cliconf.ClearConfig()
	e.api.on("/jssdk/get_active_conversations", func([]byte) (any, error) {
		return map[string]any{"unreadCount": 1, "conversations": []map[string]any{{"maxSeq": 7}}}, nil
	})
	got, err := e.c.GetActiveConversations(e.ctx)
	e.must(err)
	if len(got) != 1 || got[0].MaxSeq != 7 {
		t.Errorf("conversations = %v", got)
	}
	cmsgEq(t, "request", e.api.bodies("/jssdk/get_active_conversations")[0], `{"ownerUserID":"u_self","count":50}`)
	e.api.fail("/jssdk/get_active_conversations", 500, "down")
	_, err = e.c.GetActiveConversations(e.ctx)
	cmsgEq(t, "code", cmsgErrCode(err), 500)
}
