package conversation_msg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	sdk "github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
)

// cmsgRevokeEnv has messages m1 (peer), m2 (self), m3 (peer) in both conversations, m3 is the preview.
func cmsgRevokeEnv(t *testing.T) *cmsgEnv {
	t.Helper()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	for _, id := range []string{cmsgSingle, cmsgGroup} {
		e.seedConv(id, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 2 })
		last := cmsgLog(id, cmsgPeer, 3)
		e.seedMsgs(id, cmsgLog(id, cmsgPeer, 1), cmsgLog(id, cmsgSelf, 2), last)
		e.setLatest(id, last)
	}
	return e
}

func (e *cmsgEnv) revoked(convID, id string) sdk_struct.MessageRevoked {
	e.t.Helper()
	row := e.message(convID, id)
	cmsgEq(e.t, "content type", row.ContentType, int32(constant.RevokeNotification))
	return cmsgDecode[sdk_struct.MessageRevoked](e.t, cmsgDecode[sdk_struct.NotificationElem](e.t, row.Content).Detail)
}

func TestRevokeNotification(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		conv     string
		tips     *sdkws.RevokeMsgTips
		id       string
		nickname string
		role     int32
	}{
		{"single chat", cmsgSingle, &sdkws.RevokeMsgTips{Seq: 1, RevokerUserID: cmsgPeer, SesstionType: constant.SingleChatType}, "m1", "Peer", 0},
		{"group owner revokes a member", cmsgGroup, &sdkws.RevokeMsgTips{Seq: 1, RevokerUserID: cmsgOther, SesstionType: constant.ReadGroupChatType}, "m1", "OtherInGroup", constant.GroupOwner},
		{"group member revokes an own message", cmsgGroup, &sdkws.RevokeMsgTips{Seq: 1, RevokerUserID: cmsgPeer, SesstionType: constant.ReadGroupChatType}, "m1", "PeerInGroup", constant.GroupOrdinaryUsers},
		{"system administrator in a group", cmsgGroup, &sdkws.RevokeMsgTips{Seq: 1, RevokerUserID: cmsgOther, SesstionType: constant.ReadGroupChatType, IsAdminRevoke: true}, "m1", "Other", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			tt.tips.ConversationID, tt.tips.RevokeTime = tt.conv, cmsgTime(9)
			e.notify(cmsgNotice(constant.RevokeNotification, tt.tips))
			got := e.revoked(tt.conv, tt.id)
			want := sdk_struct.MessageRevoked{RevokerID: tt.tips.RevokerUserID, RevokerRole: tt.role, RevokerNickname: tt.nickname, ClientMsgID: tt.id,
				RevokeTime: cmsgTime(9), SourceMessageSendTime: cmsgTime(1), SourceMessageSendID: cmsgPeer, SessionType: tt.tips.SesstionType,
				Seq: 1, IsAdminRevoke: tt.tips.IsAdminRevoke}
			cmsgEq(t, "stored", got, want)
			cmsgEq(t, "callback", cmsgDecode[sdk_struct.MessageRevoked](t, e.rec.of("Revoked")[0]), want)
			// An older message does not touch the preview.
			cmsgEq(t, "preview", e.latest(tt.conv).ContentType, int32(constant.Text))
			cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 0)
		})
	}
}

func TestRevokeNotification_LatestMessageUpdatesThePreview(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.notify(cmsgNotice(constant.RevokeNotification, &sdkws.RevokeMsgTips{ConversationID: cmsgSingle, Seq: 3, RevokerUserID: cmsgPeer, SesstionType: constant.SingleChatType}))
	latest := e.latest(cmsgSingle)
	if latest.ClientMsgID != "m3" || latest.ContentType != constant.RevokeNotification || latest.SendTime != cmsgTime(3) {
		t.Errorf("preview = %+v", latest)
	}
	cmsgEq(t, "events", strings.Join(e.rec.names(), ","), "ConversationChanged,Revoked")
	list, err := e.c.GetAdvancedHistoryMessageList(e.ctx, sdk.GetAdvancedHistoryMessageListParams{ConversationID: cmsgSingle, Count: 1})
	e.must(err)
	if m := list.MessageList[0]; m.TextElem != nil || !strings.Contains(m.NotificationElem.Detail, `"clientMsgID":"m3"`) {
		t.Errorf("message = %+v", m)
	}
}

func TestRevokeNotification_CleansQuotesOfTheMessage(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	quote := func(seq int64, quoted string) *model_struct.LocalChatLog {
		return cmsgContent(cmsgLog(cmsgSingle, cmsgSelf, seq), constant.Quote, quoted)
	}
	e.seedMsgs(cmsgSingle,
		quote(4, `{"text":"re","quoteMessage":{"clientMsgID":"m1","contentType":101,"textElem":{"content":"text 1"}}}`),
		quote(5, `{"text":"re","quoteMessage":{"clientMsgID":"m2","contentType":101,"textElem":{"content":"text 2"}}}`),
		quote(6, ``), quote(7, `{`), quote(8, `{"text":"re"}`),
		quote(9, `{"text":"re2","quoteMessage":{"clientMsgID":"m1","contentType":101}}`))
	e.notify(cmsgNotice(constant.RevokeNotification, &sdkws.RevokeMsgTips{ConversationID: cmsgSingle, Seq: 1, RevokerUserID: cmsgPeer, SesstionType: constant.SingleChatType}))
	for _, id := range []string{"m4", "m9"} {
		q := cmsgDecode[sdk_struct.QuoteElem](t, e.message(cmsgSingle, id).Content)
		cmsgEq(t, "quoted type of "+id, q.QuoteMessage.ContentType, int32(constant.RevokeNotification))
		cmsgEq(t, "revoker in "+id, cmsgDecode[sdk_struct.MessageRevoked](t, q.QuoteMessage.Content).RevokerID, cmsgPeer)
	}
	cmsgEq(t, "other quote", cmsgDecode[sdk_struct.QuoteElem](t, e.message(cmsgSingle, "m5").Content).QuoteMessage.TextElem.Content, "text 2")
	cmsgEq(t, "broken quote", e.message(cmsgSingle, "m7").Content, "{")
}

func TestRevokeNotification_Ignored(t *testing.T) {
	t.Parallel()
	for name, m := range map[string]*sdkws.MsgData{
		"unknown seq":     cmsgNotice(constant.RevokeNotification, &sdkws.RevokeMsgTips{ConversationID: cmsgSingle, Seq: 99, SesstionType: constant.SingleChatType}),
		"invalid content": {ContentType: constant.RevokeNotification, Content: []byte("{")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			e.notify(m)
			cmsgEq(t, "events", len(e.rec.names()), 0)
			for _, r := range e.messages(cmsgSingle) {
				cmsgEq(t, "type", r.ContentType, int32(constant.Text))
			}
		})
	}
}

func TestRevokeNotification_FormerMemberIsUnknown(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.notify(cmsgNotice(constant.RevokeNotification, &sdkws.RevokeMsgTips{ConversationID: cmsgGroup, Seq: 1, RevokerUserID: "gone", SesstionType: constant.ReadGroupChatType}))
	cmsgEq(t, "nickname", e.revoked(cmsgGroup, "m1").RevokerNickname, "unknown")
}

func TestRevokeMessage_Permissions(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		conv string
		role int32
		id   string
		ok   bool
	}{
		{"own message in a single chat", cmsgSingle, 0, "m2", true},
		{"message of the peer", cmsgSingle, 0, "m1", false},
		{"own message in a group", cmsgGroup, constant.GroupOrdinaryUsers, "m2", true},
		{"member revokes another member", cmsgGroup, constant.GroupOrdinaryUsers, "m1", false},
		{"administrator revokes a member", cmsgGroup, constant.GroupAdmin, "m1", true},
		{"owner revokes a member", cmsgGroup, constant.GroupOwner, "m1", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			if tt.role != 0 {
				e.must(e.db.UpdateGroupMember(e.ctx, &model_struct.LocalGroupMember{GroupID: cmsgGroupID, UserID: cmsgSelf, RoleLevel: tt.role}))
			}
			err := e.c.RevokeMessage(e.ctx, tt.conv, tt.id)
			calls := e.api.bodies("/msg/revoke_msg")
			if !tt.ok {
				if err == nil {
					t.Error("no error")
				}
				cmsgEq(t, "requests", len(calls), 0)
				cmsgEq(t, "type", e.message(tt.conv, tt.id).ContentType, int32(constant.Text))
				cmsgEq(t, "events", len(e.rec.names()), 0)
				return
			}
			e.must(err)
			cmsgEq(t, "requests", len(calls), 1)
			req := cmsgDecode[msg.RevokeMsgReq](t, calls[0])
			if req.ConversationID != tt.conv || req.UserID != cmsgSelf || req.Seq != e.message(tt.conv, tt.id).Seq {
				t.Errorf("request = %s", calls[0])
			}
			cmsgEq(t, "revoker", e.revoked(tt.conv, tt.id).RevokerID, cmsgSelf)
			cmsgEq(t, "callbacks", len(e.rec.of("Revoked")), 1)
		})
	}
}

func TestRevokeMessage_Failures(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	failed := cmsgLog(cmsgSingle, cmsgSelf, 4)
	failed.Status = constant.MsgStatusSendFailed
	e.seedMsgs(cmsgSingle, failed)
	for _, args := range [][2]string{{"si_a_b", "m2"}, {cmsgSingle, "ghost"}, {cmsgSingle, "m4"}} {
		if e.c.RevokeMessage(e.ctx, args[0], args[1]) == nil {
			t.Errorf("no error for %v", args)
		}
	}
	cmsgEq(t, "requests", len(e.api.bodies("/msg/revoke_msg")), 0)
	e.api.fail("/msg/revoke_msg", 1002, "too late")
	cmsgEq(t, "code", cmsgErrCode(e.c.RevokeMessage(e.ctx, cmsgSingle, "m2")), 1002)
	cmsgEq(t, "type", e.message(cmsgSingle, "m2").ContentType, int32(constant.Text))
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestRevokeMessage_WaitsForTheSeqOfAJustSentMessage(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	sent := cmsgLog(cmsgSingle, cmsgSelf, 5)
	sent.Seq = 0
	e.seedMsgs(cmsgSingle, sent)
	done := make(chan error, 1)
	go func() { done <- e.c.RevokeMessage(e.ctx, cmsgSingle, "m5") }()
	// It asks for a sync, whose result fills the seq.
	select {
	case <-e.syncCh:
	case <-time.After(cmsgWait):
		t.Fatal("no sync was requested")
	}
	e.must(e.db.UpdateColumnsMessage(e.ctx, cmsgSingle, "m5", map[string]any{"seq": 5}))
	select {
	case err := <-done:
		e.must(err)
	case <-time.After(cmsgWait):
		t.Fatal("the message was not revoked")
	}
	cmsgEq(t, "seq", cmsgDecode[msg.RevokeMsgReq](t, e.api.bodies("/msg/revoke_msg")[0]).Seq, int64(5))
}

func TestRevokedTextIsRemovedFromMentionsAndQuotes(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	quoted := `"quoteMessage":{"clientMsgID":"m2","contentType":101,"textElem":{"content":"text 2"}}`
	e.seedMsgs(cmsgSingle, cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 4), constant.AtText, `{"text":"re","isAtSelf":true,`+quoted+`}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 5), constant.Quote, `{"text":"re",`+quoted+`}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 6), constant.AtText, `{"text":"without quote","isAtSelf":false}`))
	e.must(e.c.RevokeMessage(e.ctx, cmsgSingle, "m2"))
	mention := cmsgDecode[sdk_struct.AtTextElem](t, e.message(cmsgSingle, "m4").Content)
	cmsgEq(t, "text of the mention", mention.Text, "re")
	cmsgEq(t, "mentions me", mention.IsAtSelf, true)
	quote := cmsgDecode[sdk_struct.QuoteElem](t, e.message(cmsgSingle, "m5").Content)
	cmsgEq(t, "text of the quote", quote.Text, "re")
	for _, m := range []*sdk_struct.MsgStruct{mention.QuoteMessage, quote.QuoteMessage} {
		cmsgEq(t, "type", m.ContentType, int32(constant.RevokeNotification))
		if m.TextElem != nil || strings.Contains(m.Content, "text 2") {
			t.Errorf("quoted message = %+v", m)
		}
	}
	cmsgEq(t, "mention without quote", e.message(cmsgSingle, "m6").Content, `{"text":"without quote","isAtSelf":false}`)
}

func TestRevokeWhenTheUserLookupFails(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.api.fail("/user/get_users_info", 500, "down")
	e.notify(cmsgNotice(constant.RevokeNotification, &sdkws.RevokeMsgTips{RevokerUserID: "stranger", ConversationID: cmsgSingle, Seq: 1,
		SesstionType: constant.SingleChatType, ClientMsgID: "m1"}))
	cmsgEq(t, "type", e.message(cmsgSingle, "m1").ContentType, int32(constant.RevokeNotification))
}

func TestRevokedTextIsRemovedFromThePreviewOfAQuote(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	quote := cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 4), constant.Quote,
		`{"text":"re","quoteMessage":{"clientMsgID":"m2","contentType":101,"textElem":{"content":"text 2"}}}`)
	e.seedMsgs(cmsgSingle, quote)
	e.setLatest(cmsgSingle, quote)
	e.must(e.c.RevokeMessage(e.ctx, cmsgSingle, "m2"))
	cmsgEq(t, "stored quote", cmsgDecode[sdk_struct.QuoteElem](t, e.message(cmsgSingle, "m4").Content).QuoteMessage.ContentType, int32(constant.RevokeNotification))
	cmsgEq(t, "preview", e.latest(cmsgSingle).QuoteElem.QuoteMessage.ContentType, int32(constant.RevokeNotification))
	cmsgEq(t, "text in the preview", strings.Contains(e.conv(cmsgSingle).LatestMsg, "text 2"), false)
}

// KNOWN ISSUE, current behavior. A message the user deleted must not come back as the preview. The
// preview is taken from the newest row, including deleted ones.
func TestKnownIssue_RevokePutsADeletedMessageInThePreview(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.DeleteMessageFromLocalStorage(e.ctx, cmsgSingle, "m3"))
	cmsgEq(t, "preview after the deletion", e.latest(cmsgSingle).ClientMsgID, "m2")
	e.must(e.c.RevokeMessage(e.ctx, cmsgSingle, "m2"))
	cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, "m3")
}

// KNOWN ISSUE, current behavior. A revocation must be reported once, with a time in milliseconds.
// The revoker reports it at once with a time in seconds, and again when the server notice arrives.
func TestKnownIssue_RevokerIsToldTwiceWithDifferentTimeUnits(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.RevokeMessage(e.ctx, cmsgSingle, "m2"))
	now := time.Now().UnixMilli()
	e.notify(cmsgNotice(constant.RevokeNotification, &sdkws.RevokeMsgTips{ConversationID: cmsgSingle, Seq: 2, RevokerUserID: cmsgSelf,
		SesstionType: constant.SingleChatType, RevokeTime: now}))
	got := e.rec.of("Revoked")
	cmsgEq(t, "callbacks", len(got), 2)
	if at := cmsgDecode[sdk_struct.MessageRevoked](t, got[0]).RevokeTime; at > now/100 {
		t.Errorf("first time %d is in milliseconds, the issue looks fixed", at)
	}
	cmsgEq(t, "second time", cmsgDecode[sdk_struct.MessageRevoked](t, got[1]).RevokeTime, now)
}

func TestDeleteMessage_FromServerAndLocal(t *testing.T) {
	t.Parallel()
	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprint("local only ", local), func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			del := e.c.DeleteMessage
			if local {
				del = e.c.DeleteMessageFromLocalStorage
			}
			// An unread message that is not the preview.
			e.must(del(e.ctx, cmsgSingle, "m1"))
			cmsgEq(t, "status", e.message(cmsgSingle, "m1").Status, int32(constant.MsgStatusHasDeleted))
			cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
			cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, "m3")
			cmsgEq(t, "callback", cmsgIDs(t, e.rec.of("Deleted")), "m1")
			cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "3")
			// The preview.
			e.must(del(e.ctx, cmsgSingle, "m3"))
			cmsgEq(t, "new preview", e.latest(cmsgSingle).ClientMsgID, "m2")
			cmsgEq(t, "preview time", e.conv(cmsgSingle).LatestMsgSendTime, cmsgTime(2))
			cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(0))
			// The last message, an own one. The conversation stays in place without a preview.
			e.must(del(e.ctx, cmsgSingle, "m2"))
			cmsgEq(t, "no preview", e.conv(cmsgSingle).LatestMsg, "")
			cmsgEq(t, "kept time", e.conv(cmsgSingle).LatestMsgSendTime, cmsgTime(2))
			cmsgEq(t, "history", len(e.history(false, "", 10).MessageList), 0)

			calls := e.api.bodies("/msg/delete_msgs")
			if local {
				cmsgEq(t, "requests", len(calls), 0)
				return
			}
			cmsgEq(t, "requests", len(calls), 3)
			req := cmsgDecode[msg.DeleteMsgsReq](t, calls[1])
			if req.UserID != cmsgSelf || req.ConversationID != cmsgSingle || len(req.Seqs) != 1 || req.Seqs[0] != 3 || req.DeleteSyncOpt != nil {
				t.Errorf("request = %s", calls[1])
			}
		})
	}
}

func TestDeleteMessage_UnsentMessagesAreOnlyLocal(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	noSeq, failed := cmsgLog(cmsgSingle, cmsgSelf, 5), cmsgLog(cmsgSingle, cmsgSelf, 6)
	noSeq.Seq, failed.Status = 0, constant.MsgStatusSendFailed
	e.seedMsgs(cmsgSingle, noSeq, failed)
	e.must(e.c.DeleteMessage(e.ctx, cmsgSingle, "m5"))
	e.must(e.c.DeleteMessage(e.ctx, cmsgSingle, "m6"))
	cmsgEq(t, "requests", len(e.api.bodies("/msg/delete_msgs")), 0)
	cmsgEq(t, "callbacks", cmsgIDs(t, e.rec.of("Deleted")), "m5,m6")
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(2))
}

func TestDeleteMessage_FailuresChangeNothing(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	if e.c.DeleteMessage(e.ctx, cmsgSingle, "ghost") == nil || e.c.DeleteMessageFromLocalStorage(e.ctx, cmsgSingle, "ghost") == nil {
		t.Error("no error for an unknown message")
	}
	e.api.fail("/msg/delete_msgs", 500, "down")
	cmsgEq(t, "code", cmsgErrCode(e.c.DeleteMessage(e.ctx, cmsgSingle, "m1")), 500)
	cmsgEq(t, "status", e.message(cmsgSingle, "m1").Status, int32(constant.MsgStatusSendSuccess))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(2))
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestDeleteNotification(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.notify(cmsgNotice(constant.DeleteMsgsNotification, &sdkws.DeleteMsgsTips{UserID: cmsgSelf, ConversationID: cmsgSingle, Seqs: []int64{99, 3, 2}}))
	cmsgEq(t, "callbacks", cmsgIDs(t, e.rec.of("Deleted")), "m3,m2")
	cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, "m1")
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
	cmsgEq(t, "requests", len(e.api.bodies("/msg/delete_msgs")), 0)
}

// The notice of another device can arrive after a local deletion.
func TestDeletingTwiceChangesNothing(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.DeleteMessageFromLocalStorage(e.ctx, cmsgSingle, "m1"))
	e.notify(cmsgNotice(constant.DeleteMsgsNotification, &sdkws.DeleteMsgsTips{UserID: cmsgSelf, ConversationID: cmsgSingle, Seqs: []int64{1}}))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
	cmsgEq(t, "callbacks", cmsgIDs(t, e.rec.of("Deleted")), "m1")
}

func TestClearAndDeleteConversation(t *testing.T) {
	t.Parallel()
	for _, hide := range []bool{false, true} {
		t.Run(fmt.Sprint("hide ", hide), func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			e.must(e.db.SetConversationDraftDB(e.ctx, cmsgSingle, "draft"))
			clear := e.c.ClearConversationAndDeleteAllMsg
			if hide {
				clear = e.c.DeleteConversationAndDeleteAllMsg
			}
			// A missing conversation on the server is not an error.
			e.api.fail("/msg/clear_conversation_msg", 1004, "not found")
			e.must(clear(e.ctx, cmsgSingle))
			lc := e.conv(cmsgSingle)
			if lc.UnreadCount != 0 || lc.LatestMsg != "" || lc.DraftText != "" || lc.DraftTextTime != 0 {
				t.Errorf("conversation = %+v", lc)
			}
			cmsgEq(t, "messages", len(e.messages(cmsgSingle)), 0)
			cmsgEq(t, "other conversation", len(e.messages(cmsgGroup)), 3)
			list, err := e.c.GetAllConversationList(e.ctx)
			e.must(err)
			cmsgEq(t, "visible", len(list), map[bool]int{false: 2, true: 1}[hide])
			req := cmsgDecode[msg.ClearConversationsMsgReq](t, e.api.bodies("/msg/clear_conversation_msg")[0])
			if req.UserID != cmsgSelf || strings.Join(req.ConversationIDs, ",") != cmsgSingle {
				t.Errorf("request = %+v", &req)
			}
			cmsgEq(t, "read position", cmsgDecode[msg.SetConversationHasReadSeqReq](t, e.api.bodies("/msg/set_conversation_has_read_seq")[0]).HasReadSeq, int64(3))
			cmsgEq(t, "events", strings.Join(e.rec.names(), ","), "ConversationChanged,TotalUnread")
			cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "2")
			cmsgEq(t, "reported conversations", len(e.lastConvs("ConversationChanged")), map[bool]int{false: 1}[hide])
		})
	}
}

func TestClearConversation_FailuresKeepMessages(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	if e.c.ClearConversationAndDeleteAllMsg(e.ctx, "si_a_b") == nil {
		t.Error("no error for an unknown conversation")
	}
	e.api.fail("/msg/clear_conversation_msg", 500, "down")
	cmsgEq(t, "code", cmsgErrCode(e.c.ClearConversationAndDeleteAllMsg(e.ctx, cmsgSingle)), 500)
	cmsgEq(t, "code of delete", cmsgErrCode(e.c.DeleteConversationAndDeleteAllMsg(e.ctx, cmsgSingle)), 500)
	cmsgEq(t, "messages", len(e.messages(cmsgSingle)), 3)
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(2))
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestClearNotification(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.notify(cmsgNotice(constant.ClearConversationNotification, &sdkws.ClearConversationTips{UserID: cmsgSelf, ConversationIDs: []string{cmsgSingle, cmsgGroup}}))
	for _, id := range []string{cmsgSingle, cmsgGroup} {
		cmsgEq(t, "messages of "+id, len(e.messages(id)), 0)
		cmsgEq(t, "unread of "+id, e.conv(id).UnreadCount, int32(0))
	}
	cmsgEq(t, "changed", len(e.lastConvs("ConversationChanged")), 2)
	cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "0")
	cmsgEq(t, "clear requests", len(e.api.bodies("/msg/clear_conversation_msg")), 0)
}

func TestDeleteAllMessages(t *testing.T) {
	t.Parallel()
	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprint("local only ", local), func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			del, requests, rows := e.c.DeleteAllMsgFromLocalAndServer, 1, 0
			if local {
				// Local only: rows stay as placeholders, so they are not pulled again.
				del, requests, rows = e.c.DeleteAllMessageFromLocalStorage, 0, 3
			}
			e.must(del(e.ctx))
			cmsgEq(t, "requests", len(e.api.bodies("/msg/user_clear_all_msg")), requests)
			for _, id := range []string{cmsgSingle, cmsgGroup} {
				list := e.messages(id)
				cmsgEq(t, "rows", len(list), rows)
				for _, r := range list {
					cmsgEq(t, "status", r.Status, int32(constant.MsgStatusHasDeleted))
				}
				lc := e.conv(id)
				if lc.UnreadCount != 0 || lc.LatestMsg != "" || lc.LatestMsgSendTime == 0 {
					t.Errorf("conversation = %+v", lc)
				}
			}
			cmsgEq(t, "changed", len(e.lastConvs("ConversationChanged")), 2)
			cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "0")
		})
	}
	t.Run("server error", func(t *testing.T) {
		t.Parallel()
		e := cmsgRevokeEnv(t)
		e.api.fail("/msg/user_clear_all_msg", 500, "down")
		cmsgEq(t, "code", cmsgErrCode(e.c.DeleteAllMsgFromLocalAndServer(e.ctx)), 500)
		cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 3)
		cmsgEq(t, "events", len(e.rec.names()), 0)
	})
}

func TestDeleteAllCoversHiddenConversations(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.HideConversation(e.ctx, cmsgSingle))
	e.rec.reset()
	e.must(e.c.DeleteAllMessageFromLocalStorage(e.ctx))
	cmsgEq(t, "messages", len(e.history(false, "", 10).MessageList), 0)
	cmsgEq(t, "still hidden", e.conv(cmsgSingle).LatestMsgSendTime, int64(0))
	cmsgEq(t, "changed", len(e.lastConvs("ConversationChanged")), 1)
}

func TestDeleteAllLocalNeedsNoServer(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.api.fail("/msg/set_conversation_has_read_seq", 500, "down")
	e.must(e.c.DeleteAllMessageFromLocalStorage(e.ctx))
	cmsgEq(t, "messages", len(e.history(false, "", 10).MessageList), 0)
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(0))
}
