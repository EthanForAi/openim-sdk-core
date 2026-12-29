package conversation_msg

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

const cmsgReadRoute = "/msg/mark_conversation_as_read"

func cmsgReadNotice(user, conv string, hasReadSeq int64, seqs ...int64) *sdkws.MsgData {
	return cmsgNotice(constant.HasReadReceipt, &sdkws.MarkAsReadTips{MarkAsReadUserID: user, ConversationID: conv, HasReadSeq: hasReadSeq, Seqs: seqs})
}

func (e *cmsgEnv) readIDs(convID string) string {
	e.t.Helper()
	var ids []string
	for _, m := range e.messages(convID) {
		if m.IsRead {
			ids = append(ids, m.ClientMsgID)
		}
	}
	return strings.Join(ids, ",")
}

func TestMarkConversationAsRead(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		conv, seqs, read string
	}{{cmsgSingle, "[1 3]", "m1,m3"}, {cmsgGroup, "[]", ""}} {
		t.Run(tt.conv, func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			e.must(e.c.MarkConversationMessageAsRead(e.ctx, tt.conv))
			req := cmsgDecode[msg.MarkConversationAsReadReq](t, e.api.bodies(cmsgReadRoute)[0])
			if req.UserID != cmsgSelf || req.ConversationID != tt.conv || req.HasReadSeq != 3 {
				t.Errorf("request = %+v", &req)
			}
			cmsgEq(t, "seqs", fmt.Sprint(req.Seqs), tt.seqs)
			cmsgEq(t, "read messages", e.readIDs(tt.conv), tt.read)
			cmsgEq(t, "unread", e.conv(tt.conv).UnreadCount, int32(0))
			cmsgEq(t, "preview is read", e.latest(tt.conv).IsRead, true)
			cmsgEq(t, "changed", e.lastConvs("ConversationChanged")[tt.conv].UnreadCount, int32(0))
			cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "2")
			// Nothing is left to read.
			e.must(e.c.MarkConversationMessageAsRead(e.ctx, tt.conv))
			cmsgEq(t, "requests", len(e.api.bodies(cmsgReadRoute)), 1)
		})
	}
}

func TestMarkConversationAsRead_NothingLeftToMark(t *testing.T) {
	t.Parallel()
	// The number is wrong, all messages are read already. It must be cleared all the same.
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 5 })
	row, own := cmsgLog(cmsgSingle, cmsgPeer, 1), cmsgLog(cmsgSingle, cmsgSelf, 2)
	row.IsRead = true
	e.seedMsgs(cmsgSingle, row, own)
	e.setLatest(cmsgSingle, own)
	e.must(e.c.MarkConversationMessageAsRead(e.ctx, cmsgSingle))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(0))
	req := cmsgDecode[msg.MarkConversationAsReadReq](t, e.api.bodies(cmsgReadRoute)[0])
	if req.HasReadSeq != 2 || len(req.Seqs) != 0 {
		t.Errorf("request = %+v", &req)
	}
	// The preview is an own message, only the peer can read it.
	cmsgEq(t, "own preview is read", e.latest(cmsgSingle).IsRead, false)
}

func TestMarkConversationAsRead_Failures(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	if e.c.MarkConversationMessageAsRead(e.ctx, "si_a_b") == nil {
		t.Error("no error for an unknown conversation")
	}
	e.api.fail(cmsgReadRoute, 500, "down")
	for _, id := range []string{cmsgSingle, cmsgGroup} {
		cmsgEq(t, "code", cmsgErrCode(e.c.MarkConversationMessageAsRead(e.ctx, id)), 500)
		cmsgEq(t, "unread", e.conv(id).UnreadCount, int32(2))
		cmsgEq(t, "read messages", e.readIDs(id), "")
	}
	e.seedConv("si_u_other_u_self", func(lc *model_struct.LocalConversation) { lc.UserID, lc.UnreadCount = cmsgOther, 1 })
	own := cmsgLog(cmsgSingle, cmsgSelf, 9)
	own.RecvID = cmsgOther
	e.seedMsgs("si_u_other_u_self", own)
	cmsgEq(t, "code without messages to mark", cmsgErrCode(e.c.MarkConversationMessageAsRead(e.ctx, "si_u_other_u_self")), 500)
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestMarkAllConversationsAsRead(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.MarkAllConversationMessageAsRead(e.ctx))
	n, err := e.c.GetTotalUnreadMsgCount(e.ctx)
	e.must(err)
	cmsgEq(t, "total", n, int32(0))
	cmsgEq(t, "requests", len(e.api.bodies(cmsgReadRoute)), 2)
	e.must(e.c.MarkAllConversationMessageAsRead(e.ctx))
	cmsgEq(t, "requests without unread messages", len(e.api.bodies(cmsgReadRoute)), 2)
}

// A conversation synced from the server has an unread number before its message table exists.
func TestMarkConversationWithoutStoredMessagesAsRead(t *testing.T) {
	t.Parallel()
	for _, id := range []string{cmsgSingle, cmsgGroup} {
		for _, serverSeq := range []int64{0, 7} {
			e := newCmsgEnv(t)
			e.seedConv(id, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 5 })
			e.c.maxSeqRecorder.Set(id, serverSeq)
			e.must(e.c.MarkConversationMessageAsRead(e.ctx, id))
			cmsgEq(t, "unread", e.conv(id).UnreadCount, int32(0))
			want := "[]"
			if serverSeq > 0 {
				want = fmt.Sprintf("[%d]", serverSeq)
			}
			var seqs []any
			for _, b := range e.api.bodies(cmsgReadRoute) {
				var req struct{ HasReadSeq int64 }
				e.must(json.Unmarshal([]byte(b), &req))
				seqs = append(seqs, req.HasReadSeq)
			}
			cmsgEq(t, "seq sent to the server", fmt.Sprint(seqs), want)
		}
	}
	e := newCmsgEnv(t)
	for _, id := range []string{cmsgSingle, cmsgGroup} {
		e.seedConv(id, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 5 })
	}
	e.must(e.c.MarkAllConversationMessageAsRead(e.ctx))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount+e.conv(cmsgGroup).UnreadCount, int32(0))
}

func TestMarkMessagesAsRead(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	noSeq := cmsgLog(cmsgSingle, cmsgPeer, 0)
	e.seedMsgs(cmsgSingle, noSeq)
	const route = "/msg/mark_msgs_as_read"
	// Own messages, messages without a seq and unknown ones are left out.
	e.must(e.c.MarkMessagesAsReadByMsgID(e.ctx, cmsgSingle, []string{"m1", "m2", "m0", "ghost"}))
	req := cmsgDecode[msg.MarkMsgsAsReadReq](t, e.api.bodies(route)[0])
	if req.UserID != cmsgSelf || req.ConversationID != cmsgSingle || fmt.Sprint(req.Seqs) != "[1]" {
		t.Errorf("request = %+v", &req)
	}
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
	cmsgEq(t, "read messages", e.readIDs(cmsgSingle), "m1")
	if cmsgDecode[sdk_struct.AttachedInfoElem](t, e.message(cmsgSingle, "m1").AttachedInfo).HasReadTime == 0 {
		t.Error("no read time")
	}
	cmsgEq(t, "preview is read", e.latest(cmsgSingle).IsRead, false)
	cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "3")
	// The newest message updates the preview.
	e.must(e.c.MarkMessagesAsReadByMsgID(e.ctx, cmsgSingle, []string{"m3"}))
	cmsgEq(t, "preview is read", e.latest(cmsgSingle).IsRead, true)
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(0))
	// Nothing to do.
	for _, ids := range [][]string{nil, {"ghost"}, {"m3"}, {"m2"}} {
		e.must(e.c.MarkMessagesAsReadByMsgID(e.ctx, cmsgSingle, ids))
	}
	cmsgEq(t, "requests", len(e.api.bodies(route)), 2)
}

func TestMarkMessagesAsRead_Failures(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	if e.c.MarkMessagesAsReadByMsgID(e.ctx, "si_a_b", []string{"m1"}) == nil {
		t.Error("no error for an unknown conversation")
	}
	e.api.fail("/msg/mark_msgs_as_read", 500, "down")
	cmsgEq(t, "code", cmsgErrCode(e.c.MarkMessagesAsReadByMsgID(e.ctx, cmsgSingle, []string{"m1"})), 500)
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(2))
	cmsgEq(t, "read messages", e.readIDs(cmsgSingle), "")
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestReadReceipt_FromThePeer(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	last := cmsgLog(cmsgSingle, cmsgSelf, 4)
	last.AttachedInfo = `{"isPrivateChat":true,"burnDuration":30}`
	e.seedMsgs(cmsgSingle, last)
	e.setLatest(cmsgSingle, last)
	notice := cmsgReadNotice(cmsgPeer, cmsgSingle, 4, 2, 4, 99)
	e.notify(notice)
	got := cmsgDecode[[]*sdk_struct.MessageReceipt](t, e.rec.of("ReadReceipt")[0])
	sort.Strings(got[0].MsgIDList)
	if len(got) != 1 || got[0].UserID != cmsgPeer || strings.Join(got[0].MsgIDList, ",") != "m2,m4" || got[0].ReadTime != notice.SendTime || got[0].SessionType != constant.SingleChatType {
		t.Errorf("receipts = %s", e.rec.of("ReadReceipt")[0])
	}
	cmsgEq(t, "read messages", e.readIDs(cmsgSingle), "m2,m4")
	attached := cmsgDecode[sdk_struct.AttachedInfoElem](t, e.message(cmsgSingle, "m4").AttachedInfo)
	if attached.HasReadTime != notice.SendTime || !attached.IsPrivateChat || attached.BurnDuration != 30 {
		t.Errorf("attached info = %+v", attached)
	}
	e.pump()
	cmsgEq(t, "preview is read", e.latest(cmsgSingle).IsRead, true)
	cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 1)
	cmsgEq(t, "own unread number", e.conv(cmsgSingle).UnreadCount, int32(2))
}

func TestReadReceipt_Ignored(t *testing.T) {
	t.Parallel()
	for name, m := range map[string]*sdkws.MsgData{
		"no seqs":              cmsgReadNotice(cmsgPeer, cmsgSingle, 3),
		"unknown conversation": cmsgReadNotice(cmsgPeer, "si_a_b", 3, 2),
		"member of a group":    cmsgReadNotice(cmsgPeer, cmsgGroup, 3, 2),
		"invalid content":      {ContentType: constant.HasReadReceipt, Content: []byte("{")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			e.notify(m)
			e.pump()
			cmsgEq(t, "events", len(e.rec.names()), 0)
			cmsgEq(t, "read messages", e.readIDs(cmsgSingle)+e.readIDs(cmsgGroup), "")
		})
	}
}

func TestReadFromAnotherDevice_BadNotices(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	// The number of messages on the server is not known yet.
	e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 1, 1))
	cmsgEq(t, "unread without a known maximum", e.conv(cmsgSingle).UnreadCount, int32(2))
	e.c.maxSeqRecorder.Set(cmsgSingle, 3)
	e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 99, 99))
	cmsgEq(t, "unread for an unknown message", e.conv(cmsgSingle).UnreadCount, int32(2))
	// The maximum is behind the read position.
	e.c.maxSeqRecorder.Set(cmsgSingle, 2)
	e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 3, 3))
	cmsgEq(t, "unread below zero", e.conv(cmsgSingle).UnreadCount, int32(0))
}

func TestReadFromAnotherDevice(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		conv    string
		has     int64
		seqs    []int64
		unread  int32
		read    string
		preview bool
	}{
		{"everything in a single chat", cmsgSingle, 3, []int64{1, 3}, 0, "m1,m3", true},
		{"group", cmsgGroup, 3, nil, 0, "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := cmsgRevokeEnv(t)
			e.c.maxSeqRecorder.Set(tt.conv, 3)
			e.notify(cmsgReadNotice(cmsgSelf, tt.conv, tt.has, tt.seqs...))
			cmsgEq(t, "unread", e.conv(tt.conv).UnreadCount, tt.unread)
			cmsgEq(t, "read messages", e.readIDs(tt.conv), tt.read)
			cmsgEq(t, "preview is read", e.latest(tt.conv).IsRead, tt.preview)
			cmsgEq(t, "receipts", len(e.rec.of("ReadReceipt")), 0)
			cmsgEq(t, "changed", e.lastConvs("ConversationChanged")[tt.conv].UnreadCount, tt.unread)
			cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "2")
		})
	}
	t.Run("new messages after the read position stay unread", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t)
		e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 1), cmsgData(cmsgSingle, cmsgPeer, 2), cmsgData(cmsgSingle, cmsgPeer, 3))
		e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 2, 1, 2))
		cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
		cmsgEq(t, "read messages", e.readIDs(cmsgSingle), "m1,m2")
		cmsgEq(t, "preview is read", e.latest(cmsgSingle).IsRead, false)
	})
	t.Run("own read notice is repeated", func(t *testing.T) {
		t.Parallel()
		e := cmsgRevokeEnv(t)
		e.must(e.c.MarkConversationMessageAsRead(e.ctx, cmsgSingle))
		e.rec.reset()
		e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 3, 1, 3))
		cmsgEq(t, "events", len(e.rec.names()), 0)
	})
}

// KNOWN ISSUE, current behavior. A read notice must leave the messages after its position unread. In
// a group the number is always set to 0, so a message that arrived in between looks read.
func TestKnownIssue_GroupReadNoticeClearsNewerMessages(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.receive(cmsgGroup, cmsgData(cmsgGroup, cmsgPeer, 1), cmsgData(cmsgGroup, cmsgPeer, 2))
	e.notify(cmsgReadNotice(cmsgSelf, cmsgGroup, 1))
	cmsgEq(t, "unread", e.conv(cmsgGroup).UnreadCount, int32(0))
}

// KNOWN ISSUE, current behavior. Four messages arrived, seq 2 is an own one. After reading up to seq
// 3 on another device one message is unread. The recorder counts messages of others instead of
// keeping the highest seq, so the number becomes 0.
func TestKnownIssue_OwnMessagesBreakUnreadAfterReadElsewhere(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for seq, from := range []string{cmsgPeer, cmsgSelf, cmsgPeer, cmsgPeer} {
		e.receive(cmsgSingle, cmsgData(cmsgSingle, from, int64(seq+1)))
	}
	cmsgEq(t, "unread before", e.conv(cmsgSingle).UnreadCount, int32(3))
	e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 3, 1, 3))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(0))
}

// KNOWN ISSUE, current behavior. Reading elsewhere must clear the unread number even when no message
// has to be marked. The server sends such a notice without seqs, for example after clearing a
// conversation, and it is dropped.
func TestKnownIssue_ReadNoticeWithoutSeqsKeepsUnread(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.c.maxSeqRecorder.Set(cmsgSingle, 3)
	e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 3))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(2))
}

// KNOWN ISSUE, current behavior. Reading elsewhere must be applied although the last message is an own
// one that the peer has read. The notice is taken as a repeated one and dropped.
func TestKnownIssue_ReadNoticeIsDroppedAfterAReadOwnMessage(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.c.maxSeqRecorder.Set(cmsgSingle, 4)
	own := cmsgLog(cmsgSingle, cmsgSelf, 4)
	own.IsRead = true
	e.seedMsgs(cmsgSingle, own)
	e.notify(cmsgReadNotice(cmsgSelf, cmsgSingle, 4, 1, 3))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(2))
	cmsgEq(t, "read messages", e.readIDs(cmsgSingle), "m4")
}

// KNOWN ISSUE, current behavior. A receipt must mark the message in any case. When the conversation
// has no preview, for example after it was hidden, the receipt is lost.
func TestKnownIssue_ReceiptIsLostForAHiddenConversation(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.c.HideConversation(e.ctx, cmsgSingle))
	e.notify(cmsgReadNotice(cmsgPeer, cmsgSingle, 2, 2))
	cmsgEq(t, "read messages", e.readIDs(cmsgSingle), "")
	cmsgEq(t, "receipts", len(e.rec.of("ReadReceipt")), 0)
}

func TestTyping_Send(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	e.seedConv(cmsgSingle, nil)
	e.seedConv(cmsgGroup, nil)
	change := func(conv string, focus bool) {
		t.Helper()
		e.must(e.c.ChangeInputStates(e.ctx, conv, focus))
	}
	change(cmsgSingle, false) // never started, nothing to end
	cmsgEq(t, "messages before typing", len(e.ws.sent(t)), 0)
	change(cmsgSingle, true)
	change(cmsgSingle, true) // sent recently
	change(cmsgSingle, false)
	change(cmsgSingle, false)
	change(cmsgSingle, true)
	change(cmsgGroup, true)
	var got []string
	for _, m := range e.ws.sent(t) {
		got = append(got, m.RecvID+m.GroupID+string(m.Content))
		cmsgEq(t, "type", m.ContentType, int32(constant.Typing))
		for _, o := range []string{constant.IsHistory, constant.IsPersistent, constant.IsSenderSync, constant.IsConversationUpdate,
			constant.IsSenderConversationUpdate, constant.IsUnreadCount, constant.IsOfflinePush} {
			if v, ok := m.Options[o]; !ok || v {
				t.Errorf("option %s is on", o)
			}
		}
	}
	yes, no := `{"msgTips":"yes"}`, `{"msgTips":"no"}`
	cmsgEq(t, "messages", strings.Join(got, " "), "u_peer"+yes+" u_peer"+no+" u_peer"+yes+" g1"+yes)
	cmsgEq(t, "session of the group", e.ws.sent(t)[3].SessionType, int32(constant.ReadGroupChatType))
}

func TestTyping_SendFailures(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	cmsgEq(t, "no conversation ID", cmsgErrCode(e.c.ChangeInputStates(e.ctx, "", true)), errs.ArgsError)
	if e.c.ChangeInputStates(e.ctx, "si_a_b", true) == nil {
		t.Error("no error for an unknown conversation")
	}
	e.seedConv(cmsgSingle, nil)
	e.ws.fail(constant.SendMsg, 1301, "blocked")
	cmsgEq(t, "code", cmsgErrCode(e.c.ChangeInputStates(e.ctx, cmsgSingle, true)), 1301)
	// A failed notice can be sent again at once.
	e.acceptSends()
	e.must(e.c.ChangeInputStates(e.ctx, cmsgSingle, true))
	cmsgEq(t, "requests", len(e.ws.requests(constant.SendMsg)), 2)
}

func cmsgTyping(conv, from string, platform int32, tip string) *sdkws.MsgData {
	m := cmsgSetOptions(cmsgData(conv, from, 0), constant.IsHistory, constant.IsPersistent, constant.IsUnreadCount, constant.IsConversationUpdate)
	m.ContentType, m.SenderPlatformID, m.Content = constant.Typing, platform, []byte(`{"msgTips":"`+tip+`"}`)
	return m
}

func TestTyping_Receive(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	states := func(conv, user string) string {
		got, err := e.c.GetInputStates(e.ctx, conv, user)
		e.must(err)
		return fmt.Sprint(got)
	}
	cmsgEq(t, "at the start", states(cmsgSingle, cmsgPeer), "[]")
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgPeer, 1, "yes"))
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgPeer, 1, "yes")) // repeated
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgPeer, 5, "yes"))
	e.receive(cmsgGroup, cmsgTyping(cmsgGroup, cmsgOther, 2, "yes"))
	// Ignored ones.
	bad := cmsgTyping(cmsgSingle, cmsgPeer, 2, "yes")
	bad.Content = []byte("{")
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgSelf, 1, "yes"))
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgPeer, 999, "yes"))
	e.receive(cmsgSingle, bad)
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgOther, 1, "no"))
	cmsgEq(t, "peer", states(cmsgSingle, cmsgPeer), "[1 5]")
	cmsgEq(t, "group member", states(cmsgGroup, cmsgOther), "[2]")
	cmsgEq(t, "group member in the single chat", states(cmsgSingle, cmsgOther), "[]")

	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgPeer, 1, "no"))
	cmsgEq(t, "one platform stopped", states(cmsgSingle, cmsgPeer), "[5]")
	var events []string
	for _, s := range e.rec.of("InputStatus") {
		d := cmsgDecode[InputStatesChangedData](t, s)
		events = append(events, fmt.Sprint(d.ConversationID, d.UserID, d.PlatformIDs))
	}
	cmsgEq(t, "events", strings.Join(events, " "), "si_u_peer_u_selfu_peer[1] si_u_peer_u_selfu_peer[1 5] sg_g1u_other[2] si_u_peer_u_selfu_peer[5]")
	cmsgEq(t, "messages", len(e.rec.of("RecvNew"))+len(e.rec.of("RecvOnlineOnly")), 0)
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 0)
}

func TestTyping_EndsWhenNothingMoreArrives(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.receive(cmsgSingle, cmsgTyping(cmsgSingle, cmsgPeer, 1, "yes"))
	key := e.c.typing.getStateKey(cmsgSingle, cmsgPeer, 1)
	_, until, ok := e.c.typing.state.GetWithExpiration(key)
	if !ok || until.IsZero() {
		t.Fatal("the state has no end")
	}
	e.rec.reset()
	e.c.typing.state.Set(key, struct{}{}, 1) // already over
	cmsgEventually(t, "the state to expire", func() bool {
		list, _ := e.c.GetInputStates(e.ctx, cmsgSingle, cmsgPeer)
		return len(list) == 0
	})
	e.c.typing.state.DeleteExpired()
	cmsgEq(t, "platforms", len(cmsgDecode[InputStatesChangedData](t, e.rec.of("InputStatus")[0]).PlatformIDs), 0)
}

func TestTypingStatusUpdate(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	e.must(e.c.TypingStatusUpdate(e.ctx, cmsgPeer, "yes"))
	m := e.ws.sent(t)[0]
	if m.RecvID != cmsgPeer || m.ContentType != constant.Typing || string(m.Content) != `{"msgTips":"yes"}` || m.SessionType != constant.SingleChatType {
		t.Errorf("message = %+v", m)
	}
	cmsgEq(t, "history", m.Options[constant.IsHistory], false)
	if e.c.TypingStatusUpdate(e.ctx, "", "yes") == nil {
		t.Error("no error without a receiver")
	}
	e.ws.on(constant.SendMsg, func([]byte) (proto.Message, error) { return nil, errs.NewCodeError(1301, "blocked") })
	cmsgEq(t, "code", cmsgErrCode(e.c.TypingStatusUpdate(e.ctx, cmsgPeer, "no")), 1301)
}
