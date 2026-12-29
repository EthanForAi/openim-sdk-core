package conversation_msg

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
)

// cmsgIDs lists the client message IDs of message callbacks.
func cmsgIDs(t testing.TB, events []string) string {
	t.Helper()
	var ids []string
	for _, s := range events {
		ids = append(ids, cmsgDecode[sdk_struct.MsgStruct](t, s).ClientMsgID)
	}
	return strings.Join(ids, ",")
}

// lastConvs decodes the conversations of the last event with this name.
func (e *cmsgEnv) lastConvs(name string) map[string]*model_struct.LocalConversation {
	e.t.Helper()
	events := e.rec.of(name)
	if len(events) == 0 {
		e.t.Fatalf("no %s event, got %v", name, e.rec.names())
	}
	out := map[string]*model_struct.LocalConversation{}
	for _, lc := range cmsgDecode[[]*model_struct.LocalConversation](e.t, events[len(events)-1]) {
		out[lc.ConversationID] = lc
	}
	return out
}

func cmsgSetOptions(m *sdkws.MsgData, off ...string) *sdkws.MsgData {
	m.Options = map[string]bool{}
	for _, o := range off {
		m.Options[o] = false
	}
	return m
}

func TestReceive_NewSingleConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	// Callbacks and the preview follow the send time, not the seq.
	first := cmsgData(cmsgSingle, cmsgPeer, 1)
	first.SendTime = cmsgTime(3)
	e.receive(cmsgSingle, first, cmsgData(cmsgSingle, cmsgPeer, 2))
	lc := e.conv(cmsgSingle)
	if lc.UserID != cmsgPeer || lc.ShowName != "Peer" || lc.FaceURL != "peer.png" || lc.ConversationType != constant.SingleChatType {
		t.Errorf("conversation = %+v", lc)
	}
	cmsgEq(t, "unread", lc.UnreadCount, int32(2))
	cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, "m1")
	cmsgEq(t, "preview time", lc.LatestMsgSendTime, cmsgTime(3))
	cmsgEq(t, "callbacks", cmsgIDs(t, e.rec.of("RecvNew")), "m2,m1")
	cmsgEq(t, "event order", strings.Join(e.rec.names(), ","), "RecvNew,RecvNew,NewConversation,TotalUnread")
	cmsgEq(t, "new conversation", e.lastConvs("NewConversation")[cmsgSingle].UnreadCount, int32(2))
	cmsgEq(t, "total unread", e.rec.of("TotalUnread")[0], "2")
	row := e.message(cmsgSingle, "m1")
	if row.Seq != 1 || row.Content != `{"content":"text 1"}` || row.SendID != cmsgPeer || row.Status != constant.MsgStatusSendSuccess || row.IsRead {
		t.Errorf("row = %+v", row)
	}
}

func TestReceive_ExistingConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 5))
	e.rec.reset()

	// A newer message moves the preview.
	e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 6))
	lc := e.lastConvs("ConversationChanged")[cmsgSingle]
	cmsgEq(t, "unread", lc.UnreadCount, int32(2))
	cmsgEq(t, "stored unread", e.conv(cmsgSingle).UnreadCount, int32(2))
	cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, "m6")
	cmsgEq(t, "new conversation events", len(e.rec.of("NewConversation")), 0)
	// The sender is shown as in the conversation.
	cmsgEq(t, "nickname", e.message(cmsgSingle, "m6").SenderNickname, "Peer")
	cmsgEq(t, "avatar", e.message(cmsgSingle, "m6").SenderFaceURL, "peer.png")

	// A message with an older send time counts as unread but does not become the preview.
	late := cmsgData(cmsgSingle, cmsgPeer, 7)
	late.SendTime = cmsgTime(1)
	e.receive(cmsgSingle, late)
	cmsgEq(t, "unread after a late message", e.conv(cmsgSingle).UnreadCount, int32(3))
	cmsgEq(t, "preview after a late message", e.latest(cmsgSingle).ClientMsgID, "m6")
}

func TestReceive_GroupMessage(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.receive(cmsgGroup, cmsgData(cmsgGroup, cmsgPeer, 1))
	lc := e.conv(cmsgGroup)
	if lc.GroupID != cmsgGroupID || lc.ShowName != "Group" || lc.FaceURL != "group.png" || lc.UnreadCount != 1 || lc.UserID != "" {
		t.Errorf("conversation = %+v", lc)
	}
	e.receive(cmsgGroup, cmsgData(cmsgGroup, cmsgOther, 2), cmsgData(cmsgGroup, cmsgSelf, 3))
	cmsgEq(t, "nickname in the group", e.message(cmsgGroup, "m2").SenderNickname, "OtherInGroup")
	cmsgEq(t, "avatar in the group", e.message(cmsgGroup, "m2").SenderFaceURL, "o.png")
	cmsgEq(t, "own nickname in the group", e.message(cmsgGroup, "m3").SenderNickname, "SelfInGroup")
	cmsgEq(t, "stored group ID", e.message(cmsgGroup, "m2").RecvID, cmsgGroupID)
	cmsgEq(t, "unread", e.conv(cmsgGroup).UnreadCount, int32(2))
}

func TestReceive_GroupSenderWhoLeft(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedGroup(constant.WorkingGroup, &model_struct.LocalGroupMember{UserID: cmsgSelf, Nickname: "SelfInGroup", FaceURL: "s.png"})
	e.seedConv(cmsgGroup, nil)
	e.receive(cmsgGroup, cmsgData(cmsgGroup, cmsgOther, 1), cmsgData(cmsgGroup, "unknown", 2))
	cmsgEq(t, "former member", e.message(cmsgGroup, "m1").SenderNickname, "Other")
	cmsgEq(t, "unknown user keeps the name in the message", e.message(cmsgGroup, "m2").SenderNickname, "N-unknown")
}

func TestReceive_NotificationConversation(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	id := "sn_u_peer_u_self"
	m := cmsgData(id, cmsgPeer, 1)
	m.SessionType, m.ContentType, m.Content = constant.NotificationChatType, cmsgOANotice, []byte(`{"detail":"d"}`)
	e.receive(id, m)
	lc := e.conv(id)
	if lc.UserID != cmsgPeer || lc.ShowName != "Peer" || lc.ConversationType != constant.NotificationChatType || lc.UnreadCount != 1 {
		t.Errorf("conversation = %+v", lc)
	}
	cmsgEq(t, "detail", cmsgDecode[sdk_struct.MsgStruct](t, e.rec.of("RecvNew")[0]).NotificationElem.Detail, "d")
}

func TestReceive_OwnMessageFromAnotherDevice(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, convID string
	}{{"single", cmsgSingle}, {"group", cmsgGroup}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.seedStdGroup()
			e.receive(tt.convID, cmsgData(tt.convID, cmsgSelf, 1))
			lc := e.conv(tt.convID)
			cmsgEq(t, "unread", lc.UnreadCount, int32(0))
			cmsgEq(t, "preview", e.latest(tt.convID).ClientMsgID, "m1")
			if tt.convID == cmsgSingle {
				cmsgEq(t, "peer", lc.UserID, cmsgPeer)
			} else {
				cmsgEq(t, "group", lc.GroupID, cmsgGroupID)
			}
			cmsgEq(t, "callback", cmsgIDs(t, e.rec.of("RecvNew")), "m1")
			cmsgEq(t, "total unread events", len(e.rec.of("TotalUnread")), 0)
			cmsgEq(t, "stored seq", e.message(tt.convID, "m1").Seq, int64(1))
			// Later own messages carry the current profile.
			e.receive(tt.convID, cmsgData(tt.convID, cmsgSelf, 2))
			want := "Self"
			if tt.convID == cmsgGroup {
				want = "SelfInGroup"
			}
			cmsgEq(t, "nickname", e.message(tt.convID, "m2").SenderNickname, want)
		})
	}
}

func TestReceive_OwnMessageSentFromHereGetsItsSeq(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	local := cmsgLog(cmsgSingle, cmsgSelf, 3)
	local.Seq, local.ServerMsgID, local.SendTime, local.Status = 0, "", cmsgTime(2), constant.MsgStatusSending
	e.seedMsgs(cmsgSingle, local)
	e.seedConv(cmsgSingle, nil)
	e.setLatest(cmsgSingle, local)
	e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgSelf, 3))
	row := e.message(cmsgSingle, "m3")
	if row.Seq != 3 || row.ServerMsgID != "s3" || row.SendTime != cmsgTime(3) || row.Status != constant.MsgStatusSendSuccess {
		t.Errorf("row = %+v", row)
	}
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 1)
	cmsgEq(t, "receive callbacks", len(e.rec.of("RecvNew")), 0)
	cmsgEq(t, "preview seq", e.latest(cmsgSingle).Seq, int64(3))
	cmsgEq(t, "changed events", len(e.rec.of("ConversationChanged")), 1)
}

func TestReceive_OwnMessageThatMustNotUpdateTheConversationIsFiltered(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	local := cmsgLog(cmsgSingle, cmsgSelf, 3)
	local.Seq = 0
	e.seedMsgs(cmsgSingle, local)
	e.seedConv(cmsgSingle, nil)
	e.receive(cmsgSingle, cmsgSetOptions(cmsgData(cmsgSingle, cmsgSelf, 3), constant.IsConversationUpdate))
	cmsgEq(t, "status", e.message(cmsgSingle, "m3").Status, int32(constant.MsgStatusFiltered))
	cmsgEq(t, "seq", e.message(cmsgSingle, "m3").Seq, int64(3))
}

func TestReceive_RepeatedMessagesBecomePlaceholders(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		from   string
		seq    int64
		prefix string
	}{
		{"same seq from the peer", cmsgPeer, 1, "[SEQ_DUP]m1_"},
		{"new seq from the peer", cmsgPeer, 2, "[CLIENT_DUP]m1_"},
		{"same seq from self", cmsgSelf, 1, "[SEQ_DUP]m1_"},
		{"new seq from self", cmsgSelf, 2, "[CLIENT_DUP]m1_"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.receive(cmsgSingle, cmsgData(cmsgSingle, tt.from, 1))
			before := *e.conv(cmsgSingle)
			e.rec.reset()
			again := cmsgData(cmsgSingle, tt.from, 1)
			again.Seq = tt.seq
			e.receive(cmsgSingle, again)
			rows := e.messages(cmsgSingle)
			cmsgEq(t, "rows", len(rows), 2)
			for _, r := range rows {
				if r.ClientMsgID == "m1" {
					cmsgEq(t, "first status", r.Status, int32(constant.MsgStatusSendSuccess))
					continue
				}
				if !strings.HasPrefix(r.ClientMsgID, tt.prefix) || r.Seq != tt.seq || r.Status != constant.MsgStatusHasDeleted {
					t.Errorf("placeholder = %+v", r)
				}
			}
			cmsgEq(t, "events", strings.Join(e.rec.names(), ","), "")
			cmsgEq(t, "conversation", *e.conv(cmsgSingle), before)
		})
	}
}

func TestReceive_DeletedAndMissingMessagesOnlyKeepTheirSeq(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	deleted, gap := cmsgData(cmsgSingle, cmsgPeer, 1), &sdkws.MsgData{Seq: 2, Status: constant.MsgStatusHasDeleted}
	deleted.Status = constant.MsgStatusHasDeleted
	e.receive(cmsgSingle, deleted, gap)
	var prefixes []string
	for _, r := range e.messages(cmsgSingle) {
		cmsgEq(t, "status", r.Status, int32(constant.MsgStatusHasDeleted))
		prefixes = append(prefixes, fmt.Sprint(r.Seq, r.ClientMsgID[:strings.Index(r.ClientMsgID, "]")+1]))
	}
	if got := strings.Join(prefixes, " "); !strings.Contains(got, "1[DELETED]") || !strings.Contains(got, "2[SEQ_GAP_+2]") {
		t.Errorf("placeholders = %s", got)
	}
	cmsgEq(t, "conversation created", e.hasConv(cmsgSingle), false)
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestReceive_Options(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		from   string
		off    []string
		stored bool
		conv   bool
		unread int32
		event  string
	}{
		{"defaults", cmsgPeer, nil, true, true, 1, "RecvNew"},
		{"no unread", cmsgPeer, []string{constant.IsUnreadCount}, true, true, 0, "RecvNew"},
		{"no conversation update", cmsgPeer, []string{constant.IsConversationUpdate}, true, false, 0, ""},
		{"online only", cmsgPeer, []string{constant.IsHistory, constant.IsUnreadCount, constant.IsConversationUpdate}, false, false, 0, "RecvOnlineOnly"},
		{"own, conversation not updated", cmsgSelf, []string{constant.IsConversationUpdate}, true, false, 0, ""},
		{"own, sender conversation not updated", cmsgSelf, []string{constant.IsSenderConversationUpdate}, true, false, 0, "RecvNew"},
		{"own, online only", cmsgSelf, []string{constant.IsHistory, constant.IsConversationUpdate}, false, false, 0, "RecvOnlineOnly"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.receive(cmsgSingle, cmsgSetOptions(cmsgData(cmsgSingle, tt.from, 1), tt.off...))
			cmsgEq(t, "rows", len(e.messages(cmsgSingle)), map[bool]int{true: 1}[tt.stored])
			cmsgEq(t, "conversation", e.hasConv(cmsgSingle), tt.conv)
			if tt.conv {
				cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, tt.unread)
			}
			for _, name := range []string{"RecvNew", "RecvOnlineOnly"} {
				want := 0
				if name == tt.event {
					want = 1
				}
				cmsgEq(t, name, len(e.rec.of(name)), want)
			}
		})
	}
}

func TestReceive_UnreadOnlyForSeqsBeyondTheKnownMaximum(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.c.maxSeqRecorder.Set(cmsgSingle, 5)
	// The unread number up to 5 was already taken from the server.
	e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 4), cmsgData(cmsgSingle, cmsgPeer, 5), cmsgData(cmsgSingle, cmsgPeer, 6))
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
	cmsgEq(t, "maximum", e.c.maxSeqRecorder.Get(cmsgSingle), int64(6))
}

func TestReceive_BadMessagesAreSkipped(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	bad := cmsgData(cmsgSingle, cmsgPeer, 1)
	bad.Content = []byte("{")
	e.receiveAll(map[string]*sdkws.PullMsgs{
		cmsgSingle: {Msgs: []*sdkws.MsgData{bad, cmsgData(cmsgSingle, cmsgPeer, 2)}},
		"":         {Msgs: []*sdkws.MsgData{cmsgData(cmsgSingle, cmsgPeer, 3)}},
	})
	cmsgEq(t, "callbacks", cmsgIDs(t, e.rec.of("RecvNew")), "m2")
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
	e.rec.reset()
	e.receiveAll(nil)
	cmsgEq(t, "events for an empty batch", len(e.rec.names()), 0)
}

func TestReceive_SeveralConversationsAtOnce(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.seedConv(cmsgGroup, func(lc *model_struct.LocalConversation) { lc.UnreadCount = 4 })
	e.receiveAll(map[string]*sdkws.PullMsgs{
		cmsgSingle: {Msgs: []*sdkws.MsgData{cmsgData(cmsgSingle, cmsgPeer, 2)}},
		cmsgGroup:  {Msgs: []*sdkws.MsgData{cmsgData(cmsgGroup, cmsgPeer, 1)}},
	})
	cmsgEq(t, "callbacks", len(e.rec.of("RecvNew")), 2)
	cmsgEq(t, "new", len(e.lastConvs("NewConversation")), 1)
	cmsgEq(t, "changed", e.lastConvs("ConversationChanged")[cmsgGroup].UnreadCount, int32(5))
	cmsgEq(t, "total", e.rec.of("TotalUnread")[0], "6")
}

func TestReceive_MutedConversationIsNotInTheTotal(t *testing.T) {
	t.Parallel()
	for opt, total := range map[int32]string{constant.ReceiveMessage: "1", constant.NotReceiveMessage: "1", constant.ReceiveNotNotifyMessage: "0"} {
		t.Run(fmt.Sprint("option ", opt), func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.RecvMsgOpt = opt })
			e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 1))
			cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
			cmsgEq(t, "total", e.rec.of("TotalUnread")[0], total)
			cmsgEq(t, "message callbacks", len(e.rec.of("RecvNew")), 1)
		})
	}
}

func TestReceive_HiddenConversationComesBackWithItsSettings(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) {
		lc.LatestMsg, lc.LatestMsgSendTime, lc.IsPinned, lc.RecvMsgOpt, lc.Ex = "", 0, true, constant.ReceiveNotNotifyMessage, "ex"
	})
	e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 1))
	lc := e.conv(cmsgSingle)
	if !lc.IsPinned || lc.RecvMsgOpt != constant.ReceiveNotNotifyMessage || lc.Ex != "ex" || lc.UnreadCount != 1 || lc.LatestMsgSendTime != cmsgTime(1) {
		t.Errorf("conversation = %+v", lc)
	}
	cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 1)
	list, err := e.c.GetAllConversationList(e.ctx)
	e.must(err)
	cmsgEq(t, "visible", len(list), 1)
}

func TestReceive_InBackground(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		globalOpt int32
		convOpt   int32
		existing  bool
		want      int
	}{
		{"existing conversation", constant.ReceiveMessage, constant.ReceiveMessage, true, 1},
		{"new conversation", constant.ReceiveMessage, 0, false, 1},
		{"muted conversation", constant.ReceiveMessage, constant.ReceiveNotNotifyMessage, true, 0},
		{"blocked conversation", constant.ReceiveMessage, constant.NotReceiveMessage, true, 0},
		{"globally muted", constant.ReceiveNotNotifyMessage, constant.ReceiveMessage, true, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			e.mgr.SetBackground(true)
			e.must(e.db.UpdateLoginUser(e.ctx, &model_struct.LocalUser{UserID: cmsgSelf, Nickname: "Self", GlobalRecvMsgOpt: tt.globalOpt}))
			if tt.existing {
				e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.RecvMsgOpt = tt.convOpt })
			}
			e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 1))
			cmsgEq(t, "offline callbacks", len(e.rec.of("RecvOffline")), tt.want)
			cmsgEq(t, "online callbacks", len(e.rec.of("RecvNew")), 0)
			cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(1))
		})
	}
	t.Run("own profile is unavailable", func(t *testing.T) {
		t.Parallel()
		e := newCmsgEnv(t)
		e.mgr.SetBackground(true)
		e.user.SetLoginUserID("nobody")
		e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgPeer, 1))
		cmsgEq(t, "offline callbacks", len(e.rec.of("RecvOffline")), 0)
		cmsgEq(t, "stored", len(e.messages(cmsgSingle)), 1)
	})
}

type cmsgTypeCase struct {
	contentType int32
	content     string
	elem        func(m sdk_struct.MsgStruct) any
}

// cmsgTypeCases has one message of every type a server message is parsed into.
func cmsgTypeCases() []cmsgTypeCase {
	return []cmsgTypeCase{
		{constant.Text, `{"content":"x"}`, func(m sdk_struct.MsgStruct) any { return m.TextElem }},
		{constant.Picture, `{"sourcePath":"x"}`, func(m sdk_struct.MsgStruct) any { return m.PictureElem }},
		{constant.Sound, `{"uuid":"x","dataSize":1,"duration":2}`, func(m sdk_struct.MsgStruct) any { return m.SoundElem }},
		{constant.Video, `{"videoPath":"x","videoSize":1,"duration":2,"snapshotSize":0,"snapshotWidth":0,"snapshotHeight":0}`, func(m sdk_struct.MsgStruct) any { return m.VideoElem }},
		{constant.File, `{"fileName":"x","fileSize":1}`, func(m sdk_struct.MsgStruct) any { return m.FileElem }},
		{constant.AtText, `{"text":"x","atUserList":["u"],"isAtSelf":false}`, func(m sdk_struct.MsgStruct) any { return m.AtTextElem }},
		{constant.Merger, `{"title":"x"}`, func(m sdk_struct.MsgStruct) any { return m.MergeElem }},
		{constant.Card, `{"userID":"x","nickname":"","faceURL":"","ex":""}`, func(m sdk_struct.MsgStruct) any { return m.CardElem }},
		{constant.Location, `{"description":"x","longitude":1,"latitude":2}`, func(m sdk_struct.MsgStruct) any { return m.LocationElem }},
		{constant.Custom, `{"data":"x"}`, func(m sdk_struct.MsgStruct) any { return m.CustomElem }},
		{constant.Quote, `{"text":"x"}`, func(m sdk_struct.MsgStruct) any { return m.QuoteElem }},
		{constant.Face, `{"index":1,"data":"x"}`, func(m sdk_struct.MsgStruct) any { return m.FaceElem }},
		{constant.AdvancedText, `{"text":"x"}`, func(m sdk_struct.MsgStruct) any { return m.AdvancedTextElem }},
		{constant.MarkdownText, `{"content":"x"}`, func(m sdk_struct.MsgStruct) any { return m.MarkdownTextElem }},
		{cmsgOANotice, `{"detail":"x"}`, func(m sdk_struct.MsgStruct) any { return m.NotificationElem }},
	}
}

func TestReceive_EveryContentTypeIsParsedAndStored(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for i, tt := range cmsgTypeCases() {
		t.Run(fmt.Sprint(tt.contentType), func(t *testing.T) {
			e.rec.reset()
			m := cmsgData(cmsgSingle, cmsgPeer, int64(i+1))
			m.ContentType, m.Content = tt.contentType, []byte(tt.content)
			e.receive(cmsgSingle, m)
			got := cmsgDecode[sdk_struct.MsgStruct](t, e.rec.of("RecvNew")[0])
			cmsgEq(t, "callback", utils.StructToJsonString(tt.elem(got)), tt.content)
			cmsgEq(t, "stored", e.message(cmsgSingle, m.ClientMsgID).Content, tt.content)
			// The history gives the same message back.
			stored := e.history(false, "", 1).MessageList[0]
			cmsgEq(t, "history", utils.StructToJsonString(tt.elem(*stored)), tt.content)
			cmsgEq(t, "raw content", stored.Content, "")
		})
	}
}

func TestReinstall_EveryContentTypeIsParsedAndStored(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	for i, tt := range cmsgTypeCases() {
		m := cmsgData(cmsgSingle, cmsgPeer, int64(i+1))
		m.ContentType, m.Content = tt.contentType, []byte(tt.content)
		e.reinstall(100, map[string]*sdkws.PullMsgs{cmsgSingle: {Msgs: []*sdkws.MsgData{m}}})
		cmsgEq(t, fmt.Sprint("stored type ", tt.contentType), e.message(cmsgSingle, m.ClientMsgID).Content, tt.content)
		cmsgEq(t, fmt.Sprint("preview of type ", tt.contentType), utils.StructToJsonString(tt.elem(*e.latest(cmsgSingle))), tt.content)
	}
}

func TestReceive_CustomTypesWithoutPreviewOrHistory(t *testing.T) {
	t.Parallel()
	for _, ct := range []int32{constant.CustomMsgNotTriggerConversation, constant.CustomMsgOnlineOnly} {
		m := &sdk_struct.MsgStruct{ContentType: ct, Content: `{"data":"x"}`}
		if err := PopulateMsgStructByContentType(m); err != nil || m.CustomElem.Data != "x" {
			t.Errorf("type %d: %v, %+v", ct, err, m.CustomElem)
		}
		m = &sdk_struct.MsgStruct{ContentType: ct, Content: `{"data":"x"}`}
		if err := msgHandleByContentType(m); err != nil || m.CustomElem.Data != "x" {
			t.Errorf("type %d in a reinstallation: %v, %+v", ct, err, m.CustomElem)
		}
	}
	m := &sdk_struct.MsgStruct{ContentType: constant.Typing, Content: `{"msgTips":"yes"}`, AttachedInfo: "{"}
	if err := PopulateMsgStructByContentType(m); err != nil || m.TypingElem.MsgTips != "yes" || m.AttachedInfoElem == nil {
		t.Errorf("typing: %v, %+v", err, m)
	}
	if err := PopulateMsgStructByContentType(&sdk_struct.MsgStruct{ContentType: constant.Text, Content: "{"}); err == nil {
		t.Error("no error for invalid content")
	}
	if err := msgHandleByContentType(&sdk_struct.MsgStruct{ContentType: constant.Typing, Content: "{"}); err == nil {
		t.Error("no error for invalid content in a reinstallation")
	}
}

func TestReceive_PrivateMessageKeepsBurnInfo(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	m := cmsgSetOptions(cmsgData(cmsgSingle, cmsgPeer, 1), constant.IsNotPrivate)
	m.AttachedInfo = `{"burnDuration":60}`
	e.receive(cmsgSingle, m)
	attached := cmsgDecode[sdk_struct.AttachedInfoElem](t, e.message(cmsgSingle, "m1").AttachedInfo)
	if !attached.IsPrivateChat || attached.BurnDuration != 60 {
		t.Errorf("attached info = %+v", attached)
	}
}

// KNOWN ISSUE, current behavior. A private message without attached info must be shown or skipped.
// It panics. The event loop recovers once and then ends, so any user who can write to this user can
// stop all further message processing until the next login.
func TestKnownIssue_PrivateMessageWithoutAttachedInfoPanics(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	cmsgWantPanic(t, func() {
		e.receive(cmsgSingle, cmsgSetOptions(cmsgData(cmsgSingle, cmsgPeer, 1), constant.IsNotPrivate))
	})
}

// Both seqs are stored, so that the second one is not pulled again.
func TestDuplicateWithinOneBatchIsShownOnce(t *testing.T) {
	t.Parallel()
	for name, from := range map[string]string{"from the peer": cmsgPeer, "own": cmsgSelf} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t)
			again := cmsgData(cmsgSingle, from, 1)
			again.Seq = 2
			e.receive(cmsgSingle, cmsgData(cmsgSingle, from, 1), again, cmsgData(cmsgSingle, cmsgPeer, 3))
			cmsgEq(t, "callbacks", cmsgIDs(t, e.rec.of("RecvNew")), "m1,m3")
			unread := int32(1)
			if from == cmsgPeer {
				unread = 2
			}
			cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, unread)
			var seqs []int64
			for _, m := range e.messages(cmsgSingle) {
				seqs = append(seqs, m.Seq)
			}
			slices.Sort(seqs)
			cmsgEq(t, "seqs", fmt.Sprint(seqs), "[1 2 3]")
			cmsgEq(t, "history", len(e.history(false, "", 10).MessageList), 2)
		})
	}
	t.Run("own message from this device", func(t *testing.T) {
		t.Parallel()
		e := cmsgRevokeEnv(t)
		local := cmsgLog(cmsgSingle, cmsgSelf, 4)
		local.Seq = 0
		e.seedMsgs(cmsgSingle, local)
		again := cmsgData(cmsgSingle, cmsgSelf, 4)
		again.Seq = 5
		e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgSelf, 4), again)
		cmsgEq(t, "seq", e.message(cmsgSingle, "m4").Seq, int64(4))
		cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 5)
	})
}

func TestReceivedStreamMessageIsStoredWithItsContent(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	m := cmsgData(cmsgSingle, cmsgPeer, 1)
	m.ContentType, m.Content = constant.Stream, []byte(`{"type":"t","content":"hello","packets":[],"end":true}`)
	e.receive(cmsgSingle, m)
	cmsgEq(t, "shown", cmsgDecode[sdk_struct.MsgStruct](t, e.rec.of("RecvNew")[0]).StreamElem.Content, "hello")
	cmsgEq(t, "stored", e.message(cmsgSingle, "m1").Content, string(m.Content))
}

// KNOWN ISSUE, current behavior. The seq of an own message must be stored in any case. After the
// conversation was hidden or cleared its preview is empty and the update is skipped, so the message
// keeps seq 0 and cannot be revoked or deleted on the server.
func TestKnownIssue_OwnMessageKeepsNoSeqAfterClear(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	local := cmsgLog(cmsgSingle, cmsgSelf, 3)
	local.Seq = 0
	e.seedMsgs(cmsgSingle, local)
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.LatestMsg = "" })
	e.receive(cmsgSingle, cmsgData(cmsgSingle, cmsgSelf, 3))
	cmsgEq(t, "seq", e.message(cmsgSingle, "m3").Seq, int64(0))
}

func TestMaxSeqRecorder(t *testing.T) {
	t.Parallel()
	r := NewMaxSeqRecorder()
	cmsgEq(t, "unknown", r.Get("a"), int64(0))
	r.Set("a", 5)
	r.Raise("a", 4)
	cmsgEq(t, "lower seq", r.Get("a"), int64(5))
	r.Raise("a", 7)
	cmsgEq(t, "higher seq", r.Get("a"), int64(7))
	r.Set("a", 3) // the server decides
	cmsgEq(t, "after a sync", r.Get("a"), int64(3))
	cmsgEq(t, "other conversation", r.Get("b"), int64(0))
}
