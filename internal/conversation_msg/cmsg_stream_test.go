package conversation_msg

import (
	"fmt"
	"strings"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

const cmsgStreamRoute = "/msg/get_stream_msg"

// cmsgStreamEnv has an unfinished stream message m1 from the peer as the preview.
func cmsgStreamEnv(t *testing.T) *cmsgEnv {
	t.Helper()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	row := cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 1), constant.Stream, `{"type":"ai","content":"","packets":null,"end":false}`)
	e.seedMsgs(cmsgSingle, row)
	e.setLatest(cmsgSingle, row)
	return e
}

func (e *cmsgEnv) stream(start int64, end bool, packets ...string) {
	e.notify(cmsgNotice(constant.StreamMsgNotification, &sdkws.StreamMsgTips{ConversationID: cmsgSingle, ClientMsgID: "m1", StartIndex: start, Packets: packets, End: end}))
}

// cmsgPackets returns the packets of the last modification that was reported.
func (e *cmsgEnv) packets() string {
	e.t.Helper()
	list := e.rec.of("Modified")
	if len(list) == 0 {
		return ""
	}
	return strings.Join(cmsgDecode[sdk_struct.MsgStruct](e.t, list[len(list)-1]).StreamElem.Packets, "")
}

func TestStream_PacketsInOrder(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	e.stream(0, false, "a", "b")
	cmsgEq(t, "shown", e.packets(), "ab")
	cmsgEq(t, "preview", strings.Join(e.latest(cmsgSingle).StreamElem.Packets, ""), "ab")
	cmsgEq(t, "stored before the end", strings.Contains(e.message(cmsgSingle, "m1").Content, `"a"`), false)
	e.stream(2, false, "c")
	e.stream(2, false, "c") // repeated
	cmsgEq(t, "changes", len(e.rec.of("Modified")), 2)
	e.stream(3, true, "d")
	cmsgEq(t, "shown at the end", e.packets(), "abcd")
	cmsgEq(t, "stored", e.message(cmsgSingle, "m1").Content, `{"type":"ai","content":"","packets":["a","b","c","d"],"end":true}`)
	cmsgEq(t, "preview at the end", e.latest(cmsgSingle).StreamElem.End, true)
	// Nothing changes after the end.
	e.stream(4, false, "e")
	cmsgEq(t, "changes after the end", len(e.rec.of("Modified")), 3)
	cmsgEq(t, "requests", len(e.api.bodies(cmsgStreamRoute)), 0)
}

func TestStream_MissingPacketsAreFetched(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	release := make(chan struct{})
	e.api.on(cmsgStreamRoute, func([]byte) (any, error) {
		<-release
		return &msg.GetStreamMsgResp{Packets: []string{"a", "b"}}, nil
	})
	e.stream(2, false, "c")
	e.stream(3, false, "d") // the fetch is already running
	cmsgEq(t, "changes", len(e.rec.of("Modified")), 0)
	close(release)
	cmsgEventually(t, "the packets", func() bool { return e.packets() == "abcd" })
	calls := e.api.bodies(cmsgStreamRoute)
	cmsgEq(t, "requests", len(calls), 1)
	req := cmsgDecode[msg.GetStreamMsgReq](t, calls[0])
	if req.ConversationID != cmsgSingle || req.ClientMsgID != "m1" || req.Seq != 1 {
		t.Errorf("request = %s", calls[0])
	}
}

func TestStream_PreviewIsNotUpdatedForEveryPacketOfALongText(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	long := strings.Repeat("x", maxStreamLastTriggerLength)
	e.stream(0, false, long)
	e.stream(1, false, "a")
	cmsgEq(t, "conversation changes", len(e.rec.of("ConversationChanged")), 1)
	e.stream(2, true, "b")
	cmsgEq(t, "conversation changes at the end", len(e.rec.of("ConversationChanged")), 2)
	cmsgEq(t, "message changes", len(e.rec.of("Modified")), 3)
	cmsgEq(t, "preview", strings.Join(e.latest(cmsgSingle).StreamElem.Packets, ""), long+"ab")
}

func TestStream_NotThePreview(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	next := cmsgLog(cmsgSingle, cmsgPeer, 2)
	e.seedMsgs(cmsgSingle, next)
	e.setLatest(cmsgSingle, next)
	e.stream(0, true, "a")
	cmsgEq(t, "message changes", len(e.rec.of("Modified")), 1)
	cmsgEq(t, "conversation changes", len(e.rec.of("ConversationChanged")), 0)
	cmsgEq(t, "preview", e.latest(cmsgSingle).ClientMsgID, "m2")
}

func TestStream_Ignored(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	e.seedMsgs(cmsgSingle, cmsgLog(cmsgSingle, cmsgPeer, 2))
	e.notify(&sdkws.MsgData{ContentType: constant.StreamMsgNotification, Content: []byte("{")})
	e.notify(&sdkws.MsgData{ContentType: constant.StreamMsgNotification, Content: []byte(`{"detail":"{"}`)})
	for _, id := range []string{"ghost", "m2"} {
		e.notify(cmsgNotice(constant.StreamMsgNotification, &sdkws.StreamMsgTips{ConversationID: cmsgSingle, ClientMsgID: id, Packets: []string{"a"}}))
	}
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestStream_UnfinishedMessagesInHistoryAreFetched(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	e.seedMsgs(cmsgSingle, cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 2), constant.Stream, `{"type":"ai","content":"done","packets":[],"end":true}`))
	e.api.on(cmsgStreamRoute, func([]byte) (any, error) { return &msg.GetStreamMsgResp{Packets: []string{"a", "b"}, End: true}, nil })
	cmsgEq(t, "messages", len(e.history(false, "", 10).MessageList), 2)
	cmsgEventually(t, "the text", func() bool { return e.packets() == "ab" })
	cmsgEq(t, "requests", len(e.api.bodies(cmsgStreamRoute)), 1)
	cmsgEq(t, "stored end", cmsgDecode[sdk_struct.StreamElem](t, e.message(cmsgSingle, "m1").Content).End, true)
}

// KNOWN ISSUE, current behavior. When fetching the text of a stream fails, the next look at the
// history must try again. The message stays marked as being fetched, so it is never requested again.
func TestKnownIssue_FailedStreamFetchIsNeverRepeated(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	e.api.on(cmsgStreamRoute, func([]byte) (any, error) { return nil, errs.NewCodeError(500, "down") })
	err := e.c.streamHandler.syncStreamMsg(e.ctx, cmsgSingle, "m1", 1)
	cmsgEq(t, "code", cmsgErrCode(err), 500)
	e.history(false, "", 10)
	cmsgEventually(t, "the first request", func() bool { return len(e.api.bodies(cmsgStreamRoute)) == 2 })
	e.history(false, "", 10)
	e.c.streamHandler.lock.Lock()
	sp, err := e.c.streamHandler.getMsg(e.ctx, cmsgSingle, "m1")
	e.must(err)
	syncing := sp.Syncing
	e.c.streamHandler.lock.Unlock()
	cmsgEq(t, "still marked as being fetched", syncing, true)
}

// KNOWN ISSUE, current behavior. A late copy of an earlier notice must not remove later packets. The
// text is cut at the start of the notice, so the end of the text disappears.
func TestKnownIssue_LateStreamNoticeRemovesText(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	e.stream(0, false, "a")
	e.stream(1, false, "b")
	e.stream(2, false, "c")
	e.stream(1, false, "b")
	cmsgEq(t, "shown", e.packets(), "ab")
}

func cmsgModify(seq, count int64, content string) *sdkws.MsgData {
	return cmsgNotice(constant.ModifyMessageNotification, &sdkws.ModifyMsgTips{ConversationID: cmsgSingle, Seq: seq, NewContent: content,
		ModifiedTime: cmsgTime(50), ModifiedCount: count, UserID: cmsgPeer})
}

func TestModifyNotification(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.notify(cmsgModify(3, 2, `{"content":"new"}`))
	cmsgEq(t, "stored", e.message(cmsgSingle, "m3").Content, `{"content":"new"}`)
	last := cmsgDecode[sdk_struct.AttachedInfoElem](t, e.message(cmsgSingle, "m3").AttachedInfo).LastModified
	if last == nil || *last != (sdk_struct.LastModified{UserID: cmsgPeer, ModifiedTime: cmsgTime(50), ModifiedCount: 2}) {
		t.Errorf("last modified = %+v", last)
	}
	cmsgEq(t, "callback", cmsgDecode[sdk_struct.MsgStruct](t, e.rec.of("Modified")[0]).TextElem.Content, "new")
	cmsgEq(t, "preview", e.latest(cmsgSingle).TextElem.Content, "new")
	cmsgEq(t, "changed", len(e.rec.of("ConversationChanged")), 1)
	// An older version that arrives late is ignored.
	e.notify(cmsgModify(3, 1, `{"content":"old"}`))
	cmsgEq(t, "stored after an old version", e.message(cmsgSingle, "m3").Content, `{"content":"new"}`)
	cmsgEq(t, "callbacks", len(e.rec.of("Modified")), 1)
	// Not the preview.
	e.notify(cmsgModify(1, 1, `{"content":"first"}`))
	cmsgEq(t, "preview after another change", e.latest(cmsgSingle).ClientMsgID, "m3")
	cmsgEq(t, "changed after another change", len(e.rec.of("ConversationChanged")), 1)
	// Ignored ones.
	e.notify(cmsgModify(99, 1, `{"content":"x"}`))
	e.notify(&sdkws.MsgData{ContentType: constant.ModifyMessageNotification, Content: []byte("{")})
	cmsgEq(t, "callbacks", len(e.rec.of("Modified")), 2)
}

func TestModifyNotification_BrokenAttachedInfoIsReplaced(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.must(e.db.UpdateColumnsMessage(e.ctx, cmsgSingle, "m1", map[string]any{"attached_info": "{"}))
	e.notify(cmsgModify(1, 1, `{"content":"new"}`))
	cmsgEq(t, "stored", e.message(cmsgSingle, "m1").Content, `{"content":"new"}`)
}

// KNOWN ISSUE, current behavior. The callback must say who changed the message and when. The
// conversion used for it leaves the attached info out.
func TestKnownIssue_ModifiedCallbackHasNoModifier(t *testing.T) {
	t.Parallel()
	e := cmsgRevokeEnv(t)
	e.notify(cmsgModify(3, 1, `{"content":"new"}`))
	if a := cmsgDecode[sdk_struct.MsgStruct](t, e.rec.of("Modified")[0]).AttachedInfoElem; a != nil && a.LastModified != nil {
		t.Errorf("last modified = %+v, the issue looks fixed", a.LastModified)
	}
}

func TestStream_ElementsThatAreNotFetched(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	base := func(ct int32, elem *sdk_struct.StreamElem) *sdk_struct.MsgStruct {
		return &sdk_struct.MsgStruct{ContentType: ct, StreamElem: elem, SessionType: constant.SingleChatType, SendID: cmsgPeer, RecvID: cmsgSelf, ClientMsgID: "m1"}
	}
	noConversation := base(constant.Stream, &sdk_struct.StreamElem{})
	noConversation.SessionType = 0
	e.c.handlerStreamTimeout(e.ctx, []*sdk_struct.MsgStruct{base(constant.Text, nil), base(constant.Stream, nil),
		base(constant.Stream, &sdk_struct.StreamElem{End: true}), noConversation})
	cmsgEq(t, "messages in the cache", e.c.streamHandler.msgs.ItemCount(), 0)
	cmsgEq(t, "requests", len(e.api.bodies(cmsgStreamRoute)), 0)
}

func TestStream_ReceivedPacketsAreKeptPerMessage(t *testing.T) {
	t.Parallel()
	e := cmsgStreamEnv(t)
	e.seedMsgs(cmsgSingle, &model_struct.LocalChatLog{ClientMsgID: "m9", ContentType: constant.Stream, Content: `{}`, SendTime: 9, Seq: 9})
	for i, id := range []string{"m1", "m9", "m1"} {
		e.notify(cmsgNotice(constant.StreamMsgNotification, &sdkws.StreamMsgTips{ConversationID: cmsgSingle, ClientMsgID: id, StartIndex: int64(i / 2), Packets: []string{fmt.Sprint(i)}}))
	}
	var got []string
	for _, s := range e.rec.of("Modified") {
		got = append(got, strings.Join(cmsgDecode[sdk_struct.MsgStruct](t, s).StreamElem.Packets, ""))
	}
	cmsgEq(t, "texts", strings.Join(got, " "), "0 1 02")
}

// KNOWN ISSUE, current behavior. A stream message must keep its text after a reinstallation. The type
// is not handled there, so the text is lost.
func TestKnownIssue_ReinstallDropsStreamContent(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	m := cmsgData(cmsgSingle, cmsgPeer, 1)
	m.ContentType, m.Content = constant.Stream, []byte(`{"type":"ai","content":"hello","packets":[],"end":true}`)
	e.reinstall(1, map[string]*sdkws.PullMsgs{cmsgSingle: {Msgs: []*sdkws.MsgData{m}}})
	if row := e.message(cmsgSingle, "m1"); strings.Contains(row.Content, "hello") {
		t.Errorf("content = %s, the issue looks fixed", row.Content)
	}
}
