package conversation_msg

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	sdk "github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// history requests one page. Older messages come from the forward direction.
func (e *cmsgEnv) history(reverse bool, start string, count int) *sdk.GetAdvancedHistoryMessageListCallback {
	e.t.Helper()
	req := sdk.GetAdvancedHistoryMessageListParams{ConversationID: cmsgSingle, StartClientMsgID: start, Count: count}
	get := e.c.GetAdvancedHistoryMessageList
	if reverse {
		get = e.c.GetAdvancedHistoryMessageListReverse
	}
	got, err := get(e.ctx, req)
	e.must(err)
	return got
}

// cmsgSpan prints message seqs, contiguous runs are shortened to "first-last".
func cmsgSpan(list []*sdk_struct.MsgStruct) string {
	seqs := make([]int64, 0, len(list))
	for _, m := range list {
		seqs = append(seqs, m.Seq)
	}
	return cmsgSeqSpan(seqs)
}

func cmsgSeqSpan(seqs []int64) string {
	var parts []string
	for i := 0; i < len(seqs); {
		j := i
		for j+1 < len(seqs) && seqs[j+1] == seqs[j]+1 {
			j++
		}
		if i == j {
			parts = append(parts, fmt.Sprint(seqs[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", seqs[i], seqs[j]))
		}
		i = j + 1
	}
	return strings.Join(parts, ",")
}

func (e *cmsgEnv) pulledSpans() string {
	var out []string
	for _, p := range e.pulledSeqs() {
		out = append(out, cmsgSeqSpan(p))
	}
	return strings.Join(out, " ")
}

// cmsgHistoryEnv has the given seqs stored locally and minSeq..maxSeq on the server.
func cmsgHistoryEnv(t *testing.T, minSeq, maxSeq int64, local ...[2]int64) *cmsgEnv {
	t.Helper()
	e := newCmsgEnv(t).connect()
	e.seedConv(cmsgSingle, nil)
	e.c.maxSeqRecorder.Set(cmsgSingle, maxSeq)
	for _, r := range local {
		e.seedMsgs(cmsgSingle, cmsgLogs(cmsgSingle, cmsgPeer, r[0], r[1])...)
	}
	e.serveSeqs(cmsgSingle, minSeq, maxSeq, func(seq int64) *sdkws.MsgData { return cmsgData(cmsgSingle, cmsgPeer, seq) })
	return e
}

type cmsgPage struct {
	start string
	count int
	want  string
	end   bool
	pulls string // seqs requested by this page
}

func cmsgRunPages(t *testing.T, e *cmsgEnv, reverse bool, pages []cmsgPage) {
	t.Helper()
	pulled := 0
	for i, p := range pages {
		got := e.history(reverse, p.start, p.count)
		cmsgEq(t, fmt.Sprintf("page %d", i+1), cmsgSpan(got.MessageList), p.want)
		cmsgEq(t, fmt.Sprintf("end of page %d", i+1), got.IsEnd, p.end)
		cmsgEq(t, "error", got.ErrCode, int32(0))
		var spans []string
		all := e.pulledSeqs()
		for _, s := range all[pulled:] {
			spans = append(spans, cmsgSeqSpan(s))
		}
		pulled = len(all)
		cmsgEq(t, fmt.Sprintf("pulls of page %d", i+1), strings.Join(spans, " "), p.pulls)
	}
}

func TestHistory_OlderMessages(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		min, max int64
		local    [][2]int64
		pages    []cmsgPage
	}{
		{"everything is local", 1, 50, [][2]int64{{1, 50}}, []cmsgPage{
			{"", 20, "31-50", false, ""}, {"m31", 20, "11-30", false, ""}, {"m11", 20, "1-10", true, ""}}},
		{"last page is exactly full", 1, 20, [][2]int64{{1, 20}}, []cmsgPage{
			{"", 10, "11-20", false, ""}, {"m11", 10, "1-10", false, ""}, {"m1", 10, "", true, ""}}},
		{"gap inside a page", 1, 20, [][2]int64{{1, 10}, {15, 20}}, []cmsgPage{
			{"", 10, "11-20", false, "11-14"}, {"m11", 10, "1-10", false, ""}}},
		{"gap between two pages", 1, 50, [][2]int64{{1, 30}, {41, 50}}, []cmsgPage{
			{"", 10, "41-50", false, ""}, {"m41", 10, "31-40", false, "31-40"}, {"m31", 10, "21-30", false, ""}}},
		{"gap at the end", 1, 50, [][2]int64{{41, 50}}, []cmsgPage{
			{"", 20, "31-50", false, "1-40"}, {"m31", 40, "1-30", true, ""}}},
		{"gap larger than one pull", 1, 200, [][2]int64{{1, 1}, {200, 200}}, []cmsgPage{
			{"", 20, "181-200", false, "150-199"}, {"m181", 20, "161-180", false, ""}, {"m161", 20, "141-160", false, "100-149"}}},
		{"several pulls for one page", 1, 200, [][2]int64{{200, 200}}, []cmsgPage{
			{"", 120, "81-200", false, "150-199 100-149 50-99"}}},
		{"no message at all", 1, 0, nil, []cmsgPage{{"", 20, "", true, ""}}},
		{"one message", 1, 1, [][2]int64{{1, 1}}, []cmsgPage{{"", 20, "1", true, ""}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cmsgRunPages(t, cmsgHistoryEnv(t, tt.min, tt.max, tt.local...), false, tt.pages)
		})
	}
}

func TestHistory_NewerMessages(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		max   int64
		local [][2]int64
		pages []cmsgPage
	}{
		{"everything is local", 50, [][2]int64{{1, 50}}, []cmsgPage{
			{"m10", 20, "11-30", false, ""}, {"m30", 20, "31-50", false, ""}, {"m50", 20, "", true, ""}}},
		{"from the oldest message", 30, [][2]int64{{1, 30}}, []cmsgPage{
			{"", 20, "1-20", false, ""}, {"m20", 20, "21-30", true, ""}}},
		{"gap inside a page", 30, [][2]int64{{1, 12}, {17, 30}}, []cmsgPage{{"m10", 10, "11-20", false, "13-16"}}},
		{"gap between two pages", 40, [][2]int64{{1, 20}, {31, 40}}, []cmsgPage{
			{"m10", 10, "11-20", false, ""}, {"m20", 10, "21-30", false, "21-30"}}},
		{"gap at the end", 40, [][2]int64{{1, 20}}, []cmsgPage{{"m10", 20, "11-30", false, "21-40"}, {"m30", 20, "31-40", true, ""}}},
		{"gap larger than one pull", 200, [][2]int64{{1, 1}, {200, 200}}, []cmsgPage{{"m1", 20, "2-21", false, "2-51"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cmsgRunPages(t, cmsgHistoryEnv(t, 1, tt.max, tt.local...), true, tt.pages)
		})
	}
}

func TestHistory_PulledMessagesAreStored(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 20, [2]int64{1, 10}, [2]int64{15, 20})
	e.history(false, "", 20)
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 20)
	row := e.message(cmsgSingle, "m12")
	if row.Seq != 12 || row.Content != `{"content":"text 12"}` || row.SenderNickname != "Peer" {
		t.Errorf("row = %+v", row)
	}
	cmsgEq(t, "receive callbacks", len(e.rec.names()), 0)
	cmsgEq(t, "unread", e.conv(cmsgSingle).UnreadCount, int32(0))
	e.history(false, "", 20)
	cmsgEq(t, "pulls", e.pulledSpans(), "11-14")
}

func TestHistory_StopsAtTheServerMinimum(t *testing.T) {
	t.Parallel()
	// Messages before 45 were cleared for this user on the server.
	e := cmsgHistoryEnv(t, 45, 60, [2]int64{50, 60})
	got := e.history(false, "", 30)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "45-60")
	cmsgEq(t, "end", got.IsEnd, true)
	cmsgEq(t, "stored minimum", e.conv(cmsgSingle).MinSeq, int64(45))
	got = e.history(false, "m45", 30)
	cmsgEq(t, "next page", cmsgSpan(got.MessageList), "")
	cmsgEq(t, "next end", got.IsEnd, true)
}

func TestHistory_NewerMessagesStopAtTheUserMaximum(t *testing.T) {
	t.Parallel()
	// The user left the group after seq 12, although the conversation went on until 30.
	e := cmsgHistoryEnv(t, 1, 12, [2]int64{1, 10})
	e.c.maxSeqRecorder.Set(cmsgSingle, 30)
	got := e.history(true, "m5", 20)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "6-12")
	cmsgEq(t, "end", got.IsEnd, true)
	cmsgEq(t, "stored maximum", e.conv(cmsgSingle).MaxSeq, int64(12))
}

func TestHistory_DeletedMessagesAreSkippedAndThePageIsFilled(t *testing.T) {
	t.Parallel()
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint("reverse ", reverse), func(t *testing.T) {
			t.Parallel()
			e := cmsgHistoryEnv(t, 1, 40, [2]int64{1, 40})
			for seq := 11; seq <= 30; seq++ {
				e.must(e.db.UpdateColumnsMessage(e.ctx, cmsgSingle, fmt.Sprint("m", seq), map[string]any{"status": constant.MsgStatusHasDeleted}))
			}
			start, want := "m36", "6-10,31-35"
			if reverse {
				start, want = "m5", "6-10,31-35"
			}
			got := e.history(reverse, start, 10)
			cmsgEq(t, "page", cmsgSpan(got.MessageList), want)
			cmsgEq(t, "pulls", e.pulledSpans(), "")
		})
	}
}

func TestHistory_LocalMessagesWithoutSeq(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 10, [2]int64{1, 10})
	for i, at := range []int64{cmsgTime(5) + 1, cmsgTime(10) + 1} {
		failed := cmsgLog(cmsgSingle, cmsgSelf, 0)
		failed.ClientMsgID, failed.SendTime, failed.Status = fmt.Sprint("failed", i), at, constant.MsgStatusSendFailed
		e.seedMsgs(cmsgSingle, failed)
	}
	got := e.history(false, "", 4)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "8-10,0")
	got = e.history(false, "m8", 4)
	cmsgEq(t, "second page", cmsgSpan(got.MessageList), "5,0,6-7")
	// Start at a failed message without having loaded newer pages.
	e.c.messagePullForwardEndSeqMap.Delete(cmsgSingle, 0)
	got = e.history(false, "failed0", 20)
	cmsgEq(t, "older than a failed message", cmsgSpan(got.MessageList), "1-5")
	cmsgEq(t, "end", got.IsEnd, true)
	got = e.history(true, "failed0", 20)
	cmsgEq(t, "newer than a failed message", cmsgSpan(got.MessageList), "6-10,0")
	got = e.history(true, "failed1", 20)
	cmsgEq(t, "newer than the last message", cmsgSpan(got.MessageList), "")
	cmsgEq(t, "end after the last message", got.IsEnd, true)
	cmsgEq(t, "pulls", e.pulledSpans(), "")
}

func TestHistory_StartingAtAFailedMessageWithoutServerMessages(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 0)
	failed := cmsgLog(cmsgSingle, cmsgSelf, 0)
	failed.Status = constant.MsgStatusSendFailed
	e.seedMsgs(cmsgSingle, failed)
	for _, reverse := range []bool{false, true} {
		got := e.history(reverse, "m0", 20)
		cmsgEq(t, "page", len(got.MessageList), 0)
		cmsgEq(t, "end", got.IsEnd, true)
	}
}

func TestHistory_UnknownStartMessageIsAnError(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 5, [2]int64{1, 5})
	req := sdk.GetAdvancedHistoryMessageListParams{ConversationID: cmsgSingle, StartClientMsgID: "ghost", Count: 5}
	if got, err := e.c.GetAdvancedHistoryMessageList(e.ctx, req); err == nil || got != nil {
		t.Errorf("older: %v, %v", got, err)
	}
	if got, err := e.c.GetAdvancedHistoryMessageListReverse(e.ctx, req); err == nil || got != nil {
		t.Errorf("newer: %v, %v", got, err)
	}
}

func TestHistory_EmptyResultIsAnEmptyList(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for _, reverse := range []bool{false, true} {
		got := e.history(reverse, "", 20)
		if !strings.Contains(utils.StructToJsonString(got), `"messageList":[]`) {
			t.Errorf("result = %s", utils.StructToJsonString(got))
		}
		cmsgEq(t, "end", got.IsEnd, true)
	}
}

func TestHistory_OfflineShowsLocalMessages(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	e.c.maxSeqRecorder.Set(cmsgSingle, 20)
	e.seedMsgs(cmsgSingle, append(cmsgLogs(cmsgSingle, cmsgPeer, 1, 10), cmsgLogs(cmsgSingle, cmsgPeer, 15, 20)...)...)
	got := e.history(false, "", 10)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "7-10,15-20")
	cmsgEq(t, "error", got.ErrCode, int32(0))
}

func TestHistory_ServerErrorShowsOnlyMessagesAfterTheGap(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 20, [2]int64{1, 10}, [2]int64{15, 20})
	e.ws.fail(constant.PullMsgBySeqList, 500, "server down")
	got := e.history(false, "", 6)
	cmsgEq(t, "page without a gap", cmsgSpan(got.MessageList), "15-20")
	cmsgEq(t, "no error", got.ErrCode, int32(0))
	got = e.history(false, "", 10)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "15-20")
	cmsgEq(t, "error code", got.ErrCode, int32(100))
	if !strings.Contains(got.ErrMsg, "server down") {
		t.Errorf("error message = %q", got.ErrMsg)
	}
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 16)
}

func TestHistory_AnswerWithoutTheConversationKeepsLocalMessages(t *testing.T) {
	t.Parallel()
	for name, resp := range map[string]*msg.GetSeqMessageResp{
		"nothing":            {},
		"other conversation": {Msgs: map[string]*sdkws.PullMsgs{"si_a_b": {}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := cmsgHistoryEnv(t, 1, 20, [2]int64{1, 10}, [2]int64{15, 20})
			e.ws.on(constant.PullMsgBySeqList, func([]byte) (proto.Message, error) { return resp, nil })
			cmsgEq(t, "page", cmsgSpan(e.history(false, "", 10).MessageList), "7-10,15-20")
		})
	}
}

func TestHistory_PullUpdatesOwnMessagesThatHadNoSeq(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 5, [2]int64{1, 2}, [2]int64{5, 5})
	own := cmsgLog(cmsgSingle, cmsgSelf, 3)
	own.Seq = 0
	e.seedMsgs(cmsgSingle, own)
	e.serveSeqs(cmsgSingle, 1, 5, func(seq int64) *sdkws.MsgData {
		from := cmsgSelf
		if seq != 3 && seq != 4 {
			from = cmsgPeer
		}
		return cmsgData(cmsgSingle, from, seq)
	})
	got := e.history(false, "", 10)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "1-5")
	cmsgEq(t, "stored seq", e.message(cmsgSingle, "m3").Seq, int64(3))
	cmsgEq(t, "own message from another device", e.message(cmsgSingle, "m4").SenderNickname, "Self")
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 5)
}

func TestHistory_PulledDuplicatesAndDeletedMessages(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 9, [2]int64{1, 2}, [2]int64{9, 9})
	own := cmsgLog(cmsgSingle, cmsgSelf, 2)
	own.ClientMsgID, own.SendTime = "own2", own.SendTime+1
	e.seedMsgs(cmsgSingle, own)
	e.serveSeqs(cmsgSingle, 1, 9, func(seq int64) *sdkws.MsgData {
		m := cmsgData(cmsgSingle, cmsgPeer, seq)
		switch seq {
		case 3: // a second copy of a stored message from the peer
			m.ClientMsgID = "m1"
		case 4: // deleted on the server
			m.Status = constant.MsgStatusHasDeleted
		case 6: // a second copy inside the same answer
			m.ClientMsgID = "m5"
		case 7: // a second copy of an own message
			m.SendID, m.RecvID, m.ClientMsgID = cmsgSelf, cmsgPeer, "own2"
		}
		return m
	})
	got := e.history(false, "", 20)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "1-2,2,5,8-9")
	var found []string
	for _, r := range e.messages(cmsgSingle) {
		if r.Status == constant.MsgStatusHasDeleted {
			found = append(found, fmt.Sprint(r.Seq, r.ClientMsgID[:strings.LastIndex(r.ClientMsgID, "_")]))
		}
	}
	cmsgEq(t, "placeholders", strings.Join(found, " "), "3[CLIENT_DUP]m1 4[DELETED]m4 6[CLIENT_DUP]m5 7[CLIENT_DUP]own2")
}

func TestHistory_ViewsKeepSeparatePositions(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 50, [2]int64{1, 30}, [2]int64{41, 50})
	e.history(false, "", 10)
	// Another view starts in the middle and must not see the gap of the first one.
	got, err := e.c.GetAdvancedHistoryMessageList(e.ctx, sdk.GetAdvancedHistoryMessageListParams{ConversationID: cmsgSingle,
		StartClientMsgID: "m20", Count: 5, ViewType: 1})
	e.must(err)
	cmsgEq(t, "other view", cmsgSpan(got.MessageList), "15-19")
	cmsgEq(t, "pulls", e.pulledSpans(), "")
	cmsgEq(t, "first view", cmsgSpan(e.history(false, "m41", 5).MessageList), "36-40")
}

func TestHistory_StoredMessagesAreConverted(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.seedConv(cmsgGroup, nil)
	row := cmsgLog(cmsgGroup, cmsgPeer, 1)
	row.LocalEx, row.Ex, row.AttachedInfo = "local", "ex", `{"groupHasReadInfo":{"hasReadCount":3}}`
	e.seedMsgs(cmsgGroup, row)
	got, err := e.c.GetAdvancedHistoryMessageList(e.ctx, sdk.GetAdvancedHistoryMessageListParams{ConversationID: cmsgGroup, Count: 5})
	e.must(err)
	m := got.MessageList[0]
	if m.GroupID != cmsgGroupID || m.TextElem.Content != "text 1" || m.LocalEx != "local" || m.Ex != "ex" ||
		m.AttachedInfoElem.GroupHasReadInfo.HasReadCount != 3 || m.Content != "" {
		t.Errorf("message = %+v", m)
	}
}

func TestLostSeqList(t *testing.T) {
	t.Parallel()
	all := func(first, last int64) (out []int64) {
		for i := first; i <= last; i++ {
			out = append(out, i)
		}
		return out
	}
	for _, tt := range []struct {
		name     string
		min, max int64
		have     []int64
		reverse  bool
		want     string
	}{
		{"nothing lost", 1, 3, []int64{3, 2, 1}, false, ""},
		{"empty range", 5, 4, nil, false, ""},
		{"single", 1, 3, []int64{1, 3}, false, "2"},
		{"exactly the limit", 1, 50, nil, false, "1-50"},
		{"older direction keeps the newest", 1, 51, nil, false, "2-51"},
		{"newer direction keeps the oldest", 1, 51, nil, true, "1-50"},
		{"limit counts only lost seqs", 1, 60, all(1, 10), true, "11-60"},
	} {
		cmsgEq(t, tt.name, cmsgSeqSpan(getLostSeqListWithLimitLength(tt.min, tt.max, tt.have, tt.reverse)), tt.want)
	}
}

func TestMaxAndMinSeqOfAPage(t *testing.T) {
	t.Parallel()
	c := &Conversation{}
	for _, tt := range []struct {
		seqs     []int64
		max, min int64
		have     int
	}{{nil, 0, 0, 0}, {[]int64{0, 0}, 0, 0, 0}, {[]int64{0, 5, 3, 0, 9}, 9, 3, 3}, {[]int64{4}, 4, 4, 1}} {
		var list []*model_struct.LocalChatLog
		for _, s := range tt.seqs {
			list = append(list, &model_struct.LocalChatLog{Seq: s})
		}
		gotMax, gotMin, have := c.getMaxAndMinHaveSeqList(list)
		if gotMax != tt.max || gotMin != tt.min || len(have) != tt.have {
			t.Errorf("%v: %d, %d, %v", tt.seqs, gotMax, gotMin, have)
		}
	}
}

// KNOWN ISSUE, current behavior. A private message must disappear burnDuration seconds after it was
// sent or read. The check compares a time in milliseconds with one in seconds, so messages never
// expire and stay readable in the history.
func TestKnownIssue_BurnedMessagesStayInHistory(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	row := cmsgLog(cmsgSingle, cmsgPeer, 1)
	row.IsRead, row.AttachedInfo = true, fmt.Sprintf(`{"isPrivateChat":true,"burnDuration":1,"hasReadTime":%d}`, cmsgTime(2))
	e.seedMsgs(cmsgSingle, row)
	cmsgEq(t, "messages", len(e.history(false, "", 5).MessageList), 1)
}

func TestHistory_FailedPullIsNotTheEnd(t *testing.T) {
	t.Parallel()
	for name, stored := range map[string][][2]int64{"at the end of the page": {{50, 60}}, "within the page": {{40, 45}, {50, 60}}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := cmsgHistoryEnv(t, 1, 60, stored...)
			e.ws.fail(constant.PullMsgBySeqList, 500, "server down")
			got := e.history(false, "", 20)
			cmsgEq(t, "page", cmsgSpan(got.MessageList), "50-60")
			cmsgEq(t, "error code", got.ErrCode, int32(100))
			cmsgEq(t, "end", got.IsEnd, false)
			cmsgEq(t, "requests", len(e.pulledSeqs()), 1)
		})
	}
}

func TestHistory_FailedPullOfNewerMessages(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		stored [][2]int64
		start  string
		page   string
	}{
		{"gap within the page", [][2]int64{{1, 12}, {17, 20}}, "m10", "11-12"},
		{"gap before the page", [][2]int64{{1, 2}, {17, 20}}, "m2", ""},
		{"gap after the page", [][2]int64{{1, 20}}, "m15", "16-20"},
		{"nothing newer is stored", [][2]int64{{1, 20}}, "m20", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := cmsgHistoryEnv(t, 1, 40, tt.stored...)
			calls := 0
			e.ws.on(constant.PullMsgBySeqList, func([]byte) (proto.Message, error) {
				if calls++; calls > 5 {
					t.Fatal("the failed request is repeated")
				}
				return nil, errs.NewCodeError(500, "server down")
			})
			got := e.history(true, tt.start, 10)
			cmsgEq(t, "page", cmsgSpan(got.MessageList), tt.page)
			cmsgEq(t, "error code", got.ErrCode, int32(100))
			cmsgEq(t, "end", got.IsEnd, false)
			cmsgEq(t, "requests", len(e.pulledSeqs()), 1)
		})
	}
}

func TestHistory_EmptyAnswerDoesNotRestartThePage(t *testing.T) {
	t.Parallel()
	e := cmsgHistoryEnv(t, 1, 40, [2]int64{1, 20})
	calls := 0
	e.ws.on(constant.PullMsgBySeqList, func([]byte) (proto.Message, error) {
		if calls++; calls > 5 {
			t.Fatal("the request is repeated")
		}
		return &msg.GetSeqMessageResp{}, nil
	})
	got := e.history(true, "m20", 10)
	cmsgEq(t, "page", cmsgSpan(got.MessageList), "")
	cmsgEq(t, "end", got.IsEnd, false)
}

func TestHistory_NewerMessagesWithoutAConnection(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	e.messages(cmsgSingle)
	e.c.maxSeqRecorder.Set(cmsgSingle, 5)
	got := e.history(true, "", 10)
	cmsgEq(t, "messages", len(got.MessageList), 0)
}
