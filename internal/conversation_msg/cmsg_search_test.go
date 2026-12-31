package conversation_msg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/cache"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	sdk "github.com/openimsdk/openim-sdk-core/v3/pkg/sdk_params_callback"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/sdkws"
)

func cmsgContent(m *model_struct.LocalChatLog, contentType int32, content string) *model_struct.LocalChatLog {
	m.ContentType, m.Content = contentType, content
	return m
}

func cmsgSearchEnv(t *testing.T) *cmsgEnv {
	t.Helper()
	e := newCmsgEnv(t)
	e.seedStdGroup()
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.LatestMsgSendTime = 10 })
	e.seedConv(cmsgGroup, func(lc *model_struct.LocalConversation) { lc.LatestMsgSendTime = 20 })
	deleted := cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 7), constant.Text, `{"content":"red apple"}`)
	deleted.Status = constant.MsgStatusHasDeleted
	e.seedMsgs(cmsgSingle,
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 1), constant.Text, `{"content":"red apple"}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgSelf, 2), constant.Text, `{"content":"green apple"}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 3), constant.AtText, `{"text":"red pear","isAtSelf":false}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 4), constant.File, `{"fileName":"apple.pdf","filePath":"/red/x","fileSize":1}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 5), constant.Picture, `{"sourcePath":"apple.png"}`),
		cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 6), constant.Custom, `{"data":"apple","description":"desc"}`),
		deleted)
	e.seedMsgs(cmsgGroup, cmsgContent(cmsgLog(cmsgGroup, cmsgOther, 8), constant.Text, `{"content":"apple pie"}`))
	return e
}

// cmsgFound prints the result as "conversation:ids", in result order.
func cmsgFound(r *sdk.SearchLocalMessagesCallback) string {
	var out []string
	for _, item := range r.SearchResultItems {
		var ids []string
		for _, m := range item.MessageList {
			ids = append(ids, m.ClientMsgID)
		}
		out = append(out, item.ConversationID+":"+strings.Join(ids, ","))
	}
	return strings.Join(out, " ")
}

func TestSearch_OneConversation(t *testing.T) {
	t.Parallel()
	e := cmsgSearchEnv(t)
	single := func(ids string) string { return cmsgSingle + ":" + ids }
	for _, tt := range []struct {
		name string
		req  sdk.SearchLocalMessagesParams
		want string
	}{
		{"keyword", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}}, single("m4,m2,m1")},
		{"blank keywords are ignored", sdk.SearchLocalMessagesParams{KeywordList: []string{" ", "", "pear"}}, single("m3")},
		{"any keyword", sdk.SearchLocalMessagesParams{KeywordList: []string{"green", "pear"}, KeywordListMatchType: constant.KeywordMatchOr}, single("m3,m2")},
		{"all keywords", sdk.SearchLocalMessagesParams{KeywordList: []string{"red", "apple"}, KeywordListMatchType: constant.KeywordMatchAnd}, single("m1")},
		{"no match", sdk.SearchLocalMessagesParams{KeywordList: []string{"banana"}}, ""},
		{"field names do not match", sdk.SearchLocalMessagesParams{KeywordList: []string{"content"}}, ""},
		{"keyword and type", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, MessageTypeList: []int{constant.File}}, single("m4")},
		{"type without keyword", sdk.SearchLocalMessagesParams{MessageTypeList: []int{constant.Picture, constant.Custom}}, single("m6,m5")},
		{"sender", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, SenderUserIDList: []string{cmsgSelf}}, single("m2")},
		{"sender without keyword", sdk.SearchLocalMessagesParams{MessageTypeList: []int{constant.Text}, SenderUserIDList: []string{cmsgPeer}}, single("m1")},
		{"until a time", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, SearchTimePosition: cmsgTime(2) / 1000}, single("m2,m1")},
		{"within a period", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, SearchTimePosition: cmsgTime(4) / 1000, SearchTimePeriod: 2}, single("m4,m2")},
		{"first page", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, Count: 2}, single("m4,m2")},
		{"last page", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, Count: 2, PageIndex: 2}, single("m1")},
		{"page after the end", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, Count: 2, PageIndex: 3}, ""},
		{"page of a type", sdk.SearchLocalMessagesParams{MessageTypeList: []int{constant.Picture, constant.Custom}, Count: 1, PageIndex: 2}, single("m5")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.req.ConversationID = cmsgSingle
			if tt.req.Count == 0 {
				tt.req.Count = 100
			}
			if tt.req.PageIndex == 0 {
				tt.req.PageIndex = 1
			}
			got, err := e.c.SearchLocalMessages(e.ctx, &tt.req)
			e.must(err)
			cmsgEq(t, "found", cmsgFound(got), tt.want)
			total := 0
			if tt.want != "" && len(got.SearchResultItems) > 0 {
				total = strings.Count(tt.want, ",") + 1
				item := got.SearchResultItems[0]
				if item.ShowName != "Peer" || item.FaceURL != "peer.png" || item.ConversationType != constant.SingleChatType || item.MessageCount != total {
					t.Errorf("item = %+v", item)
				}
			}
			cmsgEq(t, "total", got.TotalCount, total)
		})
	}
}

func TestSearch_AllConversations(t *testing.T) {
	t.Parallel()
	e := cmsgSearchEnv(t)
	// A conversation without a message table is skipped.
	e.seedConv("si_u_other_u_self", nil)
	for _, tt := range []struct {
		name string
		req  sdk.SearchLocalMessagesParams
		want string
	}{
		{"latest conversation first", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}}, cmsgGroup + ":m8 " + cmsgSingle + ":m4,m2,m1"},
		{"all keywords", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple", "pie"}, KeywordListMatchType: constant.KeywordMatchAnd}, cmsgGroup + ":m8"},
		{"custom messages by description", sdk.SearchLocalMessagesParams{KeywordList: []string{"desc"}, MessageTypeList: []int{constant.Custom}}, cmsgSingle + ":m6"},
		{"pictures have no text", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, MessageTypeList: []int{constant.Picture}}, ""},
		{"type without keyword", sdk.SearchLocalMessagesParams{MessageTypeList: []int{constant.Picture}}, cmsgSingle + ":m5"},
		{"sender", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, SenderUserIDList: []string{cmsgOther}}, cmsgGroup + ":m8"},
		{"period", sdk.SearchLocalMessagesParams{KeywordList: []string{"apple"}, SearchTimePosition: cmsgTime(1) / 1000, SearchTimePeriod: 60}, cmsgSingle + ":m1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := e.c.SearchLocalMessages(e.ctx, &tt.req)
			e.must(err)
			cmsgEq(t, "found", cmsgFound(got), tt.want)
		})
	}
}

func TestSearch_WriteGroupMessages(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv("g_g1", func(lc *model_struct.LocalConversation) {
		lc.ConversationType, lc.GroupID, lc.UserID = constant.WriteGroupChatType, cmsgGroupID, ""
	})
	row := cmsgLog(cmsgGroup, cmsgPeer, 1)
	row.SessionType = constant.WriteGroupChatType
	e.seedMsgs("g_g1", row)
	got, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{KeywordList: []string{"text"}})
	e.must(err)
	cmsgEq(t, "found", cmsgFound(got), "g_g1:m1")
}

func TestSearch_BadRequests(t *testing.T) {
	t.Parallel()
	e := cmsgSearchEnv(t)
	for name, req := range map[string]sdk.SearchLocalMessagesParams{
		"no keyword and no type": {ConversationID: cmsgSingle, PageIndex: 1, Count: 1},
		"nothing at all":         {},
		"page zero":              {ConversationID: cmsgSingle, KeywordList: []string{"x"}, Count: 1},
		"negative page":          {ConversationID: cmsgSingle, KeywordList: []string{"x"}, PageIndex: -1, Count: 1},
		"count zero":             {ConversationID: cmsgSingle, KeywordList: []string{"x"}, PageIndex: 1},
		"unknown conversation":   {ConversationID: "si_a_b", KeywordList: []string{"x"}, PageIndex: 1, Count: 1},
	} {
		if got, err := e.c.SearchLocalMessages(e.ctx, &req); err == nil || got != nil {
			t.Errorf("%s: %v, %v, want an error", name, got, err)
		}
	}
}

func TestSearch_ResetsThePositionOfTheSearchView(t *testing.T) {
	t.Parallel()
	e := cmsgSearchEnv(t)
	for _, view := range []int{cache.ViewHistory, cache.ViewSearch} {
		e.c.messagePullForwardEndSeqMap.Store(cmsgSingle, view, 5)
		e.c.messagePullReverseEndSeqMap.Store(cmsgSingle, view, 5)
	}
	_, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{KeywordList: []string{"x"}})
	e.must(err)
	for _, m := range []*cache.ConversationSeqContextCache{e.c.messagePullForwardEndSeqMap, e.c.messagePullReverseEndSeqMap} {
		_, history := m.Load(cmsgSingle, cache.ViewHistory)
		_, search := m.Load(cmsgSingle, cache.ViewSearch)
		if !history || search {
			t.Errorf("history kept %v, search kept %v", history, search)
		}
	}
}

func TestSearch_FilterByElement(t *testing.T) {
	t.Parallel()
	c := &Conversation{}
	text := func(s string) *sdk_struct.MsgStruct {
		return &sdk_struct.MsgStruct{ContentType: constant.Text, TextElem: &sdk_struct.TextElem{Content: s}}
	}
	for _, tt := range []struct {
		name     string
		msg      *sdk_struct.MsgStruct
		keywords []string
		filtered bool
	}{
		{"text", text("apple"), []string{"apple"}, false},
		{"text without match", text("pear"), []string{"apple"}, true},
		{"text without keyword", text("pear"), nil, false},
		{"mention", &sdk_struct.MsgStruct{ContentType: constant.AtText, AtTextElem: &sdk_struct.AtTextElem{Text: "apple"}}, []string{"apple"}, false},
		{"file name", &sdk_struct.MsgStruct{ContentType: constant.File, FileElem: &sdk_struct.FileElem{FileName: "a", FilePath: "apple"}}, []string{"apple"}, true},
		{"card", &sdk_struct.MsgStruct{ContentType: constant.Card, CardElem: &sdk_struct.CardElem{Nickname: "apple"}}, []string{"apple"}, false},
		{"card without match", &sdk_struct.MsgStruct{ContentType: constant.Card, CardElem: &sdk_struct.CardElem{UserID: "apple"}}, []string{"apple"}, true},
		{"location", &sdk_struct.MsgStruct{ContentType: constant.Location, LocationElem: &sdk_struct.LocationElem{Description: "apple"}}, []string{"apple"}, false},
		{"custom data is not searched", &sdk_struct.MsgStruct{ContentType: constant.Custom, CustomElem: &sdk_struct.CustomElem{Data: "apple"}}, []string{"apple"}, true},
		{"merger title", &sdk_struct.MsgStruct{ContentType: constant.Merger, MergeElem: &sdk_struct.MergeElem{Title: "apple"}}, []string{"apple"}, false},
		{"merged message", &sdk_struct.MsgStruct{ContentType: constant.Merger, MergeElem: &sdk_struct.MergeElem{Title: "x", MultiMessage: []*sdk_struct.MsgStruct{text("pear"), text("apple")}}}, []string{"apple"}, false},
		{"quote text", &sdk_struct.MsgStruct{ContentType: constant.Quote, QuoteElem: &sdk_struct.QuoteElem{Text: "apple"}}, []string{"apple"}, false},
		{"quoted message", &sdk_struct.MsgStruct{ContentType: constant.Quote, QuoteElem: &sdk_struct.QuoteElem{Text: "x", QuoteMessage: text("apple")}}, []string{"apple"}, false},
		{"quote without match", &sdk_struct.MsgStruct{ContentType: constant.Quote, QuoteElem: &sdk_struct.QuoteElem{Text: "x", QuoteMessage: text("pear")}}, []string{"apple"}, true},
		{"picture", &sdk_struct.MsgStruct{ContentType: constant.Picture}, nil, false},
		{"picture with keyword", &sdk_struct.MsgStruct{ContentType: constant.Picture}, []string{"apple"}, true},
		{"sound with keyword", &sdk_struct.MsgStruct{ContentType: constant.Sound}, []string{"apple"}, true},
		{"video with keyword", &sdk_struct.MsgStruct{ContentType: constant.Video}, []string{"apple"}, true},
		{"other type", &sdk_struct.MsgStruct{ContentType: constant.RevokeNotification}, nil, true},
	} {
		cmsgEq(t, tt.name, c.filterMsg(tt.msg, &sdk.SearchLocalMessagesParams{KeywordList: tt.keywords}), tt.filtered)
	}
}

func TestSearch_MergedRecords(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	e.seedMsgs(cmsgSingle, cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 1), constant.Merger, `{"title":"records","multiMessage":[{"contentType":101,"textElem":{"content":"pear"}}]}`))
	for keyword, want := range map[string]string{"textElem": "", "pear": cmsgSingle + ":m1", "records": cmsgSingle + ":m1"} {
		got, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{KeywordList: []string{keyword}, MessageTypeList: []int{constant.Merger}})
		e.must(err)
		cmsgEq(t, "found with "+keyword, cmsgFound(got), want)
	}
}

func TestSearch_KeywordInTheRequestedTypesOfOneConversation(t *testing.T) {
	t.Parallel()
	e := cmsgSearchEnv(t)
	e.seedMsgs(cmsgSingle, cmsgContent(cmsgLog(cmsgSingle, cmsgPeer, 9), constant.Quote, `{"text":"green tea","quoteMessage":{}}`))
	for _, tt := range []struct {
		types []int
		want  string
	}{{[]int{constant.Quote}, cmsgSingle + ":m9"}, {[]int{constant.Quote, constant.Text}, cmsgSingle + ":m9,m2"},
		{[]int{constant.Picture}, ""}, {nil, cmsgSingle + ":m2"}} {
		got, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{ConversationID: cmsgSingle, KeywordList: []string{"green"},
			MessageTypeList: tt.types, PageIndex: 1, Count: 10})
		e.must(err)
		cmsgEq(t, fmt.Sprint("found in ", tt.types), cmsgFound(got), tt.want)
	}
}

// The sender decides what a message contains, so incomplete ones must not break the search.
func TestSearch_IncompleteMessagesAreSkipped(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	var types []int
	var list []*sdkws.MsgData
	for _, content := range []struct {
		contentType int32
		content     string
	}{
		{constant.Quote, `{"text":"x"}`},
		{constant.Quote, `{"text":"x","quoteMessage":{"contentType":101}}`},
		{constant.Quote, `{"text":"x","quoteMessage":{"contentType":114}}`},
		{constant.Merger, `{"title":"x text","multiMessage":[null,{"contentType":107},{"contentType":106},{"contentType":105},{"contentType":108},{"contentType":109},{"contentType":110}]}`},
		{constant.Text, `null`}, {constant.AtText, `null`}, {constant.File, `null`}, {constant.Merger, `null`}, {constant.Quote, `null`},
	} {
		m := cmsgData(cmsgSingle, cmsgPeer, int64(len(list)+1))
		m.ContentType, m.Content = content.contentType, []byte(content.content)
		list, types = append(list, m), append(types, int(content.contentType))
	}
	e.receive(cmsgSingle, list...)
	for _, keyword := range []string{"tex", "ul"} { // both are in the stored JSON
		_, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{KeywordList: []string{keyword}, MessageTypeList: types})
		e.must(err)
	}
	got, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{KeywordList: []string{"tex"}, MessageTypeList: types})
	e.must(err)
	cmsgEq(t, "found", cmsgFound(got), cmsgSingle+":m4")
}

func TestFindMessageList(t *testing.T) {
	t.Parallel()
	e := cmsgSearchEnv(t)
	got, err := e.c.FindMessageList(e.ctx, []*sdk.ConversationArgs{
		{ConversationID: cmsgSingle, ClientMsgIDList: []string{"m1", "m3", "ghost"}},
		{ConversationID: "si_a_b", ClientMsgIDList: []string{"m1"}},
		{ConversationID: cmsgGroup, ClientMsgIDList: []string{"m8"}},
		{ConversationID: cmsgGroup},
	})
	e.must(err)
	cmsgEq(t, "total", got.TotalCount, 3)
	var out []string
	for _, item := range got.FindResultItems {
		out = append(out, fmt.Sprint(item.ConversationID, item.ShowName, item.ConversationType, item.MessageCount))
	}
	cmsgEq(t, "items", strings.Join(out, " "), "si_u_peer_u_selfPeer1 2 sg_g1Group3 1 sg_g1Group3 0")
	cmsgEq(t, "newest first", got.FindResultItems[0].MessageList[0].ClientMsgID, "m3")
	empty, err := e.c.FindMessageList(e.ctx, nil)
	e.must(err)
	cmsgEq(t, "nothing requested", empty.TotalCount, 0)
}

func TestSearch_FindsMessagesOfTheLastSecond(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	e.seedConv(cmsgSingle, nil)
	row := cmsgLog(cmsgSingle, cmsgPeer, 1)
	row.SendTime = time.Now().Add(-1100 * time.Millisecond).UnixMilli()
	e.seedMsgs(cmsgSingle, row)
	got, err := e.c.SearchLocalMessages(e.ctx, &sdk.SearchLocalMessagesParams{KeywordList: []string{"text"}})
	e.must(err)
	cmsgEq(t, "found", got.TotalCount, 1)
}
