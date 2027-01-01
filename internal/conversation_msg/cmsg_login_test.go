package conversation_msg

import (
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/internal/interaction"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	pbConversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
)

// The server treats a user as offline until about one second after the login and pushes nothing to them. A message
// stored in that time has to arrive and to be counted although no push follows. The wait of 3 s is a constant.
func TestLogin_MessageStoredBeforeTheUserCountsAsOnline(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	var stored atomic.Int64 // the newest message on the server
	stored.Store(10)
	conversations := []*pbConversation.Conversation{cmsgServerConv(cmsgSingle, false)}
	e.serveIncr(&pbConversation.GetIncrementalConversationResp{VersionID: "v", Version: 1, Insert: conversations})
	e.api.on("/conversation/get_conversations", func([]byte) (any, error) {
		return &pbConversation.GetConversationsResp{Conversations: conversations}, nil
	})
	e.ws.on(constant.GetNewestSeq, func([]byte) (proto.Message, error) {
		return &sdkws.GetMaxSeqResp{MaxSeqs: map[string]int64{cmsgSingle: stored.Load()}}, nil
	})
	e.ws.on(constant.GetConvMaxReadSeq, func([]byte) (proto.Message, error) {
		return &msg.GetConversationsHasReadAndMaxSeqResp{Seqs: map[string]*msg.Seqs{cmsgSingle: {MaxSeq: stored.Load()}}}, nil
	})
	e.ws.on(constant.PullMsgByRange, func(data []byte) (proto.Message, error) {
		var req sdkws.PullMessageBySeqsReq
		if err := proto.Unmarshal(data, &req); err != nil {
			return nil, err
		}
		resp := &sdkws.PullMessageBySeqsResp{Msgs: map[string]*sdkws.PullMsgs{}}
		for _, r := range req.SeqRanges {
			list := &sdkws.PullMsgs{}
			for seq := max(r.Begin, r.End-r.Num+1, 1); seq <= r.End; seq++ {
				list.Msgs = append(list.Msgs, cmsgData(r.ConversationID, cmsgPeer, seq))
			}
			resp.Msgs[r.ConversationID] = list
		}
		return resp, nil
	})
	commands := make(chan common.Cmd2Value, 1)
	syncer := interaction.NewMsgSyncer(e.queue, commands, e.mgr)
	syncer.SetLoginUserID(cmsgSelf)
	syncer.SetDataBase(e.db)
	e.must(syncer.LoadSeq(e.ctx))
	go syncer.DoListener(e.ctx)
	unread := func() int32 {
		n, err := e.db.GetTotalUnreadMsgCountDB(e.ctx)
		e.must(err)
		return n
	}

	commands <- common.Cmd2Value{Cmd: constant.CmdConnSuccesss, Ctx: e.ctx}
	e.pumpUntil("the first sync", func() bool { return e.hasConv(cmsgSingle) && len(e.messages(cmsgSingle)) == 1 })
	cmsgEq(t, "unread after the login", unread(), int32(10))

	stored.Store(11)
	e.pumpUntil("the message without a push", func() bool { return len(e.messages(cmsgSingle)) == 2 })
	cmsgEq(t, "unread", unread(), int32(11))
	cmsgEq(t, "newest message", e.latest(cmsgSingle).Seq, int64(11))
}
