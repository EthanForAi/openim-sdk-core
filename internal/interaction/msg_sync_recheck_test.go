package interaction

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/protocol/sdkws"
)

// recheckServer has one conversation and answers the seq and pull requests of a syncer.
type recheckServer struct {
	maxSeq atomic.Int64
	asked  atomic.Int32 // requests for the max seqs
}

// startRecheck runs the listener of a syncer that has everything up to seq 10.
func startRecheck(t *testing.T, delay time.Duration) (*recheckServer, func(cmd string), chan common.Cmd2Value) {
	s := &recheckServer{}
	s.maxSeq.Store(10)
	m, ctx, queue := newScriptedSyncer(t, func(req GeneralWsReq) (proto.Message, error) {
		if req.ReqIdentifier == constant.GetNewestSeq {
			s.asked.Add(1)
			return &sdkws.GetMaxSeqResp{MaxSeqs: map[string]int64{testConv: s.maxSeq.Load()}}, nil
		}
		var in sdkws.PullMessageBySeqsReq
		if err := proto.Unmarshal(req.Data, &in); err != nil {
			return nil, err
		}
		r := in.SeqRanges[0]
		return &sdkws.PullMessageBySeqsResp{Msgs: map[string]*sdkws.PullMsgs{testConv: seqMsgs(seqRange(max(r.Begin, r.End-r.Num+1), r.End)...)}}, nil
	})
	m.syncedMaxSeqs[testConv] = 10
	m.recheckDelay = delay
	commands := make(chan common.Cmd2Value)
	m.PushMsgAndMaxSeqCh = commands
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); m.DoListener(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return s, func(cmd string) { commands <- common.Cmd2Value{Cmd: cmd, Ctx: ctx} }, queue
}

func TestRecheck_PullsAMessageThatWasNotPushed(t *testing.T) {
	t.Parallel()
	s, send, queue := startRecheck(t, 200*time.Millisecond)
	send(constant.CmdConnSuccesss)
	for _, event := range []string{"begin", "end"} {
		assertEqual(t, "command of "+event, recvOrFail(t, queue, event).Cmd, constant.CmdSyncFlag)
	}
	s.maxSeq.Store(12)
	assertEqual(t, "command", recvOrFail(t, queue, "the messages").Cmd, constant.CmdNewMsgCome)
	time.Sleep(500 * time.Millisecond)
	assertEqual(t, "requests, further events", []int{int(s.asked.Load()), len(queue)}, []int{2, 0})
}

func TestRecheck_OnlyOnceAndSilentWithoutNewMessages(t *testing.T) {
	t.Parallel()
	s, send, queue := startRecheck(t, 300*time.Millisecond)
	send(constant.CmdConnSuccesss)
	assertEqual(t, "command", recvOrFail(t, queue, "the begin").Cmd, constant.CmdSyncFlag)
	assertEqual(t, "command", recvOrFail(t, queue, "the end").Cmd, constant.CmdSyncFlag)
	first := s.asked.Load()
	send(constant.CmdConnSuccesss) // the connection was lost for a moment
	send("unknown")                // returns once the connection was handled
	synced := s.asked.Load()
	drainEvents(queue)
	time.Sleep(time.Second)
	assertEqual(t, "requests of the first connection", first, int32(1))
	assertEqual(t, "requests after the last connection", s.asked.Load()-synced, int32(1))
	assertEqual(t, "events", len(queue), 0)
}

func TestRecheck_FailureKeepsTheProgress(t *testing.T) {
	m, ctx, queue := newScriptedSyncer(t, func(GeneralWsReq) (proto.Message, error) { return nil, errors.New("busy") })
	m.syncedMaxSeqs[testConv] = 10
	m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: constant.CmdRecheckSeqs, Ctx: ctx})
	assertEqual(t, "events, synced seq", []int64{int64(len(queue)), m.syncedMaxSeqs[testConv]}, []int64{0, 10})
}

// The first sync after an installation reports its progress. When it has failed, the next connection repeats it.
func TestRecheck_LeavesAFailedFirstSyncToTheNextConnection(t *testing.T) {
	asked := 0
	m, ctx, queue := newScriptedSyncer(t, func(GeneralWsReq) (proto.Message, error) { asked++; return &sdkws.GetMaxSeqResp{}, nil })
	m.reinstalled = true
	m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: constant.CmdRecheckSeqs, Ctx: ctx})
	assertEqual(t, "requests, events", []int{asked, len(queue)}, []int{0, 0})
	assertEqual(t, "reinstalled", m.reinstalled, true)
	assertEqual(t, "version", m.db.(*fakeSyncDB).version, (*model_struct.LocalAppSDKVersion)(nil))
}
