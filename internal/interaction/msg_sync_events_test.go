package interaction

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/errs"
)

// Complements msg_sync_test.go: events, failures, wakeup and reinstallation.

// failingSyncDB returns the configured errors.
type failingSyncDB struct {
	*fakeSyncDB
	listErr, notifErr, versionErr, saveNotifErr error
	seqErr                                      map[string]error
}

func (f *failingSyncDB) GetAllConversationIDList(ctx context.Context) ([]string, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.fakeSyncDB.GetAllConversationIDList(ctx)
}

func (f *failingSyncDB) CheckConversationNormalMsgSeq(ctx context.Context, id string) (int64, error) {
	if err := f.seqErr[id]; err != nil {
		return 0, err
	}
	return f.fakeSyncDB.CheckConversationNormalMsgSeq(ctx, id)
}

func (f *failingSyncDB) GetNotificationAllSeqs(ctx context.Context) ([]*model_struct.NotificationSeqs, error) {
	if f.notifErr != nil {
		return nil, f.notifErr
	}
	return f.fakeSyncDB.GetNotificationAllSeqs(ctx)
}

func (f *failingSyncDB) GetAppSDKVersion(ctx context.Context) (*model_struct.LocalAppSDKVersion, error) {
	if f.versionErr != nil {
		return nil, f.versionErr
	}
	return f.fakeSyncDB.GetAppSDKVersion(ctx)
}

func (f *failingSyncDB) BatchInsertNotificationSeq(ctx context.Context, seqs []*model_struct.NotificationSeqs) error {
	if f.saveNotifErr != nil {
		return f.saveNotifErr
	}
	return f.fakeSyncDB.BatchInsertNotificationSeq(ctx, seqs)
}

// newScriptedSyncer answers every request of the syncer with fn.
func newScriptedSyncer(t *testing.T, fn func(req GeneralWsReq) (proto.Message, error)) (*MsgSyncer, context.Context, chan common.Cmd2Value) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	conn := &LongConnMgr{send: make(chan Message)}
	queue := make(chan common.Cmd2Value, 100)
	m := NewMsgSyncer(queue, nil, conn)
	m.SetLoginUserID(testUser)
	m.SetDataBase(&fakeSyncDB{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case req := <-conn.send:
				body, err := fn(req.Message)
				if err != nil {
					req.Resp <- &GeneralWsResp{ErrCode: 500, ErrMsg: err.Error()}
					continue
				}
				data, err := proto.Marshal(body)
				if err != nil {
					t.Error(err)
				}
				req.Resp <- &GeneralWsResp{Data: data}
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return m, ccontext.WithInfo(ccontext.WithOperationID(ctx, "test"), &ccontext.GlobalConfig{UserID: testUser, IMConfig: &sdk_struct.IMConfig{}}), queue
}

// drainEvents lists commands, and for sync flags the flag, in order.
func drainEvents(queue chan common.Cmd2Value) (events []string) {
	names := map[int]string{constant.MsgSyncBegin: "begin", constant.MsgSyncEnd: "end", constant.MsgSyncFailed: "failed",
		constant.AppDataSyncStart: "reinstall begin", constant.AppDataSyncFinish: "reinstall end"}
	for len(queue) > 0 {
		c := <-queue
		if v, ok := c.Value.(sdk_struct.CmdNewMsgComeToConversation); ok && c.Cmd == constant.CmdSyncFlag {
			events = append(events, names[v.SyncFlag])
		} else {
			events = append(events, c.Cmd)
		}
	}
	return events
}

func TestLoadSeq_Failures(t *testing.T) {
	boom := errors.New("disk error")
	for name, db := range map[string]*failingSyncDB{
		"conversation list":   {fakeSyncDB: &fakeSyncDB{}, listErr: boom},
		"installed version":   {fakeSyncDB: &fakeSyncDB{}, versionErr: boom},
		"notification seqs":   {fakeSyncDB: &fakeSyncDB{conversationIDs: []string{testConv}}, notifErr: boom},
		"without any session": {fakeSyncDB: &fakeSyncDB{version: &model_struct.LocalAppSDKVersion{Installed: true}}, notifErr: boom},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSyncFixture(t, nil)
			f.m.SetDataBase(db)
			if err := f.m.LoadSeq(f.ctx); !errors.Is(err, boom) {
				t.Fatalf("error = %v, want %v", err, boom)
			}
			assertEqual(t, "reinstalled", f.m.reinstalled, false)
		})
	}
}

func TestLoadSeq_OneUnreadableConversationDoesNotStopTheOthers(t *testing.T) {
	f := newSyncFixture(t, nil)
	f.m.SetDataBase(&failingSyncDB{
		fakeSyncDB: &fakeSyncDB{conversationIDs: []string{"si_a", "si_b"}, localSeqs: map[string]int64{"si_a": 3, "si_b": 4}},
		seqErr:     map[string]error{"si_a": errors.New("no such table")},
	})
	if err := f.m.LoadSeq(f.ctx); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "synced seqs", f.m.syncedMaxSeqs, map[string]int64{"si_b": 4})
}

func TestLoadSeq_DetectsReinstallation(t *testing.T) {
	for name, c := range map[string]struct {
		db   *failingSyncDB
		want bool
	}{
		"no version record":           {&failingSyncDB{fakeSyncDB: &fakeSyncDB{}, versionErr: errs.ErrRecordNotFound}, true},
		"first sync never finished":   {&failingSyncDB{fakeSyncDB: &fakeSyncDB{version: &model_struct.LocalAppSDKVersion{}}}, true},
		"installed, no conversations": {&failingSyncDB{fakeSyncDB: &fakeSyncDB{version: &model_struct.LocalAppSDKVersion{Installed: true}}}, false},
		"has conversations":           {&failingSyncDB{fakeSyncDB: &fakeSyncDB{conversationIDs: []string{testConv}}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSyncFixture(t, nil)
			f.m.SetDataBase(c.db)
			if err := f.m.LoadSeq(f.ctx); err != nil {
				t.Fatal(err)
			}
			assertEqual(t, "reinstalled", f.m.reinstalled, c.want)
		})
	}
}

func TestSyncEvents_WakeupSyncsDataAndMessages(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	f.maxSeqs[testConv] = 60
	f.m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: constant.CmdWakeUpDataSync, Ctx: f.ctx})
	assertEqual(t, "first command", (<-f.queue).Cmd, constant.CmdSyncData)
	assertEqual(t, "messages", f.delivered(constant.CmdNewMsgCome), map[string][]int64{testConv: seqRange(51, 60)})
	assertEqual(t, "synced seq", f.m.syncedMaxSeqs[testConv], int64(60))
}

func TestSyncEvents_FailedWakeupKeepsTheProgress(t *testing.T) {
	m, ctx, queue := newScriptedSyncer(t, func(GeneralWsReq) (proto.Message, error) { return nil, errors.New("busy") })
	m.syncedMaxSeqs[testConv] = 10
	m.doWakeupDataSync(ctx)
	assertEqual(t, "events", drainEvents(queue), []string{constant.CmdSyncData})
	assertEqual(t, "synced seq", m.syncedMaxSeqs[testConv], int64(10))
}

func TestSyncEvents_ManualSyncOnlyAsksForTheGivenConversations(t *testing.T) {
	var asked []string
	m, ctx, queue := newScriptedSyncer(t, func(req GeneralWsReq) (proto.Message, error) {
		if req.ReqIdentifier == constant.GetConvMaxReadSeq {
			var in msg.GetConversationsHasReadAndMaxSeqReq
			if err := proto.Unmarshal(req.Data, &in); err != nil {
				return nil, err
			}
			asked = append(asked, in.UserID)
			asked = append(asked, in.ConversationIDs...)
			return &msg.GetConversationsHasReadAndMaxSeqResp{Seqs: map[string]*msg.Seqs{testConv: {MaxSeq: 12, HasReadSeq: 3}}}, nil
		}
		return &sdkws.PullMessageBySeqsResp{Msgs: map[string]*sdkws.PullMsgs{testConv: seqMsgs(11, 12)}}, nil
	})
	m.syncedMaxSeqs[testConv] = 10
	m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: constant.CmdIMMessageSync, Ctx: ctx, Value: []string{testConv}})
	assertEqual(t, "request", asked, []string{testUser, testConv})
	assertEqual(t, "events", drainEvents(queue), []string{constant.CmdNewMsgCome})
	assertEqual(t, "synced seq", m.syncedMaxSeqs[testConv], int64(12))

	m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: constant.CmdIMMessageSync, Ctx: ctx, Value: "not a list"})
	m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: "unknown", Ctx: ctx})
	assertEqual(t, "events for invalid commands", len(queue), 0)
	assertEqual(t, "requests", len(asked), 2)
}

func TestSyncEvents_FailedManualSyncChangesNothing(t *testing.T) {
	m, ctx, queue := newScriptedSyncer(t, func(GeneralWsReq) (proto.Message, error) { return nil, errors.New("busy") })
	m.syncedMaxSeqs[testConv] = 10
	m.doIMMessageSync(ctx, []string{testConv})
	assertEqual(t, "events, synced seq", []int64{int64(len(queue)), m.syncedMaxSeqs[testConv]}, []int64{0, 10})
}

func TestSyncListener_HandlesPushesUntilLogout(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	in := make(chan common.Cmd2Value, 1)
	f.m.PushMsgAndMaxSeqCh = in
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() { defer close(done); f.m.DoListener(ctx) }()
	in <- common.Cmd2Value{Cmd: constant.CmdPushMsg, Ctx: f.ctx, Value: chatPush(testConv, 11)}
	assertEqual(t, "command", recvOrFail(t, f.queue, "the message").Cmd, constant.CmdNewMsgCome)
	cancel()
	recvOrFail(t, done, "the end of the listener")
}

// The waits of 2 s between the attempts are constants.
func TestReconnect_AsksForTheMaxSeqsAgainAfterAFailure(t *testing.T) {
	t.Parallel()
	requests := 0
	m, ctx, queue := newScriptedSyncer(t, func(req GeneralWsReq) (proto.Message, error) {
		requests++
		if requests == 1 {
			return nil, errors.New("busy")
		}
		return &sdkws.GetMaxSeqResp{}, nil
	})
	m.doConnected(ctx)
	assertEqual(t, "requests", requests, 2)
	assertEqual(t, "events", drainEvents(queue), []string{"begin", "end"})
}

// The waits of 2 s and 4 s between the attempts are constants.
func TestReconnect_ReportsFailureAfterThreeAttempts(t *testing.T) {
	t.Parallel()
	requests := 0
	m, ctx, queue := newScriptedSyncer(t, func(GeneralWsReq) (proto.Message, error) { requests++; return nil, errors.New("busy") })
	m.syncedMaxSeqs[testConv] = 10
	m.doConnected(ctx)
	assertEqual(t, "requests", requests, 3)
	assertEqual(t, "events", drainEvents(queue), []string{"begin", "failed"})
	assertEqual(t, "synced seq", m.syncedMaxSeqs[testConv], int64(10))
}

func TestReconnect_FailedPullIsReportedAsFailedSync(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	f.maxSeqs[testConv], f.pullErr = 12, true
	f.m.doConnected(f.ctx)
	assertEqual(t, "events", drainEvents(f.queue), []string{"begin", "failed"})
	assertEqual(t, "synced seq", f.m.syncedMaxSeqs[testConv], int64(10))
}

// KNOWN ISSUE, current behavior. A connection event within 5 s of the previous one is dropped, although messages may
// have been missed in between. They stay missing until the conversation gets its next message or the next reconnect.
// Right behavior: remember the event and synchronize again.
func TestKnownIssue_SecondReconnectWithinFiveSecondsIsNotSynced(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	f.maxSeqs[testConv] = 10
	connected := common.Cmd2Value{Cmd: constant.CmdConnSuccesss, Ctx: f.ctx}
	f.m.handlePushMsgAndEvent(connected)
	assertEqual(t, "events", drainEvents(f.queue), []string{"begin", "end"})

	f.maxSeqs[testConv] = 12 // two messages arrive while the connection is down for a moment
	f.m.handlePushMsgAndEvent(connected)
	f.m.handlePushMsgAndEvent(common.Cmd2Value{Cmd: constant.CmdWakeUpDataSync, Ctx: f.ctx})
	assertEqual(t, "events", len(f.queue), 0)
	assertEqual(t, "synced seq", f.m.syncedMaxSeqs[testConv], int64(10))
}

// KNOWN ISSUE, current behavior. Only the last seq of a push is looked at. When the messages are not in order, the
// newest one is dropped until the conversation gets another message or the next reconnect.
// Right behavior: deliver 11 and 12.
func TestKnownIssue_OutOfOrderPushDropsTheNewestMessage(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	f.push(testConv, 12, 11)
	assertEqual(t, "delivered", f.delivered(constant.CmdNewMsgCome), map[string][]int64{testConv: {11}})
	assertEqual(t, "synced seq", f.m.syncedMaxSeqs[testConv], int64(11))
	f.push(testConv, 13)
	assertEqual(t, "delivered later", f.delivered(constant.CmdNewMsgCome), map[string][]int64{testConv: {12, 13}})
}

func TestPush_OverlapOnlyPullsTheMissingPart(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	f.push(testConv, 10, 11)
	assertEqual(t, "delivered", f.delivered(constant.CmdNewMsgCome), map[string][]int64{testConv: {11}})
}

func TestPush_MixedSeqsAndConversations(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{"si_a": 1, "si_b": 1})
	f.m.doPushMsg(f.ctx, &sdkws.PushMessages{Msgs: map[string]*sdkws.PullMsgs{
		"si_a": seqMsgs(0, 2), // an online-only message followed by a stored one
		"si_b": seqMsgs(4),
		"si_c": {},
	}})
	assertEqual(t, "delivered", f.delivered(constant.CmdNewMsgCome), map[string][]int64{"si_a": {0, 2}, "si_b": {2, 3, 4}})
	assertEqual(t, "synced seqs", f.m.syncedMaxSeqs, map[string]int64{"si_a": 2, "si_b": 4})
	f.m.doPushMsg(f.ctx, &sdkws.PushMessages{})
	assertEqual(t, "events for an empty push", len(f.queue), 0)
}

func TestReinstall_ReportsItsOwnProgressAndTotal(t *testing.T) {
	f := newSyncFixture(t, nil)
	f.m.reinstalled = true
	for i := 0; i < 250; i++ {
		f.maxSeqs[fmt.Sprintf("si_%d", i)] = 3
	}
	f.maxSeqs["n_empty"] = 0
	f.m.doConnected(f.ctx)
	seen, batches := make(map[string]bool), 0
	assertEqual(t, "first event", (<-f.queue).Value.(sdk_struct.CmdNewMsgComeToConversation).SyncFlag, constant.AppDataSyncStart)
	for len(f.queue) > 1 {
		v := (<-f.queue).Value.(sdk_struct.CmdMsgSyncInReinstall)
		assertEqual(t, "total", v.Total, 250)
		batches++
		for id, msgs := range v.Msgs {
			assertEqual(t, "messages of "+id, len(msgs.Msgs), 1)
			seen[id] = true
		}
	}
	assertEqual(t, "conversations, batches", []int{len(seen), batches}, []int{250, 3})
	assertEqual(t, "last event", (<-f.queue).Value.(sdk_struct.CmdNewMsgComeToConversation).SyncFlag, constant.AppDataSyncFinish)
	if _, ok := f.m.syncedMaxSeqs["n_empty"]; ok {
		t.Fatal("an empty notification conversation needs no progress record")
	}
}

func TestReinstall_FailureToSaveNotificationSeqsDoesNotStopTheSync(t *testing.T) {
	f := newSyncFixture(t, nil)
	f.m.reinstalled = true
	f.m.SetDataBase(&failingSyncDB{fakeSyncDB: f.db, saveNotifErr: errors.New("disk full")})
	f.m.compareSeqsAndBatchSync(f.ctx, map[string]int64{testConv: 2, testNotif: 3}, connectPullNums)
	assertEqual(t, "delivered", f.delivered(constant.CmdMsgSyncInReinstall), map[string][]int64{testConv: {2}})
}

func TestReinstall_FailedSyncIsRepeatedByTheNextConnection(t *testing.T) {
	f := newSyncFixture(t, nil)
	f.m.reinstalled, f.pullErr = true, true
	f.maxSeqs[testConv], f.maxSeqs[testNotif] = 5, 3
	f.m.doConnected(f.ctx)
	assertEqual(t, "events", drainEvents(f.queue), []string{"reinstall begin", "failed"})
	assertEqual(t, "reinstalled", f.m.reinstalled, true)
	if f.db.version != nil && f.db.version.Installed {
		t.Fatal("the installation is recorded as complete")
	}
	assertEqual(t, "synced seqs", f.m.syncedMaxSeqs, map[string]int64{testNotif: 3})

	// Old notifications are skipped after an installation, but not the ones that arrived since the first attempt.
	f.pullErr, f.maxSeqs[testNotif] = false, 4
	f.m.compareSeqsAndBatchSync(f.ctx, f.maxSeqs, connectPullNums)
	assertEqual(t, "delivered", f.delivered(constant.CmdMsgSyncInReinstall, constant.CmdNotification), map[string][]int64{testConv: {5}, testNotif: {4}})
	assertEqual(t, "reinstalled", f.m.reinstalled, false)
	assertEqual(t, "installation recorded", f.db.version.Installed, true)
	assertEqual(t, "synced seqs", f.m.syncedMaxSeqs, map[string]int64{testConv: 5, testNotif: 4})
}

// The newest message of a conversation may be deleted. The session list then needs the last visible one.
func TestReinstall_DeletedLastMessageIsReplacedByTheLastVisibleOne(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("lookup fails %v", failed), func(t *testing.T) {
			var looked []string
			m, ctx, queue := newScriptedSyncer(t, func(req GeneralWsReq) (proto.Message, error) {
				if req.ReqIdentifier == constant.PullConvLastMessage {
					var in msg.GetLastMessageReq
					if err := proto.Unmarshal(req.Data, &in); err != nil {
						return nil, err
					}
					looked = append(looked, in.ConversationIDs...)
					if failed {
						return nil, errors.New("busy")
					}
					return &msg.GetLastMessageResp{Msgs: map[string]*sdkws.MsgData{"si_deleted": {Seq: 7}}}, nil
				}
				return &sdkws.PullMessageBySeqsResp{Msgs: map[string]*sdkws.PullMsgs{
					"si_deleted": {Msgs: []*sdkws.MsgData{{Seq: 9, Status: constant.MsgStatusHasDeleted}}},
					"si_visible": {Msgs: []*sdkws.MsgData{{Seq: 9, Status: constant.MsgStatusSendSuccess}}},
				}}, nil
			})
			m.reinstalled = true
			m.compareSeqsAndBatchSync(ctx, map[string]int64{"si_deleted": 9, "si_visible": 9}, connectPullNums)
			assertEqual(t, "looked up", looked, []string{"si_deleted"})
			want := map[string][]int64{"si_deleted": {7}, "si_visible": {9}}
			if failed {
				want["si_deleted"] = []int64{9}
			}
			assertEqual(t, "delivered", pushedSeqs((<-queue).Value.(sdk_struct.CmdMsgSyncInReinstall).Msgs), want)
			assertEqual(t, "synced seq", m.syncedMaxSeqs["si_deleted"], int64(9))
		})
	}
}

func TestSync_NothingToDoSendsNoRequest(t *testing.T) {
	f := newSyncFixture(t, map[string]int64{testConv: 10})
	f.m.compareSeqsAndBatchSync(f.ctx, nil, defaultPullNums)
	f.m.reinstalled = true
	f.m.compareSeqsAndBatchSync(f.ctx, map[string]int64{testConv: 10}, defaultPullNums)
	assertEqual(t, "pulls, events", []int{len(f.pulls), len(f.queue)}, []int{0, 0})
}

func TestStartSync_BlocksASecondRunAtFirst(t *testing.T) {
	f := newSyncFixture(t, nil)
	assertEqual(t, "first, second", []bool{f.m.startSync(), f.m.startSync()}, []bool{true, false})
}

func TestIsNotification(t *testing.T) {
	for id, want := range map[string]bool{"n_a_b": true, "sn_a_b": false, "si_a_b": false, "sg_n_1": false, "": false} {
		assertEqual(t, id, IsNotification(id), want)
	}
}
