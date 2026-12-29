package conversation_msg

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/third"
	"github.com/openimsdk/tools/errs"
)

const cmsgServerTime = int64(1_700_000_500_000)

// acceptSends makes the gateway accept every message.
func (e *cmsgEnv) acceptSends() *cmsgEnv {
	e.ws.on(constant.SendMsg, func(data []byte) (proto.Message, error) {
		var m sdkws.MsgData
		if err := proto.Unmarshal(data, &m); err != nil {
			return nil, err
		}
		return &msg.SendMsgResp{ServerMsgID: "srv-" + m.ClientMsgID, ClientMsgID: m.ClientMsgID, SendTime: cmsgServerTime}, nil
	})
	return e
}

type cmsgSendFunc func(ctx context.Context, s *sdk_struct.MsgStruct, recvID, groupID string, p *sdkws.OfflinePushInfo, online bool) (*sdk_struct.MsgStruct, error)

func (e *cmsgEnv) senders() map[string]cmsgSendFunc {
	return map[string]cmsgSendFunc{"send": e.c.sendMessage, "send without upload": e.c.sendMessageNotOss}
}

func (e *cmsgEnv) text(s string) *sdk_struct.MsgStruct {
	e.t.Helper()
	m, err := e.c.CreateTextMessage(e.ctx, s)
	e.must(err)
	return m
}

// settle waits until the preview shows the final state of the message. A forwarded message is stored
// as sent before the request, so for a success the ID given by the server is what counts.
func (e *cmsgEnv) settle(convID, id string, status int32) {
	e.t.Helper()
	e.pumpUntil("message "+id+" to settle", func() bool {
		lc, err := e.db.GetConversation(e.ctx, convID)
		if err != nil {
			return false
		}
		var latest sdk_struct.MsgStruct
		_ = json.Unmarshal([]byte(lc.LatestMsg), &latest)
		return latest.ClientMsgID == id && latest.Status == status && (status != constant.MsgStatusSendSuccess || latest.ServerMsgID != "")
	})
}

func (e *cmsgEnv) sendingRows() int {
	e.t.Helper()
	rows, err := e.db.GetAllSendingMessages(e.ctx)
	e.must(err)
	return len(rows)
}

func cmsgAllTypes(quoted *sdk_struct.MsgStruct) map[string]func(*sdk_struct.MsgStruct) any {
	set := func(ct int32, f func(*sdk_struct.MsgStruct) any) func(*sdk_struct.MsgStruct) any {
		return func(m *sdk_struct.MsgStruct) any { m.ContentType, m.TextElem = ct, nil; return f(m) }
	}
	return map[string]func(*sdk_struct.MsgStruct) any{
		"text": func(m *sdk_struct.MsgStruct) any { return m.TextElem },
		"at": set(constant.AtText, func(m *sdk_struct.MsgStruct) any {
			m.AtTextElem = &sdk_struct.AtTextElem{Text: "hi", AtUserList: []string{cmsgPeer}}
			return m.AtTextElem
		}),
		"location": set(constant.Location, func(m *sdk_struct.MsgStruct) any {
			m.LocationElem = &sdk_struct.LocationElem{Description: "d", Longitude: 1.5}
			return m.LocationElem
		}),
		"custom": set(constant.Custom, func(m *sdk_struct.MsgStruct) any {
			m.CustomElem = &sdk_struct.CustomElem{Data: "d"}
			return m.CustomElem
		}),
		"merger": set(constant.Merger, func(m *sdk_struct.MsgStruct) any {
			m.MergeElem = &sdk_struct.MergeElem{Title: "t", MultiMessage: []*sdk_struct.MsgStruct{quoted}}
			return m.MergeElem
		}),
		"quote": set(constant.Quote, func(m *sdk_struct.MsgStruct) any {
			m.QuoteElem = &sdk_struct.QuoteElem{Text: "t", QuoteMessage: quoted}
			return m.QuoteElem
		}),
		"card": set(constant.Card, func(m *sdk_struct.MsgStruct) any {
			m.CardElem = &sdk_struct.CardElem{UserID: "u"}
			return m.CardElem
		}),
		"face": set(constant.Face, func(m *sdk_struct.MsgStruct) any {
			m.FaceElem = &sdk_struct.FaceElem{Index: 1}
			return m.FaceElem
		}),
		"advanced text": set(constant.AdvancedText, func(m *sdk_struct.MsgStruct) any {
			m.AdvancedTextElem = &sdk_struct.AdvancedTextElem{Text: "t"}
			return m.AdvancedTextElem
		}),
	}
}

func cmsgMediaTypes() map[string]func(*sdk_struct.MsgStruct) any {
	return map[string]func(*sdk_struct.MsgStruct) any{
		"picture": func(m *sdk_struct.MsgStruct) any {
			m.ContentType, m.TextElem = constant.Picture, nil
			m.PictureElem = &sdk_struct.PictureElem{SourcePicture: &sdk_struct.PictureBaseInfo{Url: "http://p"}}
			return m.PictureElem
		},
		"sound": func(m *sdk_struct.MsgStruct) any {
			m.ContentType, m.TextElem = constant.Sound, nil
			m.SoundElem = &sdk_struct.SoundElem{SourceURL: "http://s"}
			return m.SoundElem
		},
		"video": func(m *sdk_struct.MsgStruct) any {
			m.ContentType, m.TextElem = constant.Video, nil
			m.VideoElem = &sdk_struct.VideoElem{VideoURL: "http://v"}
			return m.VideoElem
		},
		"file": func(m *sdk_struct.MsgStruct) any {
			m.ContentType, m.TextElem = constant.File, nil
			m.FileElem = &sdk_struct.FileElem{SourceURL: "http://f"}
			return m.FileElem
		},
	}
}

func TestSendMessage_EveryTypeIsDeliveredAndStored(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	quoted := &sdk_struct.MsgStruct{ClientMsgID: "q1", ContentType: constant.Text, TextElem: &sdk_struct.TextElem{Content: "old"}}
	for sender, send := range e.senders() {
		for name, fill := range cmsgAllTypes(quoted) {
			t.Run(sender+"/"+name, func(t *testing.T) {
				m := e.text("hi")
				elem := fill(m)
				id := m.ClientMsgID
				before := len(e.ws.sent(t))
				_, err := send(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
				e.must(err)
				e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)

				sent := e.ws.sent(t)
				if len(sent) != before+1 {
					t.Fatalf("%d frames were sent, want 1", len(sent)-before)
				}
				got := sent[before]
				want := utils.StructToJsonString(elem)
				cmsgEq(t, "content", string(got.Content), want)
				cmsgEq(t, "sendID", got.SendID, cmsgSelf)
				cmsgEq(t, "recvID", got.RecvID, cmsgPeer)
				cmsgEq(t, "sessionType", got.SessionType, int32(constant.SingleChatType))
				cmsgEq(t, "sendTime", got.SendTime, int64(0))
				cmsgEq(t, "platform", got.SenderPlatformID, cmsgPlatform)
				row := e.message(cmsgSingle, id)
				cmsgEq(t, "stored content", row.Content, want)
				cmsgEq(t, "stored status", row.Status, int32(constant.MsgStatusSendSuccess))
				cmsgEq(t, "stored time", row.SendTime, cmsgServerTime)
				cmsgEq(t, "stored server ID", row.ServerMsgID, "srv-"+id)
				cmsgEq(t, "sending rows", e.sendingRows(), 0)
			})
		}
	}
}

func TestSendMessage_MediaWithKnownURLIsNotUploaded(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	for sender, send := range e.senders() {
		for name, fill := range cmsgMediaTypes() {
			t.Run(sender+"/"+name, func(t *testing.T) {
				m := e.text("")
				want := utils.StructToJsonString(fill(m))
				// A forwarded message is already marked as sent, the other sender never uploads.
				if sender == "send" {
					m.Status = constant.MsgStatusSendSuccess
				}
				id := m.ClientMsgID
				_, err := send(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
				e.must(err)
				e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
				sent := e.ws.sent(t)
				cmsgEq(t, "content", string(sent[len(sent)-1].Content), want)
				cmsgEq(t, "uploads", len(e.api.bodies("/object/initiate_multipart_upload")), 0)
			})
		}
	}
}

func TestSendMessage_GroupKinds(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		groupType int32
		session   int32
		convID    string
	}{
		{"working group", constant.WorkingGroup, constant.ReadGroupChatType, cmsgGroup},
		{"super group", constant.SuperGroup, constant.ReadGroupChatType, cmsgGroup},
		{"normal group", constant.NormalGroup, constant.WriteGroupChatType, "g_g1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t).connect().acceptSends()
			e.seedGroup(tt.groupType, &model_struct.LocalGroupMember{UserID: cmsgSelf, Nickname: "SelfInGroup"}, &model_struct.LocalGroupMember{UserID: cmsgPeer})
			m := e.text("hi")
			id := m.ClientMsgID
			_, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, "", cmsgGroupID, nil, false)
			e.must(err)
			e.settle(tt.convID, id, constant.MsgStatusSendSuccess)
			got := e.ws.sent(t)[0]
			cmsgEq(t, "sessionType", got.SessionType, tt.session)
			cmsgEq(t, "groupID", got.GroupID, cmsgGroupID)
			cmsgEq(t, "nickname", got.SenderNickname, "SelfInGroup")
			cmsgEq(t, "member count", cmsgDecode[sdk_struct.AttachedInfoElem](t, got.AttachedInfo).GroupHasReadInfo.GroupMemberCount, int32(2))
			lc := e.conv(tt.convID)
			if lc.GroupID != cmsgGroupID || lc.ShowName != "Group" || lc.FaceURL != "group.png" || lc.ConversationType != tt.session {
				t.Errorf("conversation = %+v", lc)
			}
			cmsgEq(t, "stored group", e.message(tt.convID, id).RecvID, cmsgGroupID)
		})
	}
}

func TestSendMessage_GroupNicknameFallsBack(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		members []*model_struct.LocalGroupMember
		joined  bool
		want    string
	}{
		"own nickname is empty":           {[]*model_struct.LocalGroupMember{{UserID: cmsgSelf}}, true, "Self"},
		"group is not in the joined list": {nil, false, "Self"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t).connect().acceptSends()
			if tt.joined {
				e.seedGroup(constant.WorkingGroup, tt.members...)
			} else {
				e.must(e.db.InsertGroup(e.ctx, &model_struct.LocalGroup{GroupID: cmsgGroupID, GroupType: constant.WorkingGroup}))
			}
			_, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), e.text("x"), "", cmsgGroupID, nil, true)
			e.must(err)
			cmsgEq(t, "nickname", e.ws.sent(t)[0].SenderNickname, tt.want)
		})
	}
}

func TestSendMessage_NewConversationShowsPeer(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		friend *model_struct.LocalFriend
		name   string
		face   string
	}{
		"stranger":           {nil, "Peer", "peer.png"},
		"friend":             {&model_struct.LocalFriend{Nickname: "Friend", FaceURL: "f.png"}, "Friend", "f.png"},
		"friend with remark": {&model_struct.LocalFriend{Nickname: "Friend", Remark: "Bob", FaceURL: "f.png"}, "Bob", "f.png"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t).connect().acceptSends()
			if tt.friend != nil {
				tt.friend.OwnerUserID, tt.friend.FriendUserID = cmsgSelf, cmsgPeer
				e.must(e.db.InsertFriend(e.ctx, tt.friend))
			}
			m := e.text("x")
			id := m.ClientMsgID
			_, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			e.must(err)
			e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
			lc := e.conv(cmsgSingle)
			if lc.ShowName != tt.name || lc.FaceURL != tt.face || lc.UserID != cmsgPeer || lc.UnreadCount != 0 {
				t.Errorf("conversation = %+v", lc)
			}
			cmsgEq(t, "new conversation events", len(e.rec.of("NewConversation")), 1)
			if len(e.rec.of("ConversationChanged")) == 0 {
				t.Error("no change event for the delivered message")
			}
		})
	}
}

func TestSendMessage_OptionsAndPushInfo(t *testing.T) {
	t.Parallel()
	offline := []string{constant.IsHistory, constant.IsPersistent, constant.IsSenderSync, constant.IsConversationUpdate,
		constant.IsSenderConversationUpdate, constant.IsUnreadCount, constant.IsOfflinePush}
	e := newCmsgEnv(t).connect().acceptSends()
	e.seedConv(cmsgSingle, func(lc *model_struct.LocalConversation) { lc.IsPrivateChat, lc.BurnDuration = true, 77 })
	for sender, send := range e.senders() {
		t.Run(sender+"/online only", func(t *testing.T) {
			m := e.text("x")
			id := m.ClientMsgID
			got, err := send(e.sendCtx(cmsgNewCallback()), m, cmsgOther, "", nil, true)
			e.must(err)
			cmsgEq(t, "result", got.Status, int32(constant.MsgStatusSendSuccess))
			sent := e.ws.sent(t)
			options := sent[len(sent)-1].Options
			for _, o := range offline {
				if v, ok := options[o]; !ok || v {
					t.Errorf("option %s = %v, %v, want false", o, v, ok)
				}
			}
			e.pump()
			if _, err := e.db.GetMessage(e.ctx, "si_u_other_u_self", id); err == nil {
				t.Error("an online only message was stored")
			}
			cmsgEq(t, "conversation created", e.hasConv("si_u_other_u_self"), false)
			cmsgEq(t, "sending rows", e.sendingRows(), 0)
		})
		t.Run(sender+"/private chat", func(t *testing.T) {
			m := e.text("x")
			id := m.ClientMsgID
			push := &sdkws.OfflinePushInfo{Title: "t", Desc: "d"}
			_, err := send(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", push, false)
			e.must(err)
			e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
			sent := e.ws.sent(t)
			got := sent[len(sent)-1]
			if v, ok := got.Options[constant.IsNotPrivate]; !ok || v {
				t.Error("the private option was not set")
			}
			cmsgEq(t, "options", len(got.Options), 1)
			attached := cmsgDecode[sdk_struct.AttachedInfoElem](t, got.AttachedInfo)
			if !attached.IsPrivateChat || attached.BurnDuration != 77 {
				t.Errorf("attached info = %+v", attached)
			}
			cmsgEq(t, "push title", got.OfflinePushInfo.Title, "t")
		})
	}
	t.Run("mentions", func(t *testing.T) {
		m, err := e.c.CreateTextAtMessage(e.ctx, "x", []string{"a", "b"}, nil, nil)
		e.must(err)
		_, err = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, true)
		e.must(err)
		sent := e.ws.sent(t)
		cmsgEq(t, "mentioned", strings.Join(sent[len(sent)-1].AtUserIDList, ","), "a,b")
	})
}

func TestSendMessage_RejectedBeforeSending(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	e.seedMsgs(cmsgSingle, cmsgLog(cmsgSingle, cmsgSelf, 1))
	noCallback := e.ctx
	for sender, send := range e.senders() {
		for _, tt := range []struct {
			name      string
			ctx       context.Context
			id        string
			recv, grp string
			code      int
		}{
			{"no receiver", nil, "", "", "", sdkerrs.ArgsError},
			{"unknown group", nil, "", "", "ghost", sdkerrs.GroupIDNotFoundError},
			{"no callback in context", noCallback, "", cmsgPeer, "", sdkerrs.SdkInternalError},
			{"already sent", nil, "m1", cmsgPeer, "", sdkerrs.MsgRepeatError},
		} {
			t.Run(sender+"/"+tt.name, func(t *testing.T) {
				m := e.text("x")
				if tt.id != "" {
					m.ClientMsgID = tt.id
				}
				ctx := tt.ctx
				if ctx == nil {
					ctx = e.sendCtx(cmsgNewCallback())
				}
				_, err := send(ctx, m, tt.recv, tt.grp, nil, false)
				cmsgEq(t, "code", cmsgErrCode(err), tt.code)
			})
		}
	}
	e.pump()
	cmsgEq(t, "frames", len(e.ws.sent(t)), 0)
	cmsgEq(t, "sending rows", e.sendingRows(), 0)
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 1)
	cmsgEq(t, "events", len(e.rec.names()), 0)
}

func TestSendMessage_ServerErrorMarksFailedAndCanBeResent(t *testing.T) {
	t.Parallel()
	for _, sender := range []string{"send", "send without upload"} {
		t.Run(sender, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t).connect()
			e.ws.fail(constant.SendMsg, 1301, "blocked by peer")
			m := e.text("x")
			id, created := m.ClientMsgID, m.CreateTime
			_, err := e.senders()[sender](e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			cmsgEq(t, "code", cmsgErrCode(err), 1301)
			e.settle(cmsgSingle, id, constant.MsgStatusSendFailed)
			row := e.message(cmsgSingle, id)
			cmsgEq(t, "status", row.Status, int32(constant.MsgStatusSendFailed))
			cmsgEq(t, "time", row.SendTime, created)
			cmsgEq(t, "sending rows", e.sendingRows(), 0)

			e.acceptSends()
			_, err = e.senders()[sender](e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			e.must(err)
			e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
			cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 1)
			cmsgEq(t, "status after resend", e.message(cmsgSingle, id).Status, int32(constant.MsgStatusSendSuccess))
			cmsgEq(t, "sending rows after resend", e.sendingRows(), 0)

			_, err = e.senders()[sender](e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			cmsgEq(t, "third send", cmsgErrCode(err), sdkerrs.MsgRepeatError)
			cmsgEq(t, "frames", len(e.ws.sent(t)), 2)
		})
	}
}

func TestSendMessage_CancelledContextIsAnError(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(e.sendCtx(cmsgNewCallback()))
	e.ws.on(constant.SendMsg, func([]byte) (proto.Message, error) {
		cancel()
		<-release
		return &msg.SendMsgResp{}, nil
	})
	m := e.text("x")
	_, err := e.c.sendMessage(ctx, m, cmsgPeer, "", nil, true)
	cmsgEq(t, "code", cmsgErrCode(err), sdkerrs.CtxDeadlineExceededError)
	close(release)
	// The late answer must not disturb the next message.
	e.acceptSends()
	next, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), e.text("y"), cmsgPeer, "", nil, true)
	e.must(err)
	cmsgEq(t, "next message", next.ServerMsgID, "srv-"+next.ClientMsgID)
}

func TestSendMessage_TimeoutAfterDeliveryIsSuccess(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	// The push with the message arrives, only the answer to the request is lost.
	e.ws.on(constant.SendMsg, func(data []byte) (proto.Message, error) {
		var m sdkws.MsgData
		_ = proto.Unmarshal(data, &m)
		if err := e.db.UpdateMessage(e.ctx, cmsgSingle, &model_struct.LocalChatLog{ClientMsgID: m.ClientMsgID, Seq: 5,
			ServerMsgID: "srv", SendTime: cmsgServerTime, Status: constant.MsgStatusSendSuccess}); err != nil {
			return nil, err
		}
		return nil, errs.NewCodeError(sdkerrs.NetworkTimeoutError, "timeout")
	})
	m := e.text("x")
	id := m.ClientMsgID
	_, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
	e.must(err)
	e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
	latest := e.latest(cmsgSingle)
	cmsgEq(t, "server ID", latest.ServerMsgID, "srv")
	cmsgEq(t, "time", latest.SendTime, cmsgServerTime)
	cmsgEq(t, "sending rows", e.sendingRows(), 0)
}

func TestSendMessage_OnlineOnlyTimeoutIsAnError(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.ws.fail(constant.SendMsg, sdkerrs.NetworkTimeoutError, "timeout")
	_, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), e.text("x"), cmsgPeer, "", nil, true)
	cmsgEq(t, "code", cmsgErrCode(err), sdkerrs.NetworkTimeoutError)
}

// KNOWN ISSUE, current behavior. A send that timed out must be reported through OnError. The message
// is stored as failed, but the shadowed error is nil, so the caller gets OnSuccess.
func TestKnownIssue_TimeoutIsReportedAsSuccess(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.ws.fail(constant.SendMsg, sdkerrs.NetworkTimeoutError, "timeout")
	m := e.text("x")
	id := m.ClientMsgID
	cb := cmsgNewCallback()
	_, err := e.c.SendMessage(e.sendCtx(cb), m, cmsgPeer, "", nil, false)
	e.must(err)
	cb.wait(t)
	cmsgEq(t, "stored status", e.message(cmsgSingle, id).Status, int32(constant.MsgStatusSendFailed))
	cmsgEq(t, "OnSuccess calls", len(cb.success), 1)
	cmsgEq(t, "OnError calls", len(cb.errCodes), 0)
}

// KNOWN ISSUE, current behavior. A forwarded message that times out must end as failed. It is stored
// with the "sent" status before the request, so the timeout check takes it as delivered and the
// message stays "sent" although the server never accepted it.
func TestKnownIssue_ForwardedMessageTimeoutLooksDelivered(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.ws.fail(constant.SendMsg, sdkerrs.NetworkTimeoutError, "timeout")
	m, err := e.c.CreateForwardMessage(e.ctx, &sdk_struct.MsgStruct{Status: constant.MsgStatusSendSuccess, ContentType: constant.Text,
		TextElem: &sdk_struct.TextElem{Content: "x"}})
	e.must(err)
	id := m.ClientMsgID
	_, err = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
	e.must(err)
	e.pumpUntil("the message to settle", func() bool { return e.sendingRows() == 0 })
	row := e.message(cmsgSingle, id)
	cmsgEq(t, "status", row.Status, int32(constant.MsgStatusSendSuccess))
	cmsgEq(t, "server ID", row.ServerMsgID, "")
}

// KNOWN ISSUE, current behavior. An unsupported content type should be refused before anything is
// stored, or marked as failed. The row stays in the sending state and a retry is a "repeated message".
func TestKnownIssue_UnsupportedTypeStaysSending(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	for sender, send := range e.senders() {
		t.Run(sender, func(t *testing.T) {
			m := e.text("x")
			m.ContentType, m.TextElem, m.MarkdownTextElem = constant.MarkdownText, nil, &sdk_struct.MarkdownTextElem{Content: "# x"}
			before := e.sendingRows()
			_, err := send(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			cmsgEq(t, "code", cmsgErrCode(err), sdkerrs.MsgContentTypeNotSupportError)
			cmsgEq(t, "status", e.message(cmsgSingle, m.ClientMsgID).Status, int32(constant.MsgStatusSending))
			cmsgEq(t, "new sending rows", e.sendingRows()-before, 1)
			_, err = send(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			cmsgEq(t, "retry", cmsgErrCode(err), sdkerrs.MsgRepeatError)
		})
	}
	cmsgEq(t, "frames", len(e.ws.sent(t)), 0)
}

// KNOWN ISSUE, current behavior. An online only media message is not stored, so there is nothing to
// update. The inverted condition updates it anyway, which fails and the message is never sent.
func TestKnownIssue_OnlineOnlyMediaWithoutUploadIsNotSent(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	for name, fill := range cmsgMediaTypes() {
		t.Run(name, func(t *testing.T) {
			m := e.text("")
			fill(m)
			if _, err := e.c.sendMessageNotOss(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, true); err == nil {
				t.Error("the message was sent, the issue looks fixed")
			}
		})
	}
	cmsgEq(t, "frames", len(e.ws.sent(t)), 0)
}

// KNOWN ISSUE, current behavior. When the own member row is missing the message should be sent with
// the user nickname. The empty member list is indexed instead and the send goroutine panics, which
// ends the process because the send workers do not recover.
func TestKnownIssue_MissingOwnMemberRowPanicsOnSend(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	e.seedGroup(constant.WorkingGroup, &model_struct.LocalGroupMember{UserID: cmsgPeer})
	cmsgWantPanic(t, func() {
		_, _ = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), e.text("x"), "", cmsgGroupID, nil, true)
	})
}

func TestSendMessage_QuoteCarriesTheSeqOfTheQuotedMessage(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	e.seedMsgs(cmsgSingle, cmsgLog(cmsgSingle, cmsgPeer, 7))
	for id, seq := range map[string]int64{"m7": 7, "not stored": 0} {
		m, err := e.c.CreateQuoteMessage(e.ctx, "re", &sdk_struct.MsgStruct{ClientMsgID: id, ContentType: constant.Text})
		e.must(err)
		_, err = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, true)
		e.must(err)
		sent := e.ws.sent(t)
		cmsgEq(t, "seq of "+id, cmsgDecode[sdk_struct.QuoteElem](t, string(sent[len(sent)-1].Content)).QuoteMessage.Seq, seq)
	}
}

func TestSendMessage_ServerModifiedContentIsStored(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.ws.on(constant.SendMsg, func(data []byte) (proto.Message, error) {
		m := &sdkws.MsgData{}
		_ = proto.Unmarshal(data, m)
		m.Content, m.ServerMsgID, m.SendTime = []byte(`{"content":"***"}`), "srv", cmsgServerTime
		return &msg.SendMsgResp{ServerMsgID: "srv", ClientMsgID: m.ClientMsgID, SendTime: cmsgServerTime, Modify: m}, nil
	})
	m := e.text("bad word")
	id := m.ClientMsgID
	_, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
	e.must(err)
	e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
	cmsgEq(t, "returned text", m.TextElem.Content, "***")
	cmsgEq(t, "stored content", e.message(cmsgSingle, id).Content, `{"content":"***"}`)
	cmsgEq(t, "preview", e.latest(cmsgSingle).TextElem.Content, "***")
}

// fakeUpload answers the object storage API. With parts, the client also uploads the bytes.
func (e *cmsgEnv) fakeUpload(parts bool) *cmsgUploads {
	u := &cmsgUploads{}
	put := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		u.mu.Lock()
		u.bytes = append(u.bytes, string(b))
		u.mu.Unlock()
	}))
	e.t.(*testing.T).Cleanup(put.Close)
	e.api.on("/object/part_limit", func([]byte) (any, error) {
		return &third.PartLimitResp{MinPartSize: 5 << 20, MaxPartSize: 100 << 20, MaxNumSize: 1000}, nil
	})
	e.api.on("/object/initiate_multipart_upload", func(body []byte) (any, error) {
		var req third.InitiateMultipartUploadReq
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		u.mu.Lock()
		u.reqs = append(u.reqs, &req)
		u.mu.Unlock()
		if !parts {
			return &third.InitiateMultipartUploadResp{Url: "http://cdn/" + req.Cause + "?a=1"}, nil
		}
		return &third.InitiateMultipartUploadResp{Upload: &third.UploadInfo{UploadID: "up1", PartSize: req.PartSize,
			Sign: &third.AuthSignParts{Parts: []*third.SignPart{{PartNumber: 1, Url: put.URL}}}}}, nil
	})
	e.api.on("/object/complete_multipart_upload", func([]byte) (any, error) {
		return &third.CompleteMultipartUploadResp{Url: "http://cdn/done"}, nil
	})
	return u
}

type cmsgUploads struct {
	mu    sync.Mutex
	reqs  []*third.InitiateMultipartUploadReq
	bytes []string
}

func (u *cmsgUploads) names() string {
	var out []string
	for _, r := range u.reqs {
		out = append(out, r.Name)
	}
	return strings.Join(out, ",")
}

func TestSendMessage_MediaIsUploadedFirst(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	img, snd, vid, doc := cmsgPNG(t, src, "a.png", 7, 5), cmsgFile(t, src, "a.mp3", "sound"), cmsgFile(t, src, "a.mp4", "video!"), cmsgFile(t, src, "a.txt", "doc")
	tests := []struct {
		name   string
		create func(e *cmsgEnv) (*sdk_struct.MsgStruct, error)
		cause  string
		check  func(t *testing.T, m *sdk_struct.MsgStruct)
	}{
		{"picture", func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessageFromFullPath(e.ctx, img) }, "msg-picture",
			func(t *testing.T, m *sdk_struct.MsgStruct) {
				cmsgEq(t, "source", m.PictureElem.SourcePicture.Url, "http://cdn/msg-picture?a=1")
				cmsgEq(t, "big", m.PictureElem.BigPicture.Url, "http://cdn/msg-picture?a=1")
				cmsgEq(t, "snapshot", m.PictureElem.SnapshotPicture.Url, "http://cdn/msg-picture?a=1&height=640&type=image&width=640")
			}},
		{"sound", func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateSoundMessageFromFullPath(e.ctx, snd, 1)
		}, "msg-voice",
			func(t *testing.T, m *sdk_struct.MsgStruct) {
				cmsgEq(t, "source", m.SoundElem.SourceURL, "http://cdn/msg-voice?a=1")
			}},
		{"video", func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageFromFullPath(e.ctx, vid, "video/mp4", 1, img)
		}, "msg-video", func(t *testing.T, m *sdk_struct.MsgStruct) {
			cmsgEq(t, "video", m.VideoElem.VideoURL, "http://cdn/msg-video?a=1")
			cmsgEq(t, "snapshot", m.VideoElem.SnapshotURL, "http://cdn/msg-video-snapshot?a=1")
		}},
		{"file", func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateFileMessageFromFullPath(e.ctx, doc, "r.txt")
		}, "msg-file",
			func(t *testing.T, m *sdk_struct.MsgStruct) {
				cmsgEq(t, "source", m.FileElem.SourceURL, "http://cdn/msg-file?a=1")
			}},
	}
	for _, tt := range tests {
		for _, onlyCopy := range []bool{false, true} {
			name := tt.name + "/original file"
			if onlyCopy {
				name = tt.name + "/temporary copy"
			}
			t.Run(name, func(t *testing.T) {
				e := newCmsgEnv(t).connect().acceptSends()
				uploads := e.fakeUpload(false)
				m, err := tt.create(e)
				e.must(err)
				if onlyCopy {
					// The original is gone, the copy in the data directory is used instead.
					p := cmsgPathOf(m)
					moved := *p + ".gone"
					e.must(os.Rename(utils.FileTmpPath(*p, e.dir), utils.FileTmpPath(moved, e.dir)))
					*p = moved
				}
				id := m.ClientMsgID
				cb := cmsgNewCallback()
				_, err = e.c.sendMessage(e.sendCtx(cb), m, cmsgPeer, "", nil, false)
				e.must(err)
				e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
				tt.check(t, m)
				var found bool
				for _, r := range uploads.reqs {
					found = found || r.Cause == tt.cause && strings.HasPrefix(r.Name, cmsgSelf+"/msg_") && strings.Contains(r.Name, id)
				}
				if !found {
					t.Errorf("no upload for %s, names %s", tt.cause, uploads.names())
				}
				cb.mu.Lock()
				if len(cb.progress) == 0 || cb.progress[len(cb.progress)-1] != 100 {
					t.Errorf("progress = %v", cb.progress)
				}
				cb.mu.Unlock()
				if !strings.Contains(string(e.ws.sent(t)[0].Content), "http://cdn/") {
					t.Error("the sent content has no URL")
				}
				if !strings.Contains(e.message(cmsgSingle, id).Content, "http://cdn/") {
					t.Error("the stored content has no URL")
				}
				if utils.FileExist(utils.FileTmpPath(*cmsgPathOf(m), e.dir)) {
					t.Error("the temporary copy was not removed")
				}
				if !utils.FileExist(img) || !utils.FileExist(doc) {
					t.Fatal("the original file was removed")
				}
			})
		}
	}
}

func cmsgPathOf(m *sdk_struct.MsgStruct) *string {
	switch m.ContentType {
	case constant.Picture:
		return &m.PictureElem.SourcePath
	case constant.Sound:
		return &m.SoundElem.SoundPath
	case constant.Video:
		return &m.VideoElem.VideoPath
	}
	return &m.FileElem.FilePath
}

func TestSendMessage_FileNameOfTheUpload(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	uploads := e.fakeUpload(false)
	path := cmsgFile(t, t.TempDir(), "disk.txt", "doc")
	for name, want := range map[string]string{"": "disk.txt", "report.pdf": "report.pdf", "../../etc/x.txt": "x.txt"} {
		m, err := e.c.CreateFileMessageFromFullPath(e.ctx, path, name)
		e.must(err)
		_, err = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, true)
		e.must(err)
		cmsgEq(t, "object of "+name, uploads.reqs[len(uploads.reqs)-1].Name, cmsgSelf+"/msg_file_"+m.ClientMsgID+"/"+want)
	}
}

func TestSendMessage_UploadInParts(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	uploads := e.fakeUpload(true)
	m, err := e.c.CreateFileMessageFromFullPath(e.ctx, cmsgFile(t, t.TempDir(), "a.txt", "doc"), "a.txt")
	e.must(err)
	id := m.ClientMsgID
	cb := cmsgNewCallback()
	_, err = e.c.sendMessage(e.sendCtx(cb), m, cmsgPeer, "", nil, false)
	e.must(err)
	e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
	cmsgEq(t, "bytes", strings.Join(uploads.bytes, "|"), "doc")
	cmsgEq(t, "URL", m.FileElem.SourceURL, "http://cdn/done")
	if m.AttachedInfoElem.Progress != nil {
		t.Error("the progress was not cleared")
	}
	if strings.Contains(e.message(cmsgSingle, id).AttachedInfo, "uploadProgress") {
		t.Error("the stored progress was not cleared")
	}
	cmsgEq(t, "last progress", cb.progress[len(cb.progress)-1], 100)
}

func TestSendMessage_UploadFailureMarksFailedAndSendsNothing(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	img, doc := cmsgPNG(t, src, "a.png", 1, 1), cmsgFile(t, src, "a.txt", "doc")
	for name, create := range map[string]func(e *cmsgEnv) (*sdk_struct.MsgStruct, error){
		"picture": func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessageFromFullPath(e.ctx, img) },
		"sound": func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateSoundMessageFromFullPath(e.ctx, doc, 1)
		},
		"video": func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageFromFullPath(e.ctx, doc, "", 1, img)
		},
		"file": func(e *cmsgEnv) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateFileMessageFromFullPath(e.ctx, doc, "")
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t).connect().acceptSends()
			e.fakeUpload(false)
			e.api.fail("/object/initiate_multipart_upload", 1004, "no space")
			m, err := create(e)
			e.must(err)
			id := m.ClientMsgID
			_, err = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			cmsgEq(t, "code", cmsgErrCode(err), 1004)
			e.settle(cmsgSingle, id, constant.MsgStatusSendFailed)
			cmsgEq(t, "status", e.message(cmsgSingle, id).Status, int32(constant.MsgStatusSendFailed))
			cmsgEq(t, "sending rows", e.sendingRows(), 0)
			cmsgEq(t, "frames", len(e.ws.sent(t)), 0)

			// The temporary copy survives, so the message can be sent again.
			e.fakeUpload(false)
			_, err = e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false)
			e.must(err)
			e.settle(cmsgSingle, id, constant.MsgStatusSendSuccess)
		})
	}
}

func TestSendMessage_MissingSnapshotDoesNotStopTheVideo(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	e.fakeUpload(false)
	m := e.text("")
	m.ContentType, m.TextElem = constant.Video, nil
	m.VideoElem = &sdk_struct.VideoElem{VideoPath: cmsgFile(t, t.TempDir(), "a.mp4", "v")}
	got, err := e.c.sendMessage(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, true)
	e.must(err)
	cmsgEq(t, "video", got.VideoElem.VideoURL, "http://cdn/msg-video?a=1")
	cmsgEq(t, "snapshot", got.VideoElem.SnapshotURL, "")
}

func TestSendQueue_KeepsOrderAndReportsResults(t *testing.T) {
	t.Parallel()
	for name, sender := range map[string]func(e *cmsgEnv) cmsgSendFunc{
		"send":                func(e *cmsgEnv) cmsgSendFunc { return e.c.SendMessage },
		"send without upload": func(e *cmsgEnv) cmsgSendFunc { return e.c.SendMessageNotOss },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newCmsgEnv(t).connect().acceptSends()
			var want []string
			var callbacks []*cmsgSendCallback
			for i := 0; i < 60; i++ {
				m, cb := e.text("x"), cmsgNewCallback()
				want, callbacks = append(want, m.ClientMsgID), append(callbacks, cb)
				// Interleave receivers, the order holds for all of them.
				got, err := sender(e)(e.sendCtx(cb), m, []string{cmsgPeer, cmsgOther}[i%2], "", nil, true)
				if got != nil || err != nil {
					t.Fatalf("submit returned %v, %v", got, err)
				}
			}
			for i, cb := range callbacks {
				cb.wait(t)
				if len(cb.success) != 1 || len(cb.errCodes) != 0 {
					t.Fatalf("callback %d: success %v, errors %v", i, cb.success, cb.errCodes)
				}
				cmsgEq(t, "result", cmsgDecode[sdk_struct.MsgStruct](t, cb.success[0]).ServerMsgID, "srv-"+want[i])
			}
			var got []string
			for _, m := range e.ws.sent(t) {
				got = append(got, m.ClientMsgID)
			}
			cmsgEq(t, "order", strings.Join(got, ","), strings.Join(want, ","))
		})
	}
}

func TestSendQueue_ErrorCallback(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect()
	e.ws.fail(constant.SendMsg, 1301, "blocked by peer")
	cb := cmsgNewCallback()
	_, err := e.c.SendMessage(e.sendCtx(cb), e.text("x"), cmsgPeer, "", nil, false)
	e.must(err)
	cb.wait(t)
	if len(cb.success) != 0 || len(cb.errCodes) != 1 || cb.errCodes[0] != 1301 || cb.errMsgs[0] != "blocked by peer" {
		t.Errorf("success %v, codes %v, messages %v", cb.success, cb.errCodes, cb.errMsgs)
	}
}

// KNOWN ISSUE, current behavior. A message rejected locally must not delay the next one. It takes a
// number in the send order that never reaches the connection, so the next message waits for 3 seconds.
func TestKnownIssue_LocalRejectDelaysTheNextMessage(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t).connect().acceptSends()
	bad, good := cmsgNewCallback(), cmsgNewCallback()
	_, err := e.c.SendMessage(e.sendCtx(bad), e.text("no receiver"), "", "", nil, true)
	e.must(err)
	bad.wait(t)
	_, err = e.c.SendMessage(e.sendCtx(good), e.text("x"), cmsgPeer, "", nil, true)
	e.must(err)
	select {
	case <-e.ws.arrived:
		t.Error("the message was sent at once, the issue looks fixed")
	case <-time.After(150 * time.Millisecond):
	}
}

func TestSendQueue_FullQueueIsAnError(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	// A sender without workers, its queue never drains.
	e.c.senderOnce.Do(func() {
		e.c.sender = &messageSender{conversation: e.c, queue: make(chan *sendTask, 1), estimator: newThresholdEstimator()}
	})
	_, err := e.c.SendMessage(e.sendCtx(cmsgNewCallback()), e.text("x"), cmsgPeer, "", nil, false)
	e.must(err)
	var wg sync.WaitGroup
	for _, send := range []cmsgSendFunc{e.c.SendMessage, e.c.SendMessageNotOss} {
		wg.Add(1)
		m := e.text("x")
		go func() {
			defer wg.Done()
			if _, err := send(e.sendCtx(cmsgNewCallback()), m, cmsgPeer, "", nil, false); err == nil {
				t.Error("no error for a full queue")
			}
		}()
	}
	wg.Wait()
	cmsgEq(t, "rows", len(e.messages(cmsgSingle)), 0)
}

// Every message needs an answer, also the ones that still wait when the user logs out.
func TestSendQueue_LogoutAnswersTheWaitingMessages(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	started, gate := make(chan struct{}, 1000), make(chan struct{})
	var ran atomic.Int32
	task := func() *sendTask {
		return &sendTask{ctx: e.sendCtx(cmsgNewCallback()), msg: e.text("x"), exec: func(context.Context) (*sdk_struct.MsgStruct, error) {
			started <- struct{}{}
			<-gate
			ran.Add(1)
			return nil, errors.New("logged out")
		}}
	}
	sender := e.c.getSender()
	total := max(runtime.NumCPU(), 4) + 5 // more than there are workers
	for range total {
		e.must(sender.submit(task()))
	}
	<-started
	e.c.StopSending()
	e.c.StopSending() // a second logout
	close(gate)
	sender.wg.Wait()
	cmsgEq(t, "answered", int(ran.Load()), total)
	if err := sender.submit(task()); !sdkerrs.ErrLoginOut.Is(err) {
		t.Errorf("error after the logout = %v", err)
	}
	e = newCmsgEnv(t)
	e.c.StopSending() // nothing was sent in this session
	_, err := e.c.SendMessage(e.sendCtx(cmsgNewCallback()), e.text("x"), cmsgPeer, "", nil, false)
	cmsgEq(t, "first message after the logout", sdkerrs.ErrLoginOut.Is(err), true)
}

func TestSendQueue_LanesAndOrdering(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	s := &messageSender{conversation: e.c, estimator: newThresholdEstimator()}
	media := func(size int64) *sdk_struct.MsgStruct {
		return &sdk_struct.MsgStruct{ContentType: constant.File, FileElem: &sdk_struct.FileElem{FileSize: size}}
	}
	for _, tt := range []struct {
		name    string
		msg     *sdk_struct.MsgStruct
		lane    ccontext.SendOrderLane
		ordered bool
		seq     int64
	}{
		{"first text", &sdk_struct.MsgStruct{ContentType: constant.Text}, ccontext.SendOrderLaneText, true, 1},
		{"second text", &sdk_struct.MsgStruct{ContentType: constant.Quote}, ccontext.SendOrderLaneText, true, 2},
		{"media of unknown size", media(0), ccontext.SendOrderLaneMedia, true, 1},
		{"media at the threshold", media(defaultMediaOrderedBytes), ccontext.SendOrderLaneMedia, true, 2},
		{"media over the threshold", media(defaultMediaOrderedBytes + 1), ccontext.SendOrderLaneMedia, false, 0},
		{"third text", &sdk_struct.MsgStruct{ContentType: constant.Text}, ccontext.SendOrderLaneText, true, 3},
	} {
		task := &sendTask{ctx: context.Background(), msg: tt.msg, enqueueAt: time.Now()}
		s.decorate(task)
		info, ok := ccontext.GetSendOrderInfo(task.ctx)
		if task.lane != tt.lane || task.ordered != tt.ordered || task.seq != tt.seq || ok != tt.ordered {
			t.Errorf("%s: task %+v, order in context %v", tt.name, task, ok)
		}
		if ok && (info.Seq != tt.seq || info.Lane != tt.lane || !info.Deadline.Equal(task.enqueueAt.Add(sendChainMaxWait))) {
			t.Errorf("%s: order info %+v", tt.name, info)
		}
	}
}

func TestSendQueue_ThresholdEstimator(t *testing.T) {
	t.Parallel()
	est := newThresholdEstimator()
	cmsgEq(t, "start", est.Current(), float64(defaultMediaOrderedBytes))
	for _, bad := range []struct {
		size    int64
		elapsed time.Duration
	}{{0, time.Second}, {-1, time.Second}, {1, 0}, {1, -time.Second}} {
		est.Update(bad.size, bad.elapsed)
	}
	cmsgEq(t, "after ignored samples", est.Current(), float64(defaultMediaOrderedBytes))
	est.Update(100_000, time.Second) // 300000 bytes in three seconds
	cmsgEq(t, "after a sample", est.Current(), 0.6*300_000+0.4*defaultMediaOrderedBytes)
	for i := 0; i < 40; i++ {
		est.Update(1<<40, time.Millisecond)
	}
	if v := est.Current(); v > maxMediaOrderedBytes || v < maxMediaOrderedBytes-1 {
		t.Errorf("fast network: %v, want the maximum", v)
	}
	for i := 0; i < 40; i++ {
		est.Update(1, time.Hour)
	}
	if v := est.Current(); v < minMediaOrderedBytes || v > minMediaOrderedBytes+1 {
		t.Errorf("slow network: %v, want the minimum", v)
	}
	for value, want := range map[float64]float64{0: defaultMediaOrderedBytes, -1: defaultMediaOrderedBytes, 1: minMediaOrderedBytes, 1e12: maxMediaOrderedBytes} {
		cmsgEq(t, "clamped", (&thresholdEstimator{value: value}).Current(), want)
	}
	zero := &thresholdEstimator{}
	zero.Update(100_000, time.Second)
	cmsgEq(t, "first sample replaces zero", zero.Current(), float64(300_000))
}

func TestEstimateMediaSize(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		msg  *sdk_struct.MsgStruct
		want int64
	}{
		{"picture", &sdk_struct.MsgStruct{ContentType: constant.Picture, PictureElem: &sdk_struct.PictureElem{SourcePicture: &sdk_struct.PictureBaseInfo{Size: 3}}}, 3},
		{"picture without source", &sdk_struct.MsgStruct{ContentType: constant.Picture, PictureElem: &sdk_struct.PictureElem{}}, 0},
		{"sound", &sdk_struct.MsgStruct{ContentType: constant.Sound, SoundElem: &sdk_struct.SoundElem{DataSize: 4}}, 4},
		{"video", &sdk_struct.MsgStruct{ContentType: constant.Video, VideoElem: &sdk_struct.VideoElem{VideoSize: 5, SnapshotSize: 1}}, 5},
		{"video of unknown size", &sdk_struct.MsgStruct{ContentType: constant.Video, VideoElem: &sdk_struct.VideoElem{SnapshotSize: 1}}, 1},
		{"file", &sdk_struct.MsgStruct{ContentType: constant.File, FileElem: &sdk_struct.FileElem{FileSize: 6}}, 6},
		{"text", &sdk_struct.MsgStruct{ContentType: constant.Text}, 0},
		{"picture without element", &sdk_struct.MsgStruct{ContentType: constant.Picture}, 0},
		{"sound without element", &sdk_struct.MsgStruct{ContentType: constant.Sound}, 0},
		{"video without element", &sdk_struct.MsgStruct{ContentType: constant.Video}, 0},
		{"file without element", &sdk_struct.MsgStruct{ContentType: constant.File}, 0},
	} {
		cmsgEq(t, tt.name, estimateMediaSize(tt.msg), tt.want)
	}
}

func TestNotifySendResult(t *testing.T) {
	t.Parallel()
	// No callback in the context must not panic.
	notifySendError(context.Background(), errors.New("x"))
	notifySendSuccess(context.Background(), &sdk_struct.MsgStruct{})
	cb := cmsgNewCallback()
	ctx := ccontext.WithSendMessageCallback(context.Background(), cb)
	notifySendError(ctx, errors.New("plain"))
	notifySendError(ctx, errs.NewCodeError(1301, "blocked"))
	notifySendSuccess(ctx, &sdk_struct.MsgStruct{ClientMsgID: "a"})
	if cb.errCodes[0] != sdkerrs.UnknownCode || cb.errMsgs[0] != "plain" || cb.errCodes[1] != 1301 || cb.errMsgs[1] != "blocked" {
		t.Errorf("codes %v, messages %v", cb.errCodes, cb.errMsgs)
	}
	cmsgEq(t, "success", cmsgDecode[sdk_struct.MsgStruct](t, cb.success[0]).ClientMsgID, "a")
}

func TestUploadProgress(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	row := cmsgLog(cmsgSingle, cmsgSelf, 1)
	e.seedMsgs(cmsgSingle, row)
	var seen []int
	m := &sdk_struct.MsgStruct{ClientMsgID: "m1"}
	cb := NewUploadFileCallback(e.ctx, func(p int) { seen = append(seen, p) }, m, cmsgSingle, e.db)
	stored := func() *sdk_struct.UploadProgress {
		return cmsgDecode[sdk_struct.AttachedInfoElem](t, e.message(cmsgSingle, "m1").AttachedInfo).Progress
	}
	cb.Open(200)
	cb.PartSize(100, 2)
	cb.HashPartProgress(0, 1, "")
	cb.HashPartComplete("", "")
	cb.UploadPartComplete(0, 1, "")
	cb.UploadID("up")
	cmsgEq(t, "upload ID", stored().UploadID, "up")
	cb.UploadComplete(200, 100, 50)
	cb.UploadComplete(200, 100, 50) // the same value is not reported again
	cb.UploadComplete(200, 20, 50)  // and it never goes back
	if p := stored(); p.Total != 200 || p.Current != 20 || p.Save != 50 {
		t.Errorf("stored progress = %+v", p)
	}
	cb.Complete(200, "url", 1)
	if stored() != nil || m.AttachedInfoElem.Progress != nil {
		t.Error("the progress was not cleared")
	}
	cmsgEq(t, "reported", utils.StructToJsonString(seen), "[50,100]")

	seen = nil
	cb = NewUploadFileCallback(e.ctx, func(p int) { seen = append(seen, p) }, &sdk_struct.MsgStruct{ClientMsgID: "not stored"}, cmsgSingle, e.db)
	cb.UploadID("up")
	cb.UploadComplete(10, 10, 10)
	cb.Complete(10, "url", 1)
	cmsgEq(t, "reported once at the end", utils.StructToJsonString(seen), "[100]")
}
