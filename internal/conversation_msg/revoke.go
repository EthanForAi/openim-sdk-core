// Copyright © 2023 OpenIM SDK. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package conversation_msg

import (
	"context"
	"errors"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/common"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/utils/timeutil"

	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/tools/log"
)

func (c *Conversation) doRevokeMsg(ctx context.Context, msg *sdkws.MsgData) error {
	var tips sdkws.RevokeMsgTips
	if err := utils.UnmarshalNotificationElem(msg.Content, &tips); err != nil {
		log.ZWarn(ctx, "unmarshal failed", err, "msg", msg)
		return errs.Wrap(err)
	}
	log.ZDebug(ctx, "do revokeMessage", "tips", &tips)
	return c.revokeMessage(ctx, &tips)
}

func (c *Conversation) revokeMessage(ctx context.Context, tips *sdkws.RevokeMsgTips) error {
	revokedMsg, err := c.db.GetMessageBySeq(ctx, tips.ConversationID, tips.Seq)
	if err != nil {
		log.ZError(ctx, "GetMessageBySeq failed", err, "tips", &tips)
		return errs.Wrap(err)
	}

	var revokerRole int32
	var revokerNickname string
	if tips.IsAdminRevoke || tips.SesstionType == constant.SingleChatType {
		_, userName, err := c.getUserNameAndFaceURL(ctx, tips.RevokerUserID)
		if err != nil { // the message must be hidden even without the name
			log.ZWarn(ctx, "GetUserNameAndFaceURL failed", err, "tips", &tips)
		} else {
			log.ZDebug(ctx, "revoker user name", "userName", userName)
		}

		revokerNickname = userName
	} else if tips.SesstionType == constant.ReadGroupChatType {
		conversation, err := c.db.GetConversation(ctx, tips.ConversationID)
		if err != nil {
			log.ZError(ctx, "GetConversation failed", err, "conversationID", tips.ConversationID)
			return errs.Wrap(err)
		}

		groupMember, err := c.group.GetSpecifiedGroupMembersInfo(ctx, conversation.GroupID, []string{tips.RevokerUserID})
		if err != nil {
			log.ZError(ctx, "GetGroupMemberInfoByGroupIDUserID failed", err, "tips", &tips)
			return errs.Wrap(err)
		} else {
			log.ZDebug(ctx, "revoker member name", "groupMember", groupMember)
			if len(groupMember) == 0 {
				revokerNickname = "unknown"
			} else {
				revokerRole = groupMember[0].RoleLevel
				revokerNickname = groupMember[0].Nickname
			}
		}
	}
	m := sdk_struct.MessageRevoked{
		RevokerID:                   tips.RevokerUserID,
		RevokerRole:                 revokerRole,
		ClientMsgID:                 revokedMsg.ClientMsgID,
		RevokerNickname:             revokerNickname,
		RevokeTime:                  tips.RevokeTime,
		SourceMessageSendTime:       revokedMsg.SendTime,
		SourceMessageSendID:         revokedMsg.SendID,
		SourceMessageSenderNickname: revokedMsg.SenderNickname,
		SessionType:                 tips.SesstionType,
		Seq:                         tips.Seq,
		Ex:                          revokedMsg.Ex,
		IsAdminRevoke:               tips.IsAdminRevoke,
	}
	// log.ZDebug(ctx, "callback revokeMessage", "m", m)
	var n sdk_struct.NotificationElem
	n.Detail = utils.StructToJsonString(m)
	if err := c.db.UpdateMessageBySeq(ctx, tips.ConversationID, &model_struct.LocalChatLog{Seq: tips.Seq,
		Content: utils.StructToJsonString(n), ContentType: constant.RevokeNotification}); err != nil {
		log.ZError(ctx, "UpdateMessageBySeq failed", err, "tips", &tips)
		return errs.Wrap(err)
	}
	conversation, err := c.db.GetConversation(ctx, tips.ConversationID)
	if err != nil {
		log.ZError(ctx, "GetConversation failed", err, "tips", &tips)
		return errs.Wrap(err)
	}
	var latestMsg sdk_struct.MsgStruct
	utils.JsonStringToStruct(conversation.LatestMsg, &latestMsg)
	log.ZDebug(ctx, "latestMsg", "latestMsg", &latestMsg, "seq", tips.Seq)
	if latestMsg.Seq <= tips.Seq {
		var newLatestMsg sdk_struct.MsgStruct
		msgs, err := c.db.GetMessageList(ctx, tips.ConversationID, 1, 0, 0, "", false)
		if err != nil || len(msgs) == 0 {
			log.ZError(ctx, "GetMessageListNoTime failed", err, "tips", &tips)
			return errs.Wrap(err)
		}
		log.ZDebug(ctx, "latestMsg is revoked", "seq", tips.Seq, "msg", msgs[0])
		newLatestMsg = *LocalChatLogToMsgStruct(msgs[0])
		log.ZDebug(ctx, "revoke update conversatoin", "msg", utils.StructToJsonString(newLatestMsg))
		if err := c.db.UpdateColumnsConversation(ctx, tips.ConversationID, map[string]interface{}{"latest_msg": utils.StructToJsonString(newLatestMsg),
			"latest_msg_send_time": newLatestMsg.SendTime}); err != nil {
			log.ZError(ctx, "UpdateColumnsConversation failed", err, "newLatestMsg", newLatestMsg)
		} else {
			c.doUpdateConversation(common.Cmd2Value{Value: common.UpdateConNode{Action: constant.ConChange, Args: []string{tips.ConversationID}}})
		}

	}
	c.msgListener().OnNewRecvMessageRevoked(utils.StructToJsonString(m))
	var msgList []*model_struct.LocalChatLog
	for _, contentType := range []int{constant.Quote, constant.AtText} {
		msgs, err := c.db.SearchAllMessageByContentType(ctx, conversation.ConversationID, contentType)
		if err != nil {
			log.ZError(ctx, "SearchAllMessageByContentType failed", err, "tips", &tips)
			return errs.Wrap(err)
		}
		msgList = append(msgList, msgs...)
	}

	for _, v := range msgList {
		err = c.quoteMsgRevokeHandle(ctx, tips.ConversationID, v, m)
		if err != nil {
			log.ZError(ctx, "quote Msg Revoke Handle failed.", err, "chat Log content", v)
		}
	}
	return errs.Wrap(err)
}

func (c *Conversation) quoteMsgRevokeHandle(ctx context.Context, conversationID string, v *model_struct.LocalChatLog, revokedMsg sdk_struct.MessageRevoked) error {
	if v.Content == "" {
		return errs.New("Chat Log Content not found")
	}
	var quote sdk_struct.QuoteElem
	var mention sdk_struct.AtTextElem
	var elem any = &quote
	if v.ContentType == constant.AtText {
		elem = &mention
	}
	if err := utils.JsonStringToStruct(v.Content, elem); err != nil {
		return errs.New("ChatLog content transfer failed.")
	}
	quoted := quote.QuoteMessage
	if v.ContentType == constant.AtText {
		quoted = mention.QuoteMessage
	}
	if quoted == nil || quoted.ClientMsgID != revokedMsg.ClientMsgID {
		return nil
	}

	quoted.Content = utils.StructToJsonString(revokedMsg)
	quoted.ContentType = constant.RevokeNotification
	removeContentElems(quoted)
	v.Content = utils.StructToJsonString(elem)
	if err := c.db.UpdateMessageBySeq(ctx, conversationID, v); err != nil {
		log.ZError(ctx, "UpdateMessage failed", err, "v", v)
		return errs.Wrap(err)
	}
	if err := c.updateStreamConversationLatestMessage(ctx, conversationID, v); err != nil {
		log.ZWarn(ctx, "update of the latest message failed", err, "conversationID", conversationID)
	}
	return nil
}

// removeContentElems removes the parsed content of a message.
func removeContentElems(m *sdk_struct.MsgStruct) {
	m.TextElem, m.CardElem, m.PictureElem, m.SoundElem, m.VideoElem, m.FileElem = nil, nil, nil, nil, nil, nil
	m.MergeElem, m.AtTextElem, m.FaceElem, m.LocationElem, m.CustomElem, m.QuoteElem = nil, nil, nil, nil, nil, nil
	m.NotificationElem, m.AdvancedTextElem, m.TypingElem, m.MarkdownTextElem, m.StreamElem = nil, nil, nil, nil, nil
}

func (c *Conversation) waitForMessageSyncSeq(ctx context.Context, conversationID, clientMsgID string) (*model_struct.LocalChatLog, error) {
	maxRetries := 5
	for retries := 0; retries < maxRetries; retries++ {
		message, err := c.db.GetMessage(ctx, conversationID, clientMsgID)
		if err != nil {
			return nil, err
		}

		if message.Seq == 0 {

			log.ZInfo(ctx, "Message seq is 0, waiting for retry", "conversationID", conversationID, "clientMsgID", clientMsgID)
			_ = common.DispatchIMSync(ctx, []string{conversationID}, c.msgSyncerCh)
			time.Sleep(2 * time.Second)
			continue
		}

		return message, nil
	}

	return nil, errs.New("message.seq is still 0 after maximum retries").Wrap()
}

func (c *Conversation) revokeOneMessage(ctx context.Context, conversationID, clientMsgID string) error {
	conversation, err := c.db.GetConversation(ctx, conversationID)
	if err != nil {
		return err
	}
	message, err := c.waitForMessageSyncSeq(ctx, conversationID, clientMsgID)
	if err != nil {
		return err
	}
	if message.Status != constant.MsgStatusSendSuccess {
		return errors.New("only send success message can be revoked")
	}
	switch conversation.ConversationType {
	case constant.SingleChatType:
		if message.SendID != c.loginUserID {
			return errors.New("only send by yourself message can be revoked")
		}
	case constant.ReadGroupChatType:
		if message.SendID != c.loginUserID {
			groupAdmins, err := c.db.GetGroupMemberOwnerAndAdminDB(ctx, conversation.GroupID)
			if err != nil {
				return err
			}
			var isAdmin bool
			for _, member := range groupAdmins {
				if member.UserID == c.loginUserID {
					isAdmin = true
					break
				}
			}
			if !isAdmin {
				return errors.New("only group admin can revoke message")
			}
		}
	}

	err = c.revokeMessageFromServer(ctx, conversationID, message.Seq)
	if err != nil {
		return err
	}

	c.revokeMessage(ctx, &sdkws.RevokeMsgTips{
		ConversationID: conversationID,
		Seq:            message.Seq,
		RevokerUserID:  c.loginUserID,
		RevokeTime:     timeutil.GetCurrentTimestampBySecond(),
		SesstionType:   conversation.ConversationType,
		ClientMsgID:    clientMsgID,
	})
	return nil
}
