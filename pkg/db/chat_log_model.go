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

//go:build !js
// +build !js

package db

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"

	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/log"
)

// quoteIdentifier makes any string usable as the name of one table or index. Conversation IDs contain user and group
// IDs, which other people can choose.
func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// chatLogNames returns the names of the message table of a conversation and its indexes. SQLite ignores the case of
// names, so an ID that differs from an existing one only in case gets its own, encoded names.
func (d *DataBase) chatLogNames(conversationID string) (table, seqIndex, sendTimeIndex string) {
	table = utils.GetTableName(conversationID)
	if d.tableChecker.HasOtherCase(table) {
		id := hex.EncodeToString([]byte(conversationID))
		return "chat_case_logs_" + id, "index_case_seq_" + id, "index_case_send_time_" + id
	}
	return table, "index_seq_" + conversationID, "index_send_time_" + conversationID
}

// chatLogTable starts a statement on the message table of a conversation. gorm's Table must not get the name: it splits
// it at a dot and takes a name with a space or backtick as SQL. gorm quotes the table name in front of columns the same
// way, for example in First or in conditions given as a struct, so use only plain column names. "chat_log" makes such a
// statement fail for every conversation.
func (d *DataBase) chatLogTable(ctx context.Context, conversationID string) *gorm.DB {
	table, _, _ := d.chatLogNames(conversationID)
	table = quoteIdentifier(table)
	tx := d.conn.WithContext(ctx).Table("chat_log")
	tx.Statement.TableExpr = &clause.Expr{SQL: table}
	return tx.Clauses(clause.Insert{Table: clause.Table{Name: table, Raw: true}}) // the driver ignores TableExpr on insert
}

func (d *DataBase) initChatLog(ctx context.Context, conversationID string) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	tableName, seqIndex, sendTimeIndex := d.chatLogNames(conversationID)
	if !d.tableChecker.HasTable(tableName) {
		createTableSQL := fmt.Sprintf(`
            CREATE TABLE %s (
                client_msg_id CHAR(64),
                server_msg_id CHAR(64),
                send_id CHAR(64),
                recv_id CHAR(64),
                sender_platform_id INTEGER,
                sender_nick_name VARCHAR(255),
                sender_face_url VARCHAR(255),
                session_type INTEGER,
                msg_from INTEGER,
                content_type INTEGER,
                content VARCHAR(1000),
                is_read NUMERIC,
                status INTEGER,
                seq INTEGER DEFAULT 0,
                send_time INTEGER,
                create_time INTEGER,
                attached_info VARCHAR(1024),
                ex VARCHAR(1024),
                local_ex VARCHAR(1024),
                is_react NUMERIC,
                is_external_extensions NUMERIC,
                msg_first_modify_time INTEGER,
                PRIMARY KEY (client_msg_id)
            );`, quoteIdentifier(tableName))

		if result := d.conn.Exec(createTableSQL); result.Error != nil {
			return errs.WrapMsg(result.Error, "Create table failed", "table", tableName)
		}
		result := d.conn.Exec(fmt.Sprintf("CREATE INDEX %s ON %s (seq)", quoteIdentifier(seqIndex), quoteIdentifier(tableName)))
		if result.Error != nil {
			return errs.WrapMsg(result.Error, "Create index_seq failed", "table", tableName, "index", seqIndex)
		}
		result = d.conn.Exec(fmt.Sprintf("CREATE INDEX %s ON %s (send_time)", quoteIdentifier(sendTimeIndex), quoteIdentifier(tableName)))
		if result.Error != nil {
			return errs.WrapMsg(result.Error, "Create index_send_time failed", "table", tableName, "index", sendTimeIndex)
		}
		d.tableChecker.UpdateTable(tableName)
	}
	return nil
}

func (d *DataBase) checkTable(ctx context.Context, tableName string) bool {
	return d.conn.Migrator().HasTable(tableName)
}

func (d *DataBase) UpdateMessage(ctx context.Context, conversationID string, c *model_struct.LocalChatLog) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	t := d.chatLogTable(ctx, conversationID).Updates(c)
	if t.RowsAffected == 0 {
		return errs.WrapMsg(errors.New("RowsAffected == 0"), "no update ")
	}
	return errs.WrapMsg(t.Error, "UpdateMessage failed")
}

func (d *DataBase) UpdateMessageBySeq(ctx context.Context, conversationID string, c *model_struct.LocalChatLog) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("seq=?", c.Seq).Updates(c).Error, "UpdateMessage failed")
}

func (d *DataBase) BatchInsertMessageList(ctx context.Context, conversationID string, MessageList []*model_struct.LocalChatLog) error {
	err := d.initChatLog(ctx, conversationID)
	if err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return err
	}

	if MessageList == nil {
		return nil
	}
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Create(MessageList).Error, "BatchInsertMessageList failed")
}

func (d *DataBase) InsertMessage(ctx context.Context, conversationID string, Message *model_struct.LocalChatLog) error {
	if err := d.initChatLog(ctx, conversationID); err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return err
	}
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Create(Message).Error, "InsertMessage failed")
}
func (d *DataBase) GetMessage(ctx context.Context, conversationID string, clientMsgID string) (*model_struct.LocalChatLog, error) {
	err := d.initChatLog(ctx, conversationID)
	if err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return nil, err
	}
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	var c model_struct.LocalChatLog
	return &c, errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("client_msg_id = ?",
		clientMsgID).Take(&c).Error, "GetMessage failed")
}

func (d *DataBase) GetMessageBySeq(ctx context.Context, conversationID string, seq int64) (*model_struct.LocalChatLog, error) {
	err := d.initChatLog(ctx, conversationID)
	if err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return nil, err
	}
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	var c model_struct.LocalChatLog
	return &c, errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("seq = ?",
		seq).Take(&c).Error, "GetMessage failed")
}

func (d *DataBase) UpdateMessageTimeAndStatus(ctx context.Context, conversationID, clientMsgID string, serverMsgID string, sendTime int64, status int32) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Model(model_struct.LocalChatLog{}).Where("client_msg_id=? And seq=?", clientMsgID, 0).
		Updates(model_struct.LocalChatLog{Status: status, SendTime: sendTime, ServerMsgID: serverMsgID}).Error, "UpdateMessageStatusBySourceID failed")
}

func (d *DataBase) GetMessageList(ctx context.Context, conversationID string, count int, startTime, startSeq int64, startClientMsgID string, isReverse bool) (result []*model_struct.LocalChatLog, err error) {
	if err = d.initChatLog(ctx, conversationID); err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return nil, err
	}
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	var condition, timeOrder, timeSymbol string
	if isReverse {
		timeOrder = "send_time ASC,seq ASC,client_msg_id ASC"
		timeSymbol = ">"
	} else {
		timeOrder = "send_time DESC,seq DESC,client_msg_id DESC"
		timeSymbol = "<"
	}
	if startTime > 0 {
		condition = "send_time " + timeSymbol + " ? " +
			"OR (send_time = ? AND (seq " + timeSymbol + " ? OR (seq = ? AND client_msg_id " + timeSymbol + " ?)))"
		err = errs.WrapMsg(d.chatLogTable(ctx, conversationID).
			Where(condition, startTime, startTime, startSeq, startSeq, startClientMsgID).
			Order(timeOrder).Offset(0).Limit(count).Find(&result).Error, "GetMessageList failed")
		if err != nil {
			return nil, err
		}
	} else {
		err = errs.WrapMsg(d.chatLogTable(ctx, conversationID).Order(timeOrder).
			Offset(0).Limit(count).Find(&result).Error, "GetMessageList failed")
		if err != nil {
			return nil, err
		}
	}
	return result, err
}

func (d *DataBase) DeleteConversationAllMessages(ctx context.Context, conversationID string) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("1 = 1").Delete(model_struct.LocalChatLog{}).Error, "DeleteConversationAllMessages failed")
}

func (d *DataBase) MarkDeleteConversationAllMessages(ctx context.Context, conversationID string) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("1 = 1").Updates(model_struct.LocalChatLog{Status: constant.MsgStatusHasDeleted}).Error, "DeleteConversationAllMessages failed")
}

func (d *DataBase) DeleteConversationMsgs(ctx context.Context, conversationID string, msgIDs []string) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("client_msg_id IN ?", msgIDs).Delete(model_struct.LocalChatLog{}).Error, "DeleteConversationMsgs failed")
}

func (d *DataBase) DeleteConversationMsgsBySeqs(ctx context.Context, conversationID string, seqs []int64) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("seq IN ?", seqs).Delete(model_struct.LocalChatLog{}).Error, "DeleteConversationMsgs failed")
}

func (d *DataBase) SearchMessageByContentType(ctx context.Context, contentType []int, senderUserIDList []string, conversationID string, startTime, endTime int64, offset, count int) (result []*model_struct.LocalChatLog, err error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()

	query := d.chatLogTable(ctx, conversationID).
		Where("send_time BETWEEN ? AND ?", startTime, endTime).
		Where("status <= ?", constant.MsgStatusSendFailed).
		Where("content_type IN ?", contentType)

	if len(senderUserIDList) != 0 {
		query = query.Where("send_id IN ?", senderUserIDList)
	}

	err = errs.WrapMsg(query.Order("send_time DESC").
		Offset(offset).
		Limit(count).
		Find(&result).Error, "SearchMessage failed")

	return result, err
}

func (d *DataBase) SearchMessageByKeyword(ctx context.Context, contentType []int, senderUserIDList []string, keywordList []string, keywordListMatchType int, conversationID string, startTime, endTime int64, offset, count int) (result []*model_struct.LocalChatLog, err error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()

	query := d.chatLogTable(ctx, conversationID).
		Where("send_time BETWEEN ? AND ?", startTime, endTime).
		Where("status <= ?", constant.MsgStatusSendFailed).
		Where("content_type IN ?", contentType)

	if len(keywordList) > 0 {
		// Use OR logic if keywordListMatchType is KeywordMatchOr
		if keywordListMatchType == constant.KeywordMatchOr {
			orConditions := make([]string, len(keywordList))
			args := make([]any, len(keywordList))
			for i, keyword := range keywordList {
				orConditions[i] = "content LIKE ? ESCAPE '\\'"
				args[i] = likePattern(keyword)
			}
			query = query.Where("("+strings.Join(orConditions, " OR ")+")", args...)
		} else {
			// Use AND logic for other keywordListMatchType
			for _, keyword := range keywordList {
				query = query.Where("content LIKE ? ESCAPE '\\'", likePattern(keyword))
			}
		}
	}

	if len(senderUserIDList) != 0 {
		query = query.Where("send_id IN ?", senderUserIDList)
	}

	err = errs.WrapMsg(query.Order("send_time DESC").
		Offset(offset).
		Limit(count).
		Find(&result).Error, "SearchMessage failed")

	return result, err
}

// SearchMessageByContentTypeAndKeyword searches for messages in the database that match specified content types and keywords within a given time range.
func (d *DataBase) SearchMessageByContentTypeAndKeyword(ctx context.Context, contentType []int, conversationID string, senderUserIDList []string, keywordList []string, keywordListMatchType int, startTime, endTime int64) (result []*model_struct.LocalChatLog, err error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()

	query := d.chatLogTable(ctx, conversationID).
		Where("send_time BETWEEN ? AND ?", startTime, endTime).
		Where("status <= ?", constant.MsgStatusSendFailed).
		Where("content_type IN ?", contentType)

	if len(keywordList) > 0 {
		// Use OR logic if keywordListMatchType is KeywordMatchOr
		if keywordListMatchType == constant.KeywordMatchOr {
			orConditions := make([]string, len(keywordList))
			args := make([]any, len(keywordList))
			for i, keyword := range keywordList {
				orConditions[i] = "content LIKE ? ESCAPE '\\'"
				args[i] = likePattern(keyword)
			}
			query = query.Where("("+strings.Join(orConditions, " OR ")+")", args...)
		} else {
			// Use AND logic for other keywordListMatchType
			for _, keyword := range keywordList {
				query = query.Where("content LIKE ? ESCAPE '\\'", likePattern(keyword))
			}
		}
	}

	if len(senderUserIDList) > 0 {
		query = query.Where("send_id IN ?", senderUserIDList)
	}

	err = errs.WrapMsg(query.Order("send_time DESC").
		Find(&result).Error, "SearchMessage failed")

	return result, err
}

func (d *DataBase) UpdateMsgSenderFaceURLAndSenderNickname(ctx context.Context, conversationID, sendID, faceURL, nickname string) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.chatLogTable(ctx, conversationID).Model(model_struct.LocalChatLog{}).Where(
		"send_id = ?", sendID).Updates(
		map[string]any{"sender_face_url": faceURL, "sender_nick_name": nickname}).Error, utils.GetSelfFuncName()+" failed")
}

func (d *DataBase) UpdateColumnsMessage(ctx context.Context, conversationID, ClientMsgID string, args map[string]interface{}) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	c := model_struct.LocalChatLog{ClientMsgID: ClientMsgID}
	t := d.chatLogTable(ctx, conversationID).Model(&c).Updates(args)
	if t.RowsAffected == 0 {
		return errs.WrapMsg(errors.New("RowsAffected == 0"), "no update")
	}
	return errs.WrapMsg(t.Error, "UpdateColumnsConversation failed")
}
func (d *DataBase) SearchAllMessageByContentType(ctx context.Context, conversationID string, contentType int) (result []*model_struct.LocalChatLog, err error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()

	query := d.chatLogTable(ctx, conversationID).
		Where("content_type = ?", contentType)

	err = query.Find(&result).Error
	return result, err
}
func (d *DataBase) GetUnreadMessage(ctx context.Context, conversationID string) (msgs []*model_struct.LocalChatLog, err error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	err = errs.WrapMsg(d.chatLogTable(ctx, conversationID).Debug().Where("send_id != ? AND is_read = ?", d.loginUserID, constant.NotRead).Find(&msgs).Error, "GetMessageList failed")
	return msgs, err
}

func (d *DataBase) MarkConversationMessageAsReadBySeqs(ctx context.Context, conversationID string, seqs []int64) (rowsAffected int64, err error) {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	t := d.chatLogTable(ctx, conversationID).Where("seq in ? AND send_id != ?", seqs, d.loginUserID).Update("is_read", constant.HasRead)
	if t.RowsAffected == 0 {
		return 0, errs.WrapMsg(errors.New("RowsAffected == 0"), "no update")
	}
	return t.RowsAffected, errs.WrapMsg(t.Error, "UpdateMessageStatusBySourceID failed")
}

func (d *DataBase) MarkConversationMessageAsReadDB(ctx context.Context, conversationID string, msgIDs []string) (rowsAffected int64, err error) {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	var msgs []*model_struct.LocalChatLog
	if err := d.chatLogTable(ctx, conversationID).Where("client_msg_id in ? AND send_id != ?", msgIDs, d.loginUserID).Find(&msgs).Error; err != nil {
		return 0, errs.WrapMsg(err, "MarkConversationMessageAsReadDB failed")
	}
	for _, msg := range msgs {
		var attachedInfo sdk_struct.AttachedInfoElem
		utils.JsonStringToStruct(msg.AttachedInfo, &attachedInfo)
		attachedInfo.HasReadTime = utils.GetCurrentTimestampByMill()
		msg.IsRead = true
		msg.AttachedInfo = utils.StructToJsonString(attachedInfo)
		if err := d.chatLogTable(ctx, conversationID).Where("client_msg_id = ?", msg.ClientMsgID).Updates(msg).Error; err != nil {
			log.ZError(ctx, "MarkConversationMessageAsReadDB failed", err, "msg", msg)
		} else {
			rowsAffected++
		}
	}
	return rowsAffected, nil
}

func (d *DataBase) MarkConversationAllMessageAsRead(ctx context.Context, conversationID string) (rowsAffected int64, err error) {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	t := d.chatLogTable(ctx, conversationID).Where("send_id != ? AND is_read == ?", d.loginUserID, false).Update("is_read", constant.HasRead)
	if t.RowsAffected == 0 {
		return 0, errs.WrapMsg(errors.New("RowsAffected == 0"), "no update")
	}
	return t.RowsAffected, errs.WrapMsg(t.Error, "UpdateMessageStatusBySourceID failed")
}

func (d *DataBase) GetMessagesByClientMsgIDs(ctx context.Context, conversationID string, msgIDs []string) (msgs []*model_struct.LocalChatLog, err error) {
	err = d.initChatLog(ctx, conversationID)
	if err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return nil, err
	}
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	err = errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("client_msg_id IN ?", msgIDs).Order("send_time DESC").Find(&msgs).Error, "GetMessagesByClientMsgIDs error")
	return msgs, err
}

func (d *DataBase) GetMessagesBySeqs(ctx context.Context, conversationID string, seqs []int64) (msgs []*model_struct.LocalChatLog, err error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	err = errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("seq IN ?", seqs).Order("send_time DESC").Find(&msgs).Error, "GetMessagesBySeqs error")
	return msgs, err
}

func (d *DataBase) GetConversationNormalMsgSeq(ctx context.Context, conversationID string) (int64, error) {
	err := d.initChatLog(ctx, conversationID)
	if err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return 0, err
	}
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	var seq int64
	err = d.chatLogTable(ctx, conversationID).Select("IFNULL(max(seq),0)").Find(&seq).Error
	return seq, errs.WrapMsg(err, "GetConversationNormalMsgSeq")
}

func (d *DataBase) CheckConversationNormalMsgSeq(ctx context.Context, conversationID string) (int64, error) {
	var seq int64
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	if tableName, _, _ := d.chatLogNames(conversationID); d.tableChecker.HasTable(tableName) {
		err := d.chatLogTable(ctx, conversationID).Select("IFNULL(max(seq),0)").Find(&seq).Error
		return seq, errs.Wrap(err)
	}
	return 0, nil
}

func (d *DataBase) GetConversationPeerNormalMsgSeq(ctx context.Context, conversationID string) (int64, error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()
	var seq int64
	if tableName, _, _ := d.chatLogNames(conversationID); !d.tableChecker.HasTable(tableName) {
		return 0, nil
	}
	err := d.chatLogTable(ctx, conversationID).Select("IFNULL(max(seq),0)").Where("send_id != ?", d.loginUserID).Find(&seq).Error
	return seq, errs.WrapMsg(err, "GetConversationPeerNormalMsgSeq")
}

func (d *DataBase) UpdateMsgSenderFaceURL(ctx context.Context, sendID, faceURL string, sType int) error {
	d.mRWMutex.Lock()
	defer d.mRWMutex.Unlock()
	return errs.WrapMsg(d.conn.WithContext(ctx).Model(model_struct.LocalChatLog{}).Where(
		"send_id = ? and session_type = ? and sender_face_url != ? ", sendID, sType, faceURL).Updates(
		map[string]any{"sender_face_url": faceURL}).Error, utils.GetSelfFuncName()+" failed")
}

func (d *DataBase) GetLatestActiveMessage(ctx context.Context, conversationID string, isReverse bool) (result []*model_struct.LocalChatLog, err error) {
	if err = d.initChatLog(ctx, conversationID); err != nil {
		log.ZWarn(ctx, "initChatLog err", err)
		return nil, err
	}

	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()

	var timeOrder string
	if isReverse {
		timeOrder = "send_time ASC"
	} else {
		timeOrder = "send_time DESC"
	}

	// only get status < 4(NotHasDeleted) Msg
	err = errs.WrapMsg(d.chatLogTable(ctx, conversationID).Where("status < ?", constant.MsgStatusHasDeleted).Order(timeOrder).Offset(0).Limit(1).Find(&result).Error, "GetLatestActiveMessage failed")
	if err != nil {
		return nil, err
	}

	return result, err
}
func (d *DataBase) GetLatestValidServerMessage(ctx context.Context, conversationID string, startTime int64, isReverse bool) (*model_struct.LocalChatLog, error) {
	d.mRWMutex.RLock()
	defer d.mRWMutex.RUnlock()

	var condition, timeOrder, timeSymbol string
	var result model_struct.LocalChatLog

	if isReverse {
		timeOrder = "send_time DESC"
		timeSymbol = "<"
	} else {
		timeOrder = "send_time ASC"
		timeSymbol = ">"
	}

	condition = "send_time " + timeSymbol + " ? AND seq != ?"

	err := d.chatLogTable(ctx, conversationID).
		Where(condition, startTime, 0).
		Order(timeOrder + ",client_msg_id").
		Take(&result).Error

	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, errs.WrapMsg(err, "GetLatestValidServerMessage failed")
	}

	return &result, nil
}
