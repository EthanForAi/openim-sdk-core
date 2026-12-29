package converter

import (
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/protocol/sdkws"
)

func ServerGroupToLocal(info *sdkws.GroupInfo) *model_struct.LocalGroup {
	if info == nil {
		return nil
	}
	return &model_struct.LocalGroup{
		GroupID:                info.GroupID,
		GroupName:              info.GroupName,
		Notification:           info.Notification,
		Introduction:           info.Introduction,
		FaceURL:                info.FaceURL,
		CreateTime:             info.CreateTime,
		Status:                 info.Status,
		CreatorUserID:          info.CreatorUserID,
		GroupType:              info.GroupType,
		OwnerUserID:            info.OwnerUserID,
		MemberCount:            int32(info.MemberCount),
		Ex:                     info.Ex,
		NeedVerification:       info.NeedVerification,
		LookMemberInfo:         info.LookMemberInfo,
		ApplyMemberFriend:      info.ApplyMemberFriend,
		NotificationUpdateTime: info.NotificationUpdateTime,
		NotificationUserID:     info.NotificationUserID,
	}
}

func ServerGroupMemberToLocal(info *sdkws.GroupMemberFullInfo) *model_struct.LocalGroupMember {
	if info == nil {
		return nil
	}
	return &model_struct.LocalGroupMember{
		GroupID:        info.GroupID,
		UserID:         info.UserID,
		Nickname:       info.Nickname,
		FaceURL:        info.FaceURL,
		RoleLevel:      info.RoleLevel,
		JoinTime:       info.JoinTime,
		JoinSource:     info.JoinSource,
		InviterUserID:  info.InviterUserID,
		MuteEndTime:    info.MuteEndTime,
		OperatorUserID: info.OperatorUserID,
		Ex:             info.Ex,
	}
}

func ServerGroupRequestToLocal(info *sdkws.GroupRequest) *model_struct.LocalGroupRequest {
	if info == nil {
		return nil
	}
	return &model_struct.LocalGroupRequest{
		GroupID:       info.GroupInfo.GetGroupID(),
		GroupName:     info.GroupInfo.GetGroupName(),
		Notification:  info.GroupInfo.GetNotification(),
		Introduction:  info.GroupInfo.GetIntroduction(),
		GroupFaceURL:  info.GroupInfo.GetFaceURL(),
		CreateTime:    info.GroupInfo.GetCreateTime(),
		Status:        info.GroupInfo.GetStatus(),
		CreatorUserID: info.GroupInfo.GetCreatorUserID(),
		GroupType:     info.GroupInfo.GetGroupType(),
		OwnerUserID:   info.GroupInfo.GetOwnerUserID(),
		MemberCount:   int32(info.GroupInfo.GetMemberCount()),
		UserID:        info.UserInfo.GetUserID(),
		Nickname:      info.UserInfo.GetNickname(),
		UserFaceURL:   info.UserInfo.GetFaceURL(),
		HandleResult:  info.HandleResult,
		ReqMsg:        info.ReqMsg,
		HandledMsg:    info.HandleMsg,
		ReqTime:       info.ReqTime,
		HandleUserID:  info.HandleUserID,
		HandledTime:   info.HandleTime,
		Ex:            info.Ex,
		JoinSource:    info.JoinSource,
		InviterUserID: info.InviterUserID,
	}
}

func ServerGroupRequestToLocalForNotification(groupInfo *sdkws.GroupInfo, groupRequest *sdkws.GroupRequest) *model_struct.LocalGroupRequest {
	if groupRequest == nil {
		return nil
	}
	if groupInfo != nil {
		groupRequest.GroupInfo = groupInfo
	}
	return ServerGroupRequestToLocal(groupRequest)
}
