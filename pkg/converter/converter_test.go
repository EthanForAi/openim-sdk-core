package converter

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	pbConversation "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/sdkws"
)

func convEqual(t *testing.T, got, want any) {
	t.Helper()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("(-want +got)\n%s", diff)
	}
}

func convIsNil(v any) bool { return reflect.ValueOf(v).IsNil() }

func TestConverters_NilInNilOut(t *testing.T) {
	tests := map[string]any{
		"ServerConversationToLocal":                ServerConversationToLocal(nil),
		"LocalConversationToServer":                LocalConversationToServer(nil),
		"MsgDataToLocalChatLog":                    MsgDataToLocalChatLog(nil),
		"LocalChatLogToMsgStruct":                  LocalChatLogToMsgStruct(nil),
		"MsgStructToLocalChatLog":                  MsgStructToLocalChatLog(nil),
		"MsgStructToMsgData":                       MsgStructToMsgData(nil, nil),
		"MsgDataToMsgStruct":                       MsgDataToMsgStruct(nil),
		"ServerGroupToLocal":                       ServerGroupToLocal(nil),
		"ServerGroupMemberToLocal":                 ServerGroupMemberToLocal(nil),
		"ServerGroupRequestToLocal":                ServerGroupRequestToLocal(nil),
		"ServerGroupRequestToLocalForNotification": ServerGroupRequestToLocalForNotification(&sdkws.GroupInfo{}, nil),
		"ServerFriendRequestToLocal":               ServerFriendRequestToLocal(nil),
		"ServerFriendToLocal":                      ServerFriendToLocal(nil),
		"ServerBlackToLocal":                       ServerBlackToLocal(nil),
		"ServerUserToLocal":                        ServerUserToLocal(nil),
		"LocalUserToPublic":                        LocalUserToPublic(nil),
	}
	for name, got := range tests {
		if !convIsNil(got) {
			t.Errorf("%s(nil) = %+v, want nil", name, got)
		}
	}
}

func TestConverters_EmptyInputGivesEmptyResult(t *testing.T) {
	convEqual(t, ServerConversationToLocal(&pbConversation.Conversation{}), &model_struct.LocalConversation{})
	convEqual(t, ServerGroupToLocal(&sdkws.GroupInfo{}), &model_struct.LocalGroup{})
	convEqual(t, ServerGroupMemberToLocal(&sdkws.GroupMemberFullInfo{}), &model_struct.LocalGroupMember{})
	convEqual(t, ServerUserToLocal(&sdkws.UserInfo{}), &model_struct.LocalUser{})
	convEqual(t, LocalUserToPublic(&model_struct.LocalUser{}), &sdk_struct.PublicUser{})
	convEqual(t, MsgDataToMsgStruct(&sdkws.MsgData{}), &sdk_struct.MsgStruct{})
}

func TestConversation_BothDirections(t *testing.T) {
	local := &model_struct.LocalConversation{
		ConversationID: "sg_g1", ConversationType: 3, UserID: "u1", GroupID: "g1", RecvMsgOpt: 2, GroupAtType: 1,
		IsPinned: true, BurnDuration: 30, IsPrivateChat: true, AttachedInfo: "attached", Ex: "ex", MsgDestructTime: 60, IsMsgDestruct: true,
	}
	server := &pbConversation.Conversation{
		ConversationID: "sg_g1", ConversationType: 3, UserID: "u1", GroupID: "g1", RecvMsgOpt: 2, GroupAtType: 1,
		IsPinned: true, BurnDuration: 30, IsPrivateChat: true, AttachedInfo: "attached", Ex: "ex", MsgDestructTime: 60, IsMsgDestruct: true,
	}
	convEqual(t, ServerConversationToLocal(server), local)
	convEqual(t, ServerConversationToLocal(LocalConversationToServer(local)), local)
}

func TestGroupAndMember_AllFields(t *testing.T) {
	convEqual(t, ServerGroupToLocal(&sdkws.GroupInfo{
		GroupID: "g1", GroupName: "name", Notification: "notice", Introduction: "intro", FaceURL: "face", OwnerUserID: "owner",
		CreateTime: 1, MemberCount: 2, Ex: "ex", Status: 3, CreatorUserID: "creator", GroupType: 4, NeedVerification: 5,
		LookMemberInfo: 6, ApplyMemberFriend: 7, NotificationUpdateTime: 8, NotificationUserID: "editor",
	}), &model_struct.LocalGroup{
		GroupID: "g1", GroupName: "name", Notification: "notice", Introduction: "intro", FaceURL: "face", OwnerUserID: "owner",
		CreateTime: 1, MemberCount: 2, Ex: "ex", Status: 3, CreatorUserID: "creator", GroupType: 4, NeedVerification: 5,
		LookMemberInfo: 6, ApplyMemberFriend: 7, NotificationUpdateTime: 8, NotificationUserID: "editor",
	})
	convEqual(t, ServerGroupMemberToLocal(&sdkws.GroupMemberFullInfo{
		GroupID: "g1", UserID: "u1", RoleLevel: 60, JoinTime: 1, Nickname: "nick", FaceURL: "face", JoinSource: 2,
		OperatorUserID: "op", Ex: "ex", MuteEndTime: 3, InviterUserID: "inviter",
	}), &model_struct.LocalGroupMember{
		GroupID: "g1", UserID: "u1", RoleLevel: 60, JoinTime: 1, Nickname: "nick", FaceURL: "face", JoinSource: 2,
		OperatorUserID: "op", Ex: "ex", MuteEndTime: 3, InviterUserID: "inviter",
	})
}

func TestGroupRequest_AllFields(t *testing.T) {
	request := func() *sdkws.GroupRequest {
		return &sdkws.GroupRequest{
			UserInfo: &sdkws.PublicUserInfo{UserID: "u1", Nickname: "nick", FaceURL: "uface"},
			GroupInfo: &sdkws.GroupInfo{GroupID: "g1", GroupName: "name", Notification: "notice", Introduction: "intro", FaceURL: "gface",
				OwnerUserID: "owner", CreateTime: 1, MemberCount: 2, Status: 3, CreatorUserID: "creator", GroupType: 4},
			HandleResult: 1, ReqMsg: "req", HandleMsg: "handled", ReqTime: 5, HandleUserID: "admin", HandleTime: 6, Ex: "ex",
			JoinSource: 7, InviterUserID: "inviter",
		}
	}
	want := &model_struct.LocalGroupRequest{
		GroupID: "g1", GroupName: "name", Notification: "notice", Introduction: "intro", GroupFaceURL: "gface", CreateTime: 1, Status: 3,
		CreatorUserID: "creator", GroupType: 4, OwnerUserID: "owner", MemberCount: 2, UserID: "u1", Nickname: "nick", UserFaceURL: "uface",
		HandleResult: 1, ReqMsg: "req", HandledMsg: "handled", ReqTime: 5, HandleUserID: "admin", HandledTime: 6, Ex: "ex",
		JoinSource: 7, InviterUserID: "inviter",
	}
	convEqual(t, ServerGroupRequestToLocal(request()), want)
	convEqual(t, ServerGroupRequestToLocalForNotification(nil, request()), want)

	// The server sends the group next to the request, not inside it.
	split := request()
	group := split.GroupInfo
	split.GroupInfo = nil
	convEqual(t, ServerGroupRequestToLocalForNotification(group, split), want)
}

func TestRelationAndUser_AllFields(t *testing.T) {
	convEqual(t, ServerFriendRequestToLocal(&sdkws.FriendRequest{
		FromUserID: "from", FromNickname: "fn", FromFaceURL: "ff", ToUserID: "to", ToNickname: "tn", ToFaceURL: "tf",
		HandleResult: -1, ReqMsg: "req", CreateTime: 1, HandlerUserID: "handler", HandleMsg: "handled", HandleTime: 2, Ex: "ex",
	}), &model_struct.LocalFriendRequest{
		FromUserID: "from", FromNickname: "fn", FromFaceURL: "ff", ToUserID: "to", ToNickname: "tn", ToFaceURL: "tf",
		HandleResult: -1, ReqMsg: "req", CreateTime: 1, HandlerUserID: "handler", HandleMsg: "handled", HandleTime: 2, Ex: "ex",
	})
	convEqual(t, ServerFriendToLocal(&sdkws.FriendInfo{
		OwnerUserID: "me", Remark: "remark", CreateTime: 1, AddSource: 2, OperatorUserID: "op", Ex: "ex", IsPinned: true,
		FriendUser: &sdkws.UserInfo{UserID: "f1", Nickname: "nick", FaceURL: "face", Ex: "user ex"},
	}), &model_struct.LocalFriend{
		OwnerUserID: "me", FriendUserID: "f1", Remark: "remark", CreateTime: 1, AddSource: 2, OperatorUserID: "op",
		Nickname: "nick", FaceURL: "face", Ex: "ex", IsPinned: true,
	})
	convEqual(t, ServerBlackToLocal(&sdkws.BlackInfo{
		OwnerUserID: "me", CreateTime: 1, AddSource: 2, OperatorUserID: "op", Ex: "ex",
		BlackUserInfo: &sdkws.PublicUserInfo{UserID: "b1", Nickname: "nick", FaceURL: "face", Ex: "user ex"},
	}), &model_struct.LocalBlack{
		OwnerUserID: "me", BlockUserID: "b1", CreateTime: 1, AddSource: 2, OperatorUserID: "op", Nickname: "nick", FaceURL: "face", Ex: "ex",
	})
	local := &model_struct.LocalUser{UserID: "u1", Nickname: "nick", FaceURL: "face", CreateTime: 1, Ex: "ex", GlobalRecvMsgOpt: 2}
	convEqual(t, ServerUserToLocal(&sdkws.UserInfo{UserID: "u1", Nickname: "nick", FaceURL: "face", CreateTime: 1, Ex: "ex", GlobalRecvMsgOpt: 2}), local)
	convEqual(t, LocalUserToPublic(local), &sdk_struct.PublicUser{UserID: "u1", Nickname: "nick", FaceURL: "face", Ex: "ex", CreateTime: 1})
}

// convContents has one message of every content type, except those in the known issue below.
func convContents() map[string]*sdk_struct.MsgStruct {
	return map[string]*sdk_struct.MsgStruct{
		"text":          {ContentType: constant.Text, TextElem: &sdk_struct.TextElem{Content: "hello \"quoted\" \n <b>"}},
		"picture":       {ContentType: constant.Picture, PictureElem: &sdk_struct.PictureElem{SourcePath: "/p.png"}},
		"sound":         {ContentType: constant.Sound, SoundElem: &sdk_struct.SoundElem{UUID: "s", Duration: 3}},
		"video":         {ContentType: constant.Video, VideoElem: &sdk_struct.VideoElem{VideoUUID: "v", Duration: 9}},
		"file":          {ContentType: constant.File, FileElem: &sdk_struct.FileElem{FileName: "a.txt", FileSize: 10}},
		"at text":       {ContentType: constant.AtText, AtTextElem: &sdk_struct.AtTextElem{Text: "@bob", AtUserList: []string{"bob"}, IsAtSelf: true}},
		"merger":        {ContentType: constant.Merger, MergeElem: &sdk_struct.MergeElem{Title: "history", AbstractList: []string{"a"}}},
		"card":          {ContentType: constant.Card, CardElem: &sdk_struct.CardElem{UserID: "u", Nickname: "n"}},
		"location":      {ContentType: constant.Location, LocationElem: &sdk_struct.LocationElem{Description: "here", Longitude: 1.5, Latitude: -2.5}},
		"custom":        {ContentType: constant.Custom, CustomElem: &sdk_struct.CustomElem{Data: "d"}},
		"custom silent": {ContentType: constant.CustomMsgNotTriggerConversation, CustomElem: &sdk_struct.CustomElem{Data: "d"}},
		"custom online": {ContentType: constant.CustomMsgOnlineOnly, CustomElem: &sdk_struct.CustomElem{Data: "d"}},
		"quote":         {ContentType: constant.Quote, QuoteElem: &sdk_struct.QuoteElem{Text: "q"}},
		"face":          {ContentType: constant.Face, FaceElem: &sdk_struct.FaceElem{Index: 2, Data: "f"}},
		"advanced text": {ContentType: constant.AdvancedText, AdvancedTextElem: &sdk_struct.AdvancedTextElem{Text: "a"}},
		"markdown":      {ContentType: constant.MarkdownText, MarkdownTextElem: &sdk_struct.MarkdownTextElem{Content: "# t"}},
		"notification":  {ContentType: constant.GroupCreatedNotification, NotificationElem: &sdk_struct.NotificationElem{Detail: "{}"}},
	}
}

func TestMessage_SavedAndLoadedUnchanged(t *testing.T) {
	for name, msg := range convContents() {
		t.Run(name, func(t *testing.T) {
			msg.ClientMsgID, msg.ServerMsgID, msg.SendID, msg.RecvID = "c", "s", "me", "you"
			msg.CreateTime, msg.SendTime, msg.SessionType, msg.MsgFrom = 1, 2, constant.SingleChatType, 100
			msg.SenderPlatformID, msg.SenderNickname, msg.SenderFaceURL = 5, "nick", "face"
			msg.Seq, msg.IsRead, msg.Status, msg.Ex, msg.LocalEx = 7, true, constant.MsgStatusSendSuccess, "ex", "local ex"

			got := LocalChatLogToMsgStruct(MsgStructToLocalChatLog(msg))
			convEqual(t, got, msg)
		})
	}
}

// KNOWN ISSUE, current behavior. MsgStructToLocalChatLog has no case for Stream and Typing although
// PopulateMsgStructByContentType reads both. The content is saved as "null", so a received stream message
// has lost its type, text and packets when the history is read. It should be saved like the other types.
func TestKnownIssue_StreamContentIsNotSaved(t *testing.T) {
	stream := &sdk_struct.MsgStruct{ContentType: constant.Stream,
		Content: `{"type":"ai","content":"hello","packets":["a","b"],"end":true}`}
	if err := PopulateMsgStructByContentType(stream); err != nil {
		t.Fatal(err)
	}
	convEqual(t, stream.StreamElem, &sdk_struct.StreamElem{Type: "ai", Content: "hello", Packets: []string{"a", "b"}, End: true})
	saved := MsgStructToLocalChatLog(stream)
	convEqual(t, saved.Content, "null")
	convEqual(t, LocalChatLogToMsgStruct(saved).StreamElem, &sdk_struct.StreamElem{})

	typing := &sdk_struct.MsgStruct{ContentType: constant.Typing, TypingElem: &sdk_struct.TypingElem{MsgTips: "yes"}}
	convEqual(t, MsgStructToLocalChatLog(typing).Content, "null")
}

func TestMessage_ContentTypesFromServerJSON(t *testing.T) {
	stream := &sdk_struct.MsgStruct{ContentType: constant.Stream, Content: `{"type":"ai","content":"x","packets":["p"],"end":true}`}
	typing := &sdk_struct.MsgStruct{ContentType: constant.Typing, Content: `{"msgTips":"yes"}`}
	for _, m := range []*sdk_struct.MsgStruct{stream, typing} {
		if err := PopulateMsgStructByContentType(m); err != nil {
			t.Fatal(err)
		}
		convEqual(t, m.Content, "") // the raw JSON is replaced by the element
	}
	convEqual(t, stream.StreamElem, &sdk_struct.StreamElem{Type: "ai", Content: "x", Packets: []string{"p"}, End: true})
	convEqual(t, typing.TypingElem, &sdk_struct.TypingElem{MsgTips: "yes"})
}

func TestPopulateMsgStruct_BadContent(t *testing.T) {
	for _, content := range []string{"", "not json", `{"content":`, `[1]`} {
		msg := &sdk_struct.MsgStruct{ContentType: constant.Text, Content: content}
		if err := PopulateMsgStructByContentType(msg); err == nil {
			t.Errorf("content %q: no error", content)
		}
		if msg.TextElem == nil {
			t.Errorf("content %q: the element is nil, the app would crash on it", content)
		}
	}
	// A message in the database that cannot be parsed is still returned.
	got := LocalChatLogToMsgStruct(&model_struct.LocalChatLog{ClientMsgID: "c", ContentType: constant.Text, Content: "not json"})
	convEqual(t, got, &sdk_struct.MsgStruct{ClientMsgID: "c", ContentType: constant.Text, TextElem: &sdk_struct.TextElem{}})
}

func TestMessage_AttachedInfo(t *testing.T) {
	elem := &sdk_struct.AttachedInfoElem{IsPrivateChat: true, BurnDuration: 30, HasReadTime: 9}
	data, _ := json.Marshal(elem)
	msg := &sdk_struct.MsgStruct{ContentType: constant.Text, Content: `{"content":"x"}`, AttachedInfo: string(data)}
	if err := PopulateMsgStructByContentType(msg); err != nil {
		t.Fatal(err)
	}
	convEqual(t, msg.AttachedInfoElem, elem)
	convEqual(t, MsgStructToLocalChatLog(msg).AttachedInfo, string(data))
	convEqual(t, MsgStructToMsgData(msg, nil).AttachedInfo, string(data))

	// Broken attached info must not hide the message text.
	msg = &sdk_struct.MsgStruct{ContentType: constant.Text, Content: `{"content":"x"}`, AttachedInfo: "{"}
	if err := PopulateMsgStructByContentType(msg); err != nil {
		t.Fatal(err)
	}
	convEqual(t, msg.TextElem.Content, "x")
}

func TestMessage_GroupIDIsStoredInRecvID(t *testing.T) {
	for _, session := range []int32{constant.WriteGroupChatType, constant.ReadGroupChatType} {
		data := &sdkws.MsgData{SessionType: session, GroupID: "g1", RecvID: "ignored", ContentType: constant.Text, Content: []byte(`{}`)}
		convEqual(t, MsgDataToLocalChatLog(data).RecvID, "g1")
		saved := MsgStructToLocalChatLog(&sdk_struct.MsgStruct{SessionType: session, GroupID: "g1", ContentType: constant.Text, TextElem: &sdk_struct.TextElem{}})
		convEqual(t, saved.RecvID, "g1")
		loaded := LocalChatLogToMsgStruct(saved)
		convEqual(t, loaded.GroupID, "g1")
	}
	single := &sdkws.MsgData{SessionType: constant.SingleChatType, GroupID: "", RecvID: "you"}
	convEqual(t, MsgDataToLocalChatLog(single).RecvID, "you")
	convEqual(t, LocalChatLogToMsgStruct(&model_struct.LocalChatLog{SessionType: constant.SingleChatType, RecvID: "you", Content: "{}"}).GroupID, "")
}

func TestMsgDataToLocalChatLog_FieldsAndStatus(t *testing.T) {
	data := &sdkws.MsgData{
		ClientMsgID: "c", ServerMsgID: "s", SendID: "me", RecvID: "you", SenderPlatformID: 5, SenderNickname: "nick", SenderFaceURL: "face",
		SessionType: constant.SingleChatType, MsgFrom: 100, ContentType: constant.Text, Content: []byte(`{"content":"x"}`),
		IsRead: true, Seq: 7, SendTime: 2, CreateTime: 1, AttachedInfo: "a", Ex: "ex",
	}
	want := &model_struct.LocalChatLog{
		ClientMsgID: "c", ServerMsgID: "s", SendID: "me", RecvID: "you", SenderPlatformID: 5, SenderNickname: "nick", SenderFaceURL: "face",
		SessionType: constant.SingleChatType, MsgFrom: 100, ContentType: constant.Text, Content: `{"content":"x"}`,
		IsRead: true, Seq: 7, SendTime: 2, CreateTime: 1, AttachedInfo: "a", Ex: "ex", Status: constant.MsgStatusSendSuccess,
	}
	convEqual(t, MsgDataToLocalChatLog(data), want)

	// Everything that comes from the server was sent, only the deleted and filtered marks are kept.
	for status, stored := range map[int32]int32{
		0:                             constant.MsgStatusSendSuccess,
		constant.MsgStatusSending:     constant.MsgStatusSendSuccess,
		constant.MsgStatusSendFailed:  constant.MsgStatusSendSuccess,
		constant.MsgStatusHasDeleted:  constant.MsgStatusHasDeleted,
		constant.MsgStatusFiltered:    constant.MsgStatusFiltered,
		constant.MsgStatusSendSuccess: constant.MsgStatusSendSuccess,
	} {
		convEqual(t, MsgDataToLocalChatLog(&sdkws.MsgData{Status: status}).Status, stored)
	}
}

func TestMsgStructAndMsgData_BothDirections(t *testing.T) {
	push := &sdkws.OfflinePushInfo{Title: "title", Desc: "desc"}
	msg := &sdk_struct.MsgStruct{
		ClientMsgID: "c", ServerMsgID: "s", CreateTime: 1, SendTime: 2, SessionType: constant.ReadGroupChatType, SendID: "me", RecvID: "you",
		GroupID: "g1", MsgFrom: 100, ContentType: constant.Text, SenderPlatformID: 5, SenderNickname: "nick", SenderFaceURL: "face",
		Content: `{"content":"x"}`, Seq: 7, IsRead: true, Status: 2, OfflinePush: push, AttachedInfo: "a", Ex: "ex",
	}
	options := map[string]bool{constant.IsHistory: false, constant.IsPersistent: true}
	data := MsgStructToMsgData(msg, options)
	convEqual(t, data.Options, options)
	if back := MsgDataToMsgStruct(data); !reflect.DeepEqual(back, msg) {
		t.Fatalf("got %+v, want %+v", back, msg)
	}

	// The result does not share memory with the arguments.
	options[constant.IsHistory] = true
	if data.Options[constant.IsHistory] {
		t.Fatal("the options map is shared")
	}
	if got := MsgStructToMsgData(msg, map[string]bool{}).Options; got != nil {
		t.Fatalf("empty options became %v", got)
	}
}

func TestMsgStructToMsgData_AtUserList(t *testing.T) {
	msg := &sdk_struct.MsgStruct{ContentType: constant.AtText, AtTextElem: &sdk_struct.AtTextElem{AtUserList: []string{"a", "b"}}}
	data := MsgStructToMsgData(msg, nil)
	convEqual(t, data.AtUserIDList, []string{"a", "b"})
	data.AtUserIDList[0] = "changed"
	convEqual(t, msg.AtTextElem.AtUserList[0], "a")
	msg.AtTextElem.AtUserList = nil
	if got := MsgStructToMsgData(msg, nil).AtUserIDList; got != nil {
		t.Fatalf("got %v", got)
	}
}

// KNOWN ISSUE, current behavior. The converters check the outer pointer but not the nested one, so a
// response without user or group info panics. The nested fields should stay empty.
func TestKnownIssue_NestedNilPanics(t *testing.T) {
	tests := map[string]func(){
		"group request without group": func() { ServerGroupRequestToLocal(&sdkws.GroupRequest{UserInfo: &sdkws.PublicUserInfo{}}) },
		"group request without user":  func() { ServerGroupRequestToLocal(&sdkws.GroupRequest{GroupInfo: &sdkws.GroupInfo{}}) },
		"friend without user":         func() { ServerFriendToLocal(&sdkws.FriendInfo{}) },
		"black without user":          func() { ServerBlackToLocal(&sdkws.BlackInfo{}) },
	}
	for name, convert := range tests {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic: nested nil is handled now, update this test")
				}
			}()
			convert()
		})
	}
}
