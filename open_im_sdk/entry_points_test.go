package open_im_sdk

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
)

type nopUploadProgress struct{}

func (nopUploadProgress) Open(int64)                          {}
func (nopUploadProgress) PartSize(int64, int)                 {}
func (nopUploadProgress) HashPartProgress(int, int64, string) {}
func (nopUploadProgress) HashPartComplete(string, string)     {}
func (nopUploadProgress) UploadID(string)                     {}
func (nopUploadProgress) UploadPartComplete(int, int64, string) {
}
func (nopUploadProgress) UploadComplete(int64, int64, int64) {}
func (nopUploadProgress) Complete(int64, string, int)        {}
func (nopUploadProgress) OnProgress(int64, int64)            {}

// callbackEntryPoints calls every exported function that answers through a callback, with arguments as an app passes them.
var callbackEntryPoints = map[string]func(cb open_im_sdk_callback.Base){
	"GetAllConversationList":               func(cb open_im_sdk_callback.Base) { GetAllConversationList(cb, "op") },
	"GetConversationListSplit":             func(cb open_im_sdk_callback.Base) { GetConversationListSplit(cb, "op", 0, 10) },
	"GetOneConversation":                   func(cb open_im_sdk_callback.Base) { GetOneConversation(cb, "op", 1, "bob") },
	"GetMultipleConversation":              func(cb open_im_sdk_callback.Base) { GetMultipleConversation(cb, "op", `["si_a"]`) },
	"SetConversation":                      func(cb open_im_sdk_callback.Base) { SetConversation(cb, "op", "si_a", `{}`) },
	"HideConversation":                     func(cb open_im_sdk_callback.Base) { HideConversation(cb, "op", "si_a") },
	"SetConversationDraft":                 func(cb open_im_sdk_callback.Base) { SetConversationDraft(cb, "op", "si_a", "draft") },
	"GetTotalUnreadMsgCount":               func(cb open_im_sdk_callback.Base) { GetTotalUnreadMsgCount(cb, "op") },
	"FindMessageList":                      func(cb open_im_sdk_callback.Base) { FindMessageList(cb, "op", `[]`) },
	"GetAdvancedHistoryMessageList":        func(cb open_im_sdk_callback.Base) { GetAdvancedHistoryMessageList(cb, "op", `{}`) },
	"GetAdvancedHistoryMessageListReverse": func(cb open_im_sdk_callback.Base) { GetAdvancedHistoryMessageListReverse(cb, "op", `{}`) },
	"RevokeMessage":                        func(cb open_im_sdk_callback.Base) { RevokeMessage(cb, "op", "si_a", "c1") },
	"TypingStatusUpdate":                   func(cb open_im_sdk_callback.Base) { TypingStatusUpdate(cb, "op", "bob", "typing") },
	"MarkConversationMessageAsRead":        func(cb open_im_sdk_callback.Base) { MarkConversationMessageAsRead(cb, "op", "si_a") },
	"MarkAllConversationMessageAsRead":     func(cb open_im_sdk_callback.Base) { MarkAllConversationMessageAsRead(cb, "op") },
	"MarkMessagesAsReadByMsgID":            func(cb open_im_sdk_callback.Base) { MarkMessagesAsReadByMsgID(cb, "op", "si_a", `["c1"]`) },
	"DeleteMessageFromLocalStorage":        func(cb open_im_sdk_callback.Base) { DeleteMessageFromLocalStorage(cb, "op", "si_a", "c1") },
	"DeleteMessage":                        func(cb open_im_sdk_callback.Base) { DeleteMessage(cb, "op", "si_a", "c1") },
	"HideAllConversations":                 func(cb open_im_sdk_callback.Base) { HideAllConversations(cb, "op") },
	"DeleteAllMsgFromLocalAndSvr":          func(cb open_im_sdk_callback.Base) { DeleteAllMsgFromLocalAndSvr(cb, "op") },
	"DeleteAllMsgFromLocal":                func(cb open_im_sdk_callback.Base) { DeleteAllMsgFromLocal(cb, "op") },
	"ClearConversationAndDeleteAllMsg":     func(cb open_im_sdk_callback.Base) { ClearConversationAndDeleteAllMsg(cb, "op", "si_a") },
	"DeleteConversationAndDeleteAllMsg":    func(cb open_im_sdk_callback.Base) { DeleteConversationAndDeleteAllMsg(cb, "op", "si_a") },
	"InsertSingleMessageToLocalStorage": func(cb open_im_sdk_callback.Base) {
		InsertSingleMessageToLocalStorage(cb, "op", `{}`, "bob", "alice")
	},
	"InsertGroupMessageToLocalStorage": func(cb open_im_sdk_callback.Base) {
		InsertGroupMessageToLocalStorage(cb, "op", `{}`, "g1", "alice")
	},
	"SearchLocalMessages": func(cb open_im_sdk_callback.Base) { SearchLocalMessages(cb, "op", `{}`) },
	"SetMessageLocalEx":   func(cb open_im_sdk_callback.Base) { SetMessageLocalEx(cb, "op", "si_a", "c1", "ex") },
	"SearchConversation":  func(cb open_im_sdk_callback.Base) { SearchConversation(cb, "op", "a") },
	"ChangeInputStates":   func(cb open_im_sdk_callback.Base) { ChangeInputStates(cb, "op", "si_a", true) },
	"GetInputStates":      func(cb open_im_sdk_callback.Base) { GetInputStates(cb, "op", "si_a", "bob") },

	"CreateGroup":                 func(cb open_im_sdk_callback.Base) { CreateGroup(cb, "op", `{}`) },
	"JoinGroup":                   func(cb open_im_sdk_callback.Base) { JoinGroup(cb, "op", "g1", "hi", 3, "") },
	"QuitGroup":                   func(cb open_im_sdk_callback.Base) { QuitGroup(cb, "op", "g1") },
	"DismissGroup":                func(cb open_im_sdk_callback.Base) { DismissGroup(cb, "op", "g1") },
	"ChangeGroupMute":             func(cb open_im_sdk_callback.Base) { ChangeGroupMute(cb, "op", "g1", true) },
	"ChangeGroupMemberMute":       func(cb open_im_sdk_callback.Base) { ChangeGroupMemberMute(cb, "op", "g1", "bob", 60) },
	"TransferGroupOwner":          func(cb open_im_sdk_callback.Base) { TransferGroupOwner(cb, "op", "g1", "bob") },
	"KickGroupMember":             func(cb open_im_sdk_callback.Base) { KickGroupMember(cb, "op", "g1", "", `["bob"]`) },
	"SetGroupInfo":                func(cb open_im_sdk_callback.Base) { SetGroupInfo(cb, "op", `{}`) },
	"SetGroupMemberInfo":          func(cb open_im_sdk_callback.Base) { SetGroupMemberInfo(cb, "op", `{}`) },
	"GetJoinedGroupList":          func(cb open_im_sdk_callback.Base) { GetJoinedGroupList(cb, "op") },
	"GetJoinedGroupListPage":      func(cb open_im_sdk_callback.Base) { GetJoinedGroupListPage(cb, "op", 0, 10) },
	"GetSpecifiedGroupsInfo":      func(cb open_im_sdk_callback.Base) { GetSpecifiedGroupsInfo(cb, "op", `["g1"]`) },
	"SearchGroups":                func(cb open_im_sdk_callback.Base) { SearchGroups(cb, "op", `{}`) },
	"GetGroupMemberOwnerAndAdmin": func(cb open_im_sdk_callback.Base) { GetGroupMemberOwnerAndAdmin(cb, "op", "g1") },
	"GetGroupMemberListByJoinTimeFilter": func(cb open_im_sdk_callback.Base) {
		GetGroupMemberListByJoinTimeFilter(cb, "op", "g1", 0, 10, 0, 0, `[]`)
	},
	"GetSpecifiedGroupMembersInfo":       func(cb open_im_sdk_callback.Base) { GetSpecifiedGroupMembersInfo(cb, "op", "g1", `["bob"]`) },
	"GetGroupMemberList":                 func(cb open_im_sdk_callback.Base) { GetGroupMemberList(cb, "op", "g1", 0, 0, 10) },
	"GetGroupApplicationListAsRecipient": func(cb open_im_sdk_callback.Base) { GetGroupApplicationListAsRecipient(cb, "op", `{}`) },
	"GetGroupApplicationListAsApplicant": func(cb open_im_sdk_callback.Base) { GetGroupApplicationListAsApplicant(cb, "op", `{}`) },
	"SearchGroupMembers":                 func(cb open_im_sdk_callback.Base) { SearchGroupMembers(cb, "op", `{}`) },
	"IsJoinGroup":                        func(cb open_im_sdk_callback.Base) { IsJoinGroup(cb, "op", "g1") },
	"GetUsersInGroup":                    func(cb open_im_sdk_callback.Base) { GetUsersInGroup(cb, "op", "g1", `["bob"]`) },
	"InviteUserToGroup":                  func(cb open_im_sdk_callback.Base) { InviteUserToGroup(cb, "op", "g1", "", `["bob"]`) },
	"AcceptGroupApplication":             func(cb open_im_sdk_callback.Base) { AcceptGroupApplication(cb, "op", "g1", "bob", "") },
	"RefuseGroupApplication":             func(cb open_im_sdk_callback.Base) { RefuseGroupApplication(cb, "op", "g1", "bob", "") },
	"CheckLocalGroupFullSync":            func(cb open_im_sdk_callback.Base) { CheckLocalGroupFullSync(cb, "op") },
	"CheckGroupMemberFullSync":           func(cb open_im_sdk_callback.Base) { CheckGroupMemberFullSync(cb, "op", "g1") },
	"GetGroupApplicationUnhandledCount":  func(cb open_im_sdk_callback.Base) { GetGroupApplicationUnhandledCount(cb, "op", `{}`) },

	"GetSpecifiedFriendsInfo":             func(cb open_im_sdk_callback.Base) { GetSpecifiedFriendsInfo(cb, "op", `["bob"]`, true) },
	"GetFriendList":                       func(cb open_im_sdk_callback.Base) { GetFriendList(cb, "op", false) },
	"GetFriendListPage":                   func(cb open_im_sdk_callback.Base) { GetFriendListPage(cb, "op", 0, 10, false) },
	"SearchFriends":                       func(cb open_im_sdk_callback.Base) { SearchFriends(cb, "op", `{}`) },
	"CheckFriend":                         func(cb open_im_sdk_callback.Base) { CheckFriend(cb, "op", `["bob"]`) },
	"AddFriend":                           func(cb open_im_sdk_callback.Base) { AddFriend(cb, "op", `{}`) },
	"UpdateFriends":                       func(cb open_im_sdk_callback.Base) { UpdateFriends(cb, "op", `{}`) },
	"DeleteFriend":                        func(cb open_im_sdk_callback.Base) { DeleteFriend(cb, "op", "bob") },
	"GetFriendApplicationListAsRecipient": func(cb open_im_sdk_callback.Base) { GetFriendApplicationListAsRecipient(cb, "op", `{}`) },
	"GetFriendApplicationListAsApplicant": func(cb open_im_sdk_callback.Base) { GetFriendApplicationListAsApplicant(cb, "op", `{}`) },
	"AcceptFriendApplication":             func(cb open_im_sdk_callback.Base) { AcceptFriendApplication(cb, "op", `{}`) },
	"RefuseFriendApplication":             func(cb open_im_sdk_callback.Base) { RefuseFriendApplication(cb, "op", `{}`) },
	"AddBlack":                            func(cb open_im_sdk_callback.Base) { AddBlack(cb, "op", "bob", "") },
	"GetBlackList":                        func(cb open_im_sdk_callback.Base) { GetBlackList(cb, "op") },
	"RemoveBlack":                         func(cb open_im_sdk_callback.Base) { RemoveBlack(cb, "op", "bob") },
	"GetFriendApplicationUnhandledCount":  func(cb open_im_sdk_callback.Base) { GetFriendApplicationUnhandledCount(cb, "op", `{}`) },

	"UpdateFcmToken": func(cb open_im_sdk_callback.Base) { UpdateFcmToken(cb, "op", "fcm", 60) },
	"SetAppBadge":    func(cb open_im_sdk_callback.Base) { SetAppBadge(cb, "op", 3) },
	"UploadLogs":     func(cb open_im_sdk_callback.Base) { UploadLogs(cb, "op", -1, "", nopUploadProgress{}) },
	"CancelUpload":   func(cb open_im_sdk_callback.Base) { CancelUpload(cb, "op") },
	"UploadFile":     func(cb open_im_sdk_callback.Base) { UploadFile(cb, "op", `{}`, nopUploadProgress{}) },

	"GetUsersInfo":        func(cb open_im_sdk_callback.Base) { GetUsersInfo(cb, "op", `["bob"]`) },
	"SetSelfInfo":         func(cb open_im_sdk_callback.Base) { SetSelfInfo(cb, "op", `{}`) },
	"GetSelfUserInfo":     func(cb open_im_sdk_callback.Base) { GetSelfUserInfo(cb, "op") },
	"GetUserClientConfig": func(cb open_im_sdk_callback.Base) { GetUserClientConfig(cb, "op") },

	"SubscribeUsersStatus":    func(cb open_im_sdk_callback.Base) { SubscribeUsersStatus(cb, "op", `[]`) },
	"UnsubscribeUsersStatus":  func(cb open_im_sdk_callback.Base) { UnsubscribeUsersStatus(cb, "op", `["bob"]`) },
	"GetSubscribeUsersStatus": func(cb open_im_sdk_callback.Base) { GetSubscribeUsersStatus(cb, "op") },
	"GetUserStatus":           func(cb open_im_sdk_callback.Base) { GetUserStatus(cb, "op", `[]`) },
}

// stringEntryPoints are the functions that return a message, or an empty string on failure.
var stringEntryPoints = map[string]struct {
	call func() string
	want string // part of the result after a login, empty when the files named in the arguments do not exist
}{
	"GetAtAllTag":                    {func() string { return GetAtAllTag("op") }, "AtAllTag"},
	"CreateTextMessage":              {func() string { return CreateTextMessage("op", "hello") }, "hello"},
	"CreateAdvancedTextMessage":      {func() string { return CreateAdvancedTextMessage("op", "hello", `[]`) }, "hello"},
	"CreateTextAtMessage":            {func() string { return CreateTextAtMessage("op", "hello", `["bob"]`, `[]`, "") }, "bob"},
	"CreateLocationMessage":          {func() string { return CreateLocationMessage("op", "park", 1.25, 2.5) }, `"longitude":1.25`},
	"CreateCustomMessage":            {func() string { return CreateCustomMessage("op", "d1", "e1", "x1") }, `"extension":"e1"`},
	"CreateQuoteMessage":             {func() string { return CreateQuoteMessage("op", "yes", `{"clientMsgID":"q1"}`) }, "q1"},
	"CreateAdvancedQuoteMessage":     {func() string { return CreateAdvancedQuoteMessage("op", "yes", `{"clientMsgID":"q1"}`, `[]`) }, "q1"},
	"CreateCardMessage":              {func() string { return CreateCardMessage("op", `{"userID":"carol"}`) }, "carol"},
	"CreateFaceMessage":              {func() string { return CreateFaceMessage("op", 7, "smile") }, `"index":7`},
	"CreateMergerMessage":            {func() string { return CreateMergerMessage("op", `[]`, "title1", `["s1"]`) }, "title1"},
	"CreateForwardMessage":           {func() string { return CreateForwardMessage("op", `{"contentType":101,"status":2}`) }, `"contentType":101`},
	"CreateImageMessageByURL":        {func() string { return CreateImageMessageByURL("op", "/a", `{"url":"u1"}`, `{}`, `{}`) }, "u1"},
	"CreateSoundMessageByURL":        {func() string { return CreateSoundMessageByURL("op", `{"sourceUrl":"u1"}`) }, "u1"},
	"CreateVideoMessageByURL":        {func() string { return CreateVideoMessageByURL("op", `{"videoUrl":"u1"}`) }, "u1"},
	"CreateFileMessageByURL":         {func() string { return CreateFileMessageByURL("op", `{"sourceUrl":"u1"}`) }, "u1"},
	"CreateVideoMessageFromFullPath": {func() string { return CreateVideoMessageFromFullPath("op", "/no/v", "mp4", 1, "/no/s") }, ""},
	"CreateImageMessageFromFullPath": {func() string { return CreateImageMessageFromFullPath("op", "/no/i") }, ""},
	"CreateSoundMessageFromFullPath": {func() string { return CreateSoundMessageFromFullPath("op", "/no/s", 1) }, ""},
	"CreateFileMessageFromFullPath":  {func() string { return CreateFileMessageFromFullPath("op", "/no/f", "f") }, ""},
	"CreateImageMessage":             {func() string { return CreateImageMessage("op", "/no/i") }, ""},
	"CreateSoundMessage":             {func() string { return CreateSoundMessage("op", "/no/s", 1) }, ""},
	"CreateVideoMessage":             {func() string { return CreateVideoMessage("op", "/no/v", "mp4", 1, "/no/s") }, ""},
	"CreateFileMessage":              {func() string { return CreateFileMessage("op", "/no/f", "f") }, ""},
}

func TestEntryPoints_NeedALogin(t *testing.T) {
	useContext(t, LogoutStatus)
	for name, fn := range callbackEntryPoints {
		cb := newResult()
		fn(cb)
		if got := cb.wait(t); got.code != sdkerrs.SDKNotLoginError {
			t.Errorf("%s = %+v", name, got)
		}
	}
	for name, c := range stringEntryPoints {
		if got := c.call(); got != "" {
			t.Errorf("%s = %q", name, got)
		}
	}
}

// After a login the arguments of every function must fit the internal function behind it. The compiler cannot check
// that, because the calls go through reflection. What the functions do is tested in their own packages.
func TestEntryPoints_ArgumentsFitTheInternalFunctions(t *testing.T) {
	s := newSession(t, nil)
	s.mustLogin("alice")
	s.settle()
	for name, c := range stringEntryPoints {
		if got := c.call(); (c.want == "") != (got == "") || !strings.Contains(strings.ReplaceAll(got, `\"`, `"`), c.want) {
			t.Errorf("%s = %q, want %q", name, got, c.want)
		}
	}
	s.mu.Lock()
	s.apiErr = 1001 // nothing is changed on the server
	s.mu.Unlock()
	for name, fn := range callbackEntryPoints {
		t.Run(name, func(t *testing.T) {
			cb := newResult()
			fn(cb)
			got := cb.wait(t)
			for _, bad := range []string{"go code error", "json.Unmarshal error", "reflect: "} {
				if strings.Contains(got.text, bad) && !got.ok {
					t.Errorf("%+v", got)
				}
			}
		})
	}
	for name, send := range map[string]func(cb open_im_sdk_callback.SendMsgCallBack, op, msg, recv, group, offline string, online bool){
		"SendMessage": SendMessage, "SendMessageNotOss": SendMessageNotOss} {
		cb := newResult()
		send(cb, "op", `{}`, "", "", `{}`, false)
		if got := cb.wait(t); got.ok || strings.Contains(got.text, "go code error") {
			t.Errorf("%s without a receiver = %+v", name, got)
		}
	}
	if got := GetConversationIDBySessionType("op", "g1", 3); got != "sg_g1" {
		t.Errorf("conversation ID = %q", got)
	}
}

// Logs is the only function besides Login that works before a login.
func TestLogs_WorkBeforeLogin(t *testing.T) {
	useContext(t, LogoutStatus)
	cb := newResult()
	Logs(cb, "op", 5, "a.go", 1, "message", "", `[]`)
	equal(t, "result", cb.wait(t).ok, true)
	IMUserContext.third = nil
	Logs(cb, "op", 5, "a.go", 1, "message", "", `[]`)
	equal(t, "without resources", cb.wait(t).code, sdkerrs.SdkInternalError)
}

// KNOWN ISSUE, current behavior. UploadFile supports a missing progress listener (File.UploadFile replaces nil), but the
// reflection in call_ panics on a nil argument, so the app gets an unknown error and no upload.
// Right behavior: upload without reporting progress.
func TestKnownIssue_UploadWithoutProgressListenerFails(t *testing.T) {
	useContext(t, Logged)
	cb := newResult()
	UploadFile(cb, "op", `{}`, nil)
	got := cb.wait(t)
	if got.code != sdkerrs.UnknownCode || !strings.Contains(got.text, "call panic") {
		t.Fatalf("result = %+v", got)
	}
}

// The tables above must contain every exported function, otherwise a new one would go untested.
func TestEntryPoints_AllExportedFunctionsAreCovered(t *testing.T) {
	covered := map[string]bool{}
	for _, name := range []string{ // tested on their own
		"Login", "Logout", "SetAppBackgroundStatus", "NetworkStatusChanged", "Logs", "SendMessage", "SendMessageNotOss",
		"GetLoginUserID", "GetSdkVersion", "GetConversationIDBySessionType"} {
		covered[name] = true
	}
	for name := range callbackEntryPoints {
		covered[name] = true
	}
	for name := range stringEntryPoints {
		covered[name] = true
	}
	pkgs, err := parser.ParseDir(token.NewFileSet(), ".", func(f fs.FileInfo) bool { return !strings.HasSuffix(f.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for path, file := range pkgs["open_im_sdk"].Files {
		for _, d := range file.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !fn.Name.IsExported() || !answersApp(fn) {
				continue
			}
			found++
			if !covered[fn.Name.Name] {
				t.Errorf("%s in %s has no test", fn.Name.Name, filepath.Base(path))
			}
			delete(covered, fn.Name.Name)
		}
	}
	if found < 100 || len(covered) != 0 {
		t.Errorf("%d functions found, not found: %v", found, covered)
	}
}

// answersApp tells whether a function reports to a callback or returns a string.
func answersApp(fn *ast.FuncDecl) bool {
	if r := fn.Type.Results; r != nil && len(r.List) == 1 {
		id, ok := r.List[0].Type.(*ast.Ident)
		return ok && id.Name == "string"
	}
	if p := fn.Type.Params.List; len(p) > 0 && len(p[0].Names) > 0 {
		return p[0].Names[0].Name == "callback"
	}
	return false
}
