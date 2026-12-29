package open_im_sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/open_im_sdk_callback"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/openim-sdk-core/v3/version"
)

func initConfig(t *testing.T, change func(c *sdk_struct.IMConfig)) string {
	t.Helper()
	c := sdk_struct.IMConfig{PlatformID: 1, ApiAddr: "http://127.0.0.1:1", WsAddr: "ws://127.0.0.1:1",
		DataDir: t.TempDir(), LogFilePath: logDir, IsLogStandardOutput: true, LogLevel: 6}
	if change != nil {
		change(&c)
	}
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// logDir outlives the single tests because the logger is global.
var logDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "open_im_sdk_test")
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	logDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func TestInitSDK_RejectsInvalidConfiguration(t *testing.T) {
	rec := newConnRecorder()
	for name, c := range map[string]struct {
		listener open_im_sdk_callback.OnConnListener
		change   func(c *sdk_struct.IMConfig)
		raw      string
	}{
		"empty":              {listener: rec, raw: " "},
		"not json":           {listener: rec, raw: "{"},
		"no platform":        {listener: rec, change: func(c *sdk_struct.IMConfig) { c.PlatformID = 0 }},
		"api address":        {listener: rec, change: func(c *sdk_struct.IMConfig) { c.ApiAddr = "127.0.0.1:1" }},
		"no api address":     {listener: rec, change: func(c *sdk_struct.IMConfig) { c.ApiAddr = "" }},
		"ws address":         {listener: rec, change: func(c *sdk_struct.IMConfig) { c.WsAddr = "http://127.0.0.1:1" }},
		"proxy scheme":       {listener: rec, change: func(c *sdk_struct.IMConfig) { c.ProxyURL = "ftp://127.0.0.1:1" }},
		"proxy no host":      {listener: rec, change: func(c *sdk_struct.IMConfig) { c.ProxyURL = "http://" }},
		"without a listener": {},
	} {
		t.Run(name, func(t *testing.T) {
			u := useContext(t, 0)
			raw := c.raw
			if raw == "" {
				raw = initConfig(t, c.change)
			}
			equal(t, "accepted", InitSDK(c.listener, "op", raw), false)
			if u.Info().IMConfig != nil {
				t.Fatal("a rejected configuration must not be stored")
			}
			cb := newResult()
			Login(cb, "op", "alice", "test-token")
			equal(t, "login", cb.wait(t).code, sdkerrs.SDKNotInitError)
		})
	}
}

func TestInitSDK_StoresTheConfigurationAndMayBeRepeated(t *testing.T) {
	u := useContext(t, 0)
	equal(t, "before login", u.loginStatus, 0)
	first, second := newConnRecorder(), newConnRecorder()
	equal(t, "first", InitSDK(first, "op", initConfig(t, nil)), true)
	cfg := initConfig(t, func(c *sdk_struct.IMConfig) { c.PlatformID, c.LogRemainCount = 5, 3 })
	equal(t, "second", InitSDK(second, "op", cfg), true)
	equal(t, "platform", u.ImConfig().PlatformID, int32(5))
	equal(t, "addresses", []string{u.ImConfig().ApiAddr, u.ImConfig().WsAddr}, []string{"http://127.0.0.1:1", "ws://127.0.0.1:1"})
	if u.ConnListener() != open_im_sdk_callback.OnConnListener(second) {
		t.Fatal("the latest listener is used")
	}
	equal(t, "InitSDK of the context without a listener", u.InitSDK(&sdk_struct.IMConfig{}, nil), false)
	equal(t, "platform", u.ImConfig().PlatformID, int32(5))
	equal(t, "version", GetSdkVersion(), version.Version)
}

func TestUnInitSDK(t *testing.T) {
	u := useContext(t, Logged)
	UnInitSDK("op")
	if u.Info().IMConfig == nil || GetLoginStatus("op") != Logged {
		t.Fatal("uninitializing while logged in must do nothing")
	}
	u.setLoginStatus(LogoutStatus)
	UnInitSDK("op")
	equal(t, "status", GetLoginStatus("op"), 0)
	cb := newResult()
	GetSelfUserInfo(cb, "op")
	equal(t, "code", cb.wait(t).code, sdkerrs.SDKNotInitError)
	UnInitSDK("op") // again
	equal(t, "initialized again", InitSDK(newConnRecorder(), "op", initConfig(t, nil)), true)
}

func TestSessionFunctionsBeforeLogin(t *testing.T) {
	useContext(t, LogoutStatus)
	equal(t, "status", GetLoginStatus("op"), LogoutStatus)
	equal(t, "user", GetLoginUserID(), "")
	for name, fn := range map[string]func(cb *resultCallback){
		"logout":     func(cb *resultCallback) { Logout(cb, "op") },
		"background": func(cb *resultCallback) { SetAppBackgroundStatus(cb, "op", true) },
		"network":    func(cb *resultCallback) { NetworkStatusChanged(cb, "op") },
	} {
		cb := newResult()
		fn(cb)
		equal(t, name, cb.wait(t).code, sdkerrs.SDKNotLoginError)
	}
	old := IMUserContext
	IMUserContext = nil
	defer func() { IMUserContext = old }()
	equal(t, "user without a context", GetLoginUserID(), "")
	SetUserListener(newEmptyUserListener(context.Background())) // ignored, no panic
}

func TestNewIMUserContext_IsASingleton(t *testing.T) {
	if NewIMUserContext() != IMUserContext {
		t.Fatal("the package must use one context")
	}
	if NewLoginMgr() == NewLoginMgr() {
		t.Fatal("login managers are independent")
	}
}

func TestListeners_DefaultsAcceptEveryEvent(t *testing.T) {
	u := useContext(t, LogoutStatus)
	for _, l := range []any{u.UserListener(), u.FriendshipListener(), u.GroupListener(), u.ConversationListener(),
		u.AdvancedMsgListener(), u.BusinessListener()} {
		v := reflect.ValueOf(l)
		if !v.IsValid() || v.IsNil() {
			t.Fatal("a listener is missing")
		}
		for i := 0; i < v.NumMethod(); i++ {
			m := v.Method(i)
			args := make([]reflect.Value, m.Type().NumIn())
			for n := range args {
				args[n] = reflect.Zero(m.Type().In(n))
			}
			m.Call(args)
		}
	}
}

type markedUserListener struct {
	open_im_sdk_callback.OnUserListener
	ch chan string
}

func (m markedUserListener) OnUserStatusChanged(s string) { m.ch <- s }

func TestListeners_AreStoredReplacedAndKeptAfterLogout(t *testing.T) {
	u := useContext(t, LogoutStatus)
	bg := context.Background()
	group, friend, conv, adv, business := newEmptyGroupListener(bg), newEmptyFriendshipListener(bg),
		newEmptyConversationListener(bg), newEmptyAdvancedMsgListener(bg), newEmptyCustomBusinessListener(bg)
	SetGroupListener(group)
	SetFriendListener(friend)
	SetConversationListener(conv)
	SetAdvancedMsgListener(adv)
	SetCustomBusinessListener(business)
	SetMessageKvInfoListener(nopKvListener{})
	first, second := markedUserListener{ch: make(chan string, 9)}, markedUserListener{ch: make(chan string, 9)}
	SetUserListener(first)
	u.userOnlineStatusChange(map[string][]int32{"bob": {1}})
	SetUserListener(second)
	u.cancel()
	u.initResources() // what a logout does
	u.userOnlineStatusChange(map[string][]int32{"bob": {}})

	var st struct {
		UserID string `json:"userID"`
		Status int    `json:"status"`
	}
	for i, l := range []markedUserListener{first, second} {
		equal(t, "events", len(l.ch), 1)
		if err := json.Unmarshal([]byte(<-l.ch), &st); err != nil {
			t.Fatal(err)
		}
		equal(t, "user, status", []any{st.UserID, st.Status}, []any{"bob", 1 - i})
	}
	equal(t, "listeners", []any{u.GroupListener(), u.FriendshipListener(), u.ConversationListener(), u.AdvancedMsgListener(), u.BusinessListener(), u.MsgKvListener()},
		[]any{group, friend, conv, adv, business, nopKvListener{}})
	if u.SignalingListener() != nil {
		t.Fatal("no signaling listener was set")
	}
	listenerCall("not a function", group) // ignored
}

type nopKvListener struct{}

func (nopKvListener) OnMessageKvInfoChanged(string) {}

func TestListeners_NilRestoresTheDefault(t *testing.T) {
	u := useContext(t, LogoutStatus)
	bg := context.Background()
	custom := markedUserListener{ch: make(chan string, 9)}
	SetUserListener(custom)
	SetMessageKvInfoListener(nopKvListener{})
	SetGroupListener(nil)
	SetFriendListener(nil)
	SetConversationListener(nil)
	SetAdvancedMsgListener(nil)
	SetCustomBusinessListener(nil)
	SetUserListener(nil)
	SetMessageKvInfoListener(nil)
	u.userOnlineStatusChange(map[string][]int32{"bob": {1}}) // must not reach a missing listener
	equal(t, "events of the removed listener", len(custom.ch), 0)
	for i, pair := range [][2]any{
		{u.GroupListener(), newEmptyGroupListener(bg)}, {u.FriendshipListener(), newEmptyFriendshipListener(bg)},
		{u.ConversationListener(), newEmptyConversationListener(bg)}, {u.AdvancedMsgListener(), newEmptyAdvancedMsgListener(bg)},
		{u.BusinessListener(), newEmptyCustomBusinessListener(bg)}, {u.UserListener(), newEmptyUserListener(bg)},
	} {
		equal(t, fmt.Sprintf("type of listener %d", i), fmt.Sprintf("%T", pair[0]), fmt.Sprintf("%T", pair[1]))
	}
	if u.MsgKvListener() != nil {
		t.Fatal("this listener has no default")
	}
}

func TestSendMessage_BeforeLoginIsAnError(t *testing.T) {
	for _, status := range []int{LogoutStatus, Logging} {
		useContext(t, status)
		for _, send := range []func(open_im_sdk_callback.SendMsgCallBack, string, string, string, string, string, bool){SendMessage, SendMessageNotOss} {
			cb := newResult()
			send(cb, "op", `{"clientMsgID":"c1","contentType":101,"textElem":{"content":"hi"}}`, "bob", "", `{}`, false)
			equal(t, "code", cb.wait(t).code, sdkerrs.SDKNotLoginError)
		}
	}
}
