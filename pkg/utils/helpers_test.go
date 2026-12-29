package utils

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
)

func TestUtils_ConversationID(t *testing.T) {
	msg := func(session int32, send, recv, group string) *sdk_struct.MsgStruct {
		return &sdk_struct.MsgStruct{SessionType: session, SendID: send, RecvID: recv, GroupID: group}
	}
	for _, tc := range []struct {
		msg  *sdk_struct.MsgStruct
		want string
	}{
		{msg(constant.SingleChatType, "b", "a", ""), "si_a_b"}, {msg(constant.SingleChatType, "a", "b", ""), "si_a_b"},
		{msg(constant.SingleChatType, "a", "a", ""), "si_a_a"}, {msg(constant.WriteGroupChatType, "a", "", "g"), "g_g"},
		{msg(constant.ReadGroupChatType, "a", "", "g"), "sg_g"}, {msg(constant.NotificationChatType, "u", "admin", ""), "sn_admin_u"},
		{msg(99, "a", "b", "g"), ""},
	} {
		if got := GetConversationIDByMsg(tc.msg); got != tc.want {
			t.Errorf("session %d: %q, want %q", tc.msg.SessionType, got, tc.want)
		}
	}
	if GetConversationIDByGroupID("g") != "sg_g" || GetTableName("sg_g") != "chat_logs_sg_g" || GetConversationTableName("sg_g") != "chat_logs_sg_g" {
		t.Error("unexpected conversation ID or table name")
	}
	if GetErrTableName("sg_g") == GetTableName("sg_g") {
		t.Error("the error table must differ from the message table")
	}
}

func TestUtils_KMPContainsIgnoringCase(t *testing.T) {
	for _, tc := range []struct {
		main, sub string
		want      bool
	}{
		{"Hello World", "WORLD", true}, {"abc", "", true}, {"", "", true}, {"", "a", false}, {"abc", "abcd", false}, {"aabaabaaf", "aabaaf", true},
		{"abab", "abb", false}, {"你好世界", "世界", true}, {"你好", "世", false}, {"a.b", "a_b", false},
	} {
		if KMP(tc.main, tc.sub) != tc.want {
			t.Errorf("KMP(%q, %q) = %v", tc.main, tc.sub, !tc.want)
		}
	}
}

func TestUtils_ListsAndOptions(t *testing.T) {
	if !IsContain("a", []string{"b", "a"}) || IsContain("a", nil) || !IsContainInt(1, []int{1}) || IsContainInt(1, []int{2}) {
		t.Error("contains")
	}
	if got := TrimStringList([]string{"a", "", "  ", " b "}); !reflect.DeepEqual(got, []string{"a", " b "}) {
		t.Errorf("trimmed = %q", got)
	}
	if got := DifferenceSubset([]int64{1, 2, 2, 3}, []int64{3, 4}); !reflect.DeepEqual(got, []int64{1, 2, 2}) {
		t.Errorf("difference = %v", got)
	}
	if got := DifferenceSubset(nil, []int64{1}); got == nil || len(got) != 0 {
		t.Errorf("empty difference = %#v", got)
	}
	options := map[string]bool{"off": false}
	SetSwitchFromOptions(options, "on", true)
	for key, want := range map[string]bool{"on": true, "off": false, "missing": true} {
		if GetSwitchFromOptions(options, key) != want {
			t.Errorf("switch %s = %v", key, !want)
		}
	}
	if !GetSwitchFromOptions(nil, "x") {
		t.Error("a missing option map means on")
	}
	for _, tc := range [][3]int32{{0, 20, 1}, {19, 20, 1}, {20, 20, 2}, {41, 20, 3}, {5, 0, 1}, {5, -1, 1}, {-7, 20, 1}} {
		if got := GetPageNumber(tc[0], tc[1]); got != tc[2] {
			t.Errorf("GetPageNumber(%d, %d) = %d, want %d", tc[0], tc[1], got, tc[2])
		}
	}
}

func TestUtils_JSON(t *testing.T) {
	type item struct {
		A int `json:"a"`
	}
	if StructToJsonString(item{1}) != `{"a":1}` || StructToJsonStringDefault([]int(nil)) != "[]" || StructToJsonStringDefault([]int{}) != "[]" ||
		StructToJsonStringDefault([]int{1}) != "[1]" || StructToJsonStringDefault(item{2}) != `{"a":2}` {
		t.Error("unexpected JSON")
	}
	var got item
	if err := JsonStringToStruct(`{"a":3}`, &got); err != nil || got.A != 3 {
		t.Errorf("parsed %+v, error %v", got, err)
	}
	for _, bad := range []string{"", "{", `{"a":"x"}`} {
		if err := JsonStringToStruct(bad, &got); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	got = item{}
	if err := UnmarshalNotificationElem([]byte(`{"detail":"{\"a\":4}"}`), &got); err != nil || got.A != 4 {
		t.Errorf("notification %+v, error %v", got, err)
	}
	for _, bad := range []string{"", `{"detail":""}`, `{"detail":"x"}`} {
		if err := UnmarshalNotificationElem([]byte(bad), &got); err == nil {
			t.Errorf("notification %q accepted", bad)
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("a value that cannot be encoded is expected to panic")
		}
	}()
	StructToJsonString(make(chan int))
}

func TestUtils_StringsAndTime(t *testing.T) {
	if FirstLower("") != "" || FirstLower("ABc") != "aBc" || Md5("abc") != "900150983cd24fb0d6963f7d28e17f72" {
		t.Error("FirstLower or Md5")
	}
	if GetSelfFuncName() != "TestUtils_StringsAndTime" || CleanUpfuncName("a/b.C.D") != "D" || CleanUpfuncName("plain") != "" {
		t.Error("function names")
	}
	if IntToString(-5) != "-5" || Int64ToString(1<<40) != "1099511627776" || !UnixSecondToTime(5).Equal(time.Unix(5, 0)) {
		t.Error("conversions")
	}
	if got := TimeToString(time.Date(2026, 1, 2, 23, 0, 0, 0, time.UTC)); got != "2026-01-02" {
		t.Errorf("date = %s", got)
	}
	if d := time.Now().UnixMilli() - GetCurrentTimestampByMill(); d < -1000 || d > 1000 {
		t.Errorf("milliseconds differ by %d", d)
	}
	if err := Wrap(os.ErrNotExist, "open"); err == nil || !strings.Contains(err.Error(), "open") || Wrap(nil, "open") != nil {
		t.Errorf("wrapped = %v", err)
	}
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := GetMsgID("u")
		if len(id) != 32 || seen[id] {
			t.Fatalf("message ID %q is not unique", id)
		}
		seen[id] = true
	}
	if OperationIDGenerator() == "" {
		t.Error("empty operation ID")
	}
}

func TestUtils_Files(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "a.txt"), filepath.Join(dir, "b.txt")
	if err := os.WriteFile(src, []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if n, err := CopyFile(src, dst); err != nil || n != 7 {
		t.Fatalf("copied %d, error %v", n, err)
	}
	if got, _ := os.ReadFile(dst); string(got) != "content" {
		t.Errorf("copy = %q", got)
	}
	if _, err := CopyFile(filepath.Join(dir, "none"), dst); !os.IsNotExist(err) {
		t.Errorf("missing source: %v", err)
	}
	if _, err := CopyFile(src, filepath.Join(dir, "none", "x")); !os.IsNotExist(err) {
		t.Errorf("missing directory: %v", err)
	}
	if !FileExist(src) || !FileExist(dir) || FileExist(filepath.Join(dir, "none")) {
		t.Error("FileExist")
	}
	if got := FileTmpPath("/x/abc.png", "/db/"); got != "/db/"+Md5("/x/abc.png")+".png" {
		t.Errorf("temporary path = %s", got)
	}
}

// KNOWN ISSUE, current behavior. CopyFile does not truncate an existing target. The temporary copy of a media file has a fixed
// name per source path, so sending an edited, shorter file from the same path sends the new bytes plus the old tail.
// Right behavior: the target equals the source.
func TestKnownIssue_UtilsCopyFileKeepsTailOfLongerTarget(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	for _, content := range []string{"long old content", "new"} {
		if err := os.WriteFile(src, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := CopyFile(src, dst); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := os.ReadFile(dst); string(got) != "newg old content" {
		t.Errorf("copy = %q; if it is %q the issue is fixed", got, "new")
	}
}

func TestUtils_LockPool(t *testing.T) {
	const workers, limit = 40, 3
	lp := NewLockPool(limit)
	var total, most atomic.Int32
	perKey := make([]int, 5) // guarded only by the key lock, the race detector checks it
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := i % len(perKey)
			lp.Lock(fmt.Sprint(key))
			defer lp.Unlock(fmt.Sprint(key))
			now := total.Add(1)
			for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
			}
			perKey[key]++
			time.Sleep(100 * time.Microsecond)
			total.Add(-1)
		}()
	}
	wg.Wait()
	for key, n := range perKey {
		if n != workers/len(perKey) {
			t.Errorf("key %d ran %d times", key, n)
		}
	}
	if most.Load() > limit || len(lp.locks) != 0 {
		t.Errorf("at most %d held at once, %d left", most.Load(), len(lp.locks))
	}
	lp.Unlock("never locked")
	lp.Lock("x")
	entered := make(chan struct{})
	go func() { lp.Lock("x"); close(entered); lp.Unlock("x") }()
	select {
	case <-entered:
		t.Fatal("the same key was locked twice")
	case <-time.After(20 * time.Millisecond):
	}
	lp.Unlock("x")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting caller was not woken")
	}
}
