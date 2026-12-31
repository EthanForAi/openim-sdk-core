package sdk_struct

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func structJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// The JSON goes to the apps through the callbacks, so names and missing values matter.
func TestEmptyMessageJSON(t *testing.T) {
	want := `{"createTime":0,"sendTime":0,"sessionType":0,"msgFrom":0,"contentType":0,"senderPlatformID":0,"seq":0,"isRead":false,"status":0}`
	if got := structJSON(t, MsgStruct{}); got != want {
		t.Errorf("empty message = %s", got)
	}
	attached := structJSON(t, AttachedInfoElem{})
	for _, key := range []string{`"groupHasReadInfo":{"hasReadCount":0,"groupMemberCount":0}`, `"isPrivateChat":false`, `"burnDuration":0`} {
		if !strings.Contains(attached, key) {
			t.Errorf("%s is missing in %s", key, attached)
		}
	}
}

func TestMessageJSONRoundTrip(t *testing.T) {
	quoted := &MsgStruct{ClientMsgID: "q", TextElem: &TextElem{Content: "引用 \"<>&\""}}
	msg := &MsgStruct{ClientMsgID: "c", ServerMsgID: "s", CreateTime: 1, SendTime: 2, SessionType: 3, SendID: "a", RecvID: "b", MsgFrom: 100, ContentType: 101,
		SenderPlatformID: 5, SenderNickname: "n", SenderFaceURL: "f", GroupID: "g", Content: "{}", Seq: 1 << 40, IsRead: true, Status: 2, AttachedInfo: "ai", Ex: "ex", LocalEx: "lex",
		CardElem: &CardElem{UserID: "u", Nickname: "n", FaceURL: "f", Ex: "e"}, PictureElem: &PictureElem{SourcePath: "p", SourcePicture: &PictureBaseInfo{UUID: "u", Size: 1, Width: 2, Height: 3, Url: "x"}},
		SoundElem: &SoundElem{UUID: "u", DataSize: 1, Duration: 2}, VideoElem: &VideoElem{VideoURL: "v", SnapshotWidth: 4}, FileElem: &FileElem{FileName: "f", FileSize: 1},
		MergeElem: &MergeElem{Title: "t", AbstractList: []string{"a"}, MultiMessage: []*MsgStruct{quoted}}, AtTextElem: &AtTextElem{Text: "@", AtUserList: []string{"u"}, AtUsersInfo: []*AtInfo{{AtUserID: "u", GroupNickname: "n"}}, IsAtSelf: true},
		FaceElem: &FaceElem{Index: -1, Data: "d"}, LocationElem: &LocationElem{Longitude: -120.5, Latitude: 30.25}, CustomElem: &CustomElem{Data: "d"}, QuoteElem: &QuoteElem{Text: "t", QuoteMessage: quoted},
		StreamElem: &StreamElem{Type: "t", Packets: []string{"p"}, End: true}, MarkdownTextElem: &MarkdownTextElem{Content: "# h"},
		AttachedInfoElem: &AttachedInfoElem{IsPrivateChat: true, BurnDuration: 30, Progress: &UploadProgress{Total: 9, UploadID: "u"}, LastModified: &LastModified{UserID: "u", ModifiedCount: 2}}}
	var got MsgStruct
	if err := json.Unmarshal([]byte(structJSON(t, msg)), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&got, msg) {
		t.Errorf("round trip changed the message:\n%s\n%s", structJSON(t, got), structJSON(t, msg))
	}
}

func TestConfigJSONNames(t *testing.T) {
	var c IMConfig
	in := `{"systemType":"s","platformID":2,"apiAddr":"a","wsAddr":"w","dataDir":"d","logLevel":6,"isLogStandardOutput":true,"logFilePath":"l","logRemainCount":3,"stopGoroutineOnBackground":true,"proxyURL":"p"}`
	if err := json.Unmarshal([]byte(in), &c); err != nil {
		t.Fatal(err)
	}
	if got := structJSON(t, c); got != in {
		t.Errorf("config = %s", got)
	}
}

func TestNewMsgListSortsBySendTime(t *testing.T) {
	list := NewMsgList{{ClientMsgID: "c", SendTime: 3}, {ClientMsgID: "a", SendTime: 1}, {ClientMsgID: "b1", SendTime: 2}, {ClientMsgID: "b2", SendTime: 2}}
	sort.Stable(list)
	var ids []string
	for _, m := range list {
		ids = append(ids, m.ClientMsgID)
	}
	if fmt.Sprint(ids) != "[a b1 b2 c]" {
		t.Errorf("order = %v", ids)
	}
	sort.Sort(NewMsgList(nil))
}
