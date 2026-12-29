package conversation_msg

import (
	"context"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/constant"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/sdkerrs"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/utils"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
)

// cmsgFile writes a file and returns its full path.
func cmsgFile(t testing.TB, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func cmsgPNG(t testing.TB, dir, name string, w, h int) string {
	t.Helper()
	p := filepath.Join(dir, name)
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := png.Encode(f, image.NewRGBA(image.Rect(0, 0, w, h))); err != nil {
		t.Fatal(err)
	}
	return p
}

// cmsgCheckBasic verifies the fields every created message must carry.
func cmsgCheckBasic(t *testing.T, m *sdk_struct.MsgStruct, contentType int32) {
	t.Helper()
	cmsgEq(t, "contentType", m.ContentType, contentType)
	cmsgEq(t, "sendID", m.SendID, cmsgSelf)
	cmsgEq(t, "nickname", m.SenderNickname, "Self")
	cmsgEq(t, "faceURL", m.SenderFaceURL, "self.png")
	cmsgEq(t, "platform", m.SenderPlatformID, cmsgPlatform)
	cmsgEq(t, "msgFrom", m.MsgFrom, int32(constant.UserMsgType))
	cmsgEq(t, "isRead", m.IsRead, false)
	cmsgEq(t, "seq", m.Seq, int64(0))
	if m.ClientMsgID == "" || m.CreateTime == 0 || m.SendTime != m.CreateTime {
		t.Errorf("id %q, createTime %d, sendTime %d", m.ClientMsgID, m.CreateTime, m.SendTime)
	}
}

func TestCreateMessage_FieldsOfTypesWithoutFiles(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	entities := []*sdk_struct.MessageEntity{{Type: "url", Offset: 1, Length: 2, Url: "http://x"}}
	quoted := &sdk_struct.MsgStruct{ClientMsgID: "q1", ContentType: constant.Text, TextElem: &sdk_struct.TextElem{Content: "old"}}
	pic := sdk_struct.PictureBaseInfo{UUID: "p", Url: "http://p", Size: 9}
	tests := []struct {
		name        string
		contentType int32
		create      func(ctx context.Context) (*sdk_struct.MsgStruct, error)
		want        any
		got         func(*sdk_struct.MsgStruct) any
	}{
		{"text", constant.Text, func(ctx context.Context) (*sdk_struct.MsgStruct, error) { return e.c.CreateTextMessage(ctx, "hi") },
			&sdk_struct.TextElem{Content: "hi"}, func(m *sdk_struct.MsgStruct) any { return m.TextElem }},
		{"empty text", constant.Text, func(ctx context.Context) (*sdk_struct.MsgStruct, error) { return e.c.CreateTextMessage(ctx, "") },
			&sdk_struct.TextElem{}, func(m *sdk_struct.MsgStruct) any { return m.TextElem }},
		{"advanced text", constant.AdvancedText, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateAdvancedTextMessage(ctx, "hi", entities)
		}, &sdk_struct.AdvancedTextElem{Text: "hi", MessageEntityList: entities}, func(m *sdk_struct.MsgStruct) any { return m.AdvancedTextElem }},
		{"location", constant.Location, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateLocationMessage(ctx, "here", -180, 90)
		}, &sdk_struct.LocationElem{Description: "here", Longitude: -180, Latitude: 90}, func(m *sdk_struct.MsgStruct) any { return m.LocationElem }},
		{"custom", constant.Custom, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateCustomMessage(ctx, "d", "e", "desc")
		}, &sdk_struct.CustomElem{Data: "d", Extension: "e", Description: "desc"}, func(m *sdk_struct.MsgStruct) any { return m.CustomElem }},
		{"quote", constant.Quote, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateQuoteMessage(ctx, "re", quoted)
		}, &sdk_struct.QuoteElem{Text: "re", QuoteMessage: quoted}, func(m *sdk_struct.MsgStruct) any { return m.QuoteElem }},
		{"advanced quote", constant.Quote, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateAdvancedQuoteMessage(ctx, "re", quoted, entities)
		}, &sdk_struct.QuoteElem{Text: "re", QuoteMessage: quoted, MessageEntityList: entities}, func(m *sdk_struct.MsgStruct) any { return m.QuoteElem }},
		{"card", constant.Card, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateCardMessage(ctx, &sdk_struct.CardElem{UserID: "u", Nickname: "n"})
		}, &sdk_struct.CardElem{UserID: "u", Nickname: "n"}, func(m *sdk_struct.MsgStruct) any { return m.CardElem }},
		{"merger", constant.Merger, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateMergerMessage(ctx, []*sdk_struct.MsgStruct{quoted}, "title", []string{"a: old"})
		}, &sdk_struct.MergeElem{Title: "title", AbstractList: []string{"a: old"}, MultiMessage: []*sdk_struct.MsgStruct{quoted}},
			func(m *sdk_struct.MsgStruct) any { return m.MergeElem }},
		{"face", constant.Face, func(ctx context.Context) (*sdk_struct.MsgStruct, error) { return e.c.CreateFaceMessage(ctx, 3, "f") },
			&sdk_struct.FaceElem{Index: 3, Data: "f"}, func(m *sdk_struct.MsgStruct) any { return m.FaceElem }},
		{"image by url", constant.Picture, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateImageMessageByURL(ctx, "src", pic, pic, pic)
		}, &sdk_struct.PictureElem{SourcePath: "src", SourcePicture: &pic, BigPicture: &pic, SnapshotPicture: &pic},
			func(m *sdk_struct.MsgStruct) any { return m.PictureElem }},
		{"sound by url", constant.Sound, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateSoundMessageByURL(ctx, &sdk_struct.SoundBaseInfo{UUID: "u", SoundPath: "p", SourceURL: "s", DataSize: 1, Duration: 2, SoundType: "t"})
		}, &sdk_struct.SoundElem{UUID: "u", SoundPath: "p", SourceURL: "s", DataSize: 1, Duration: 2, SoundType: "t"},
			func(m *sdk_struct.MsgStruct) any { return m.SoundElem }},
		{"video by url", constant.Video, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageByURL(ctx, sdk_struct.VideoBaseInfo{VideoPath: "p", VideoUUID: "u", VideoURL: "v", VideoType: "t", VideoSize: 1, Duration: 2,
				SnapshotPath: "sp", SnapshotUUID: "su", SnapshotSize: 3, SnapshotURL: "s", SnapshotWidth: 4, SnapshotHeight: 5, SnapshotType: "st"})
		}, &sdk_struct.VideoElem{VideoPath: "p", VideoUUID: "u", VideoURL: "v", VideoType: "t", VideoSize: 1, Duration: 2,
			SnapshotPath: "sp", SnapshotUUID: "su", SnapshotSize: 3, SnapshotURL: "s", SnapshotWidth: 4, SnapshotHeight: 5, SnapshotType: "st"},
			func(m *sdk_struct.MsgStruct) any { return m.VideoElem }},
		{"file by url", constant.File, func(ctx context.Context) (*sdk_struct.MsgStruct, error) {
			return e.c.CreateFileMessageByURL(ctx, sdk_struct.FileBaseInfo{FilePath: "p", UUID: "u", SourceURL: "s", FileName: "n", FileSize: 1, FileType: "t"})
		}, &sdk_struct.FileElem{FilePath: "p", UUID: "u", SourceURL: "s", FileName: "n", FileSize: 1, FileType: "t"},
			func(m *sdk_struct.MsgStruct) any { return m.FileElem }},
	}
	ids := map[string]bool{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := tt.create(e.ctx)
			if err != nil {
				t.Fatal(err)
			}
			cmsgCheckBasic(t, m, tt.contentType)
			cmsgEq(t, "status", m.Status, int32(constant.MsgStatusSending))
			cmsgEq(t, "elem", utils.StructToJsonString(tt.got(m)), utils.StructToJsonString(tt.want))
			if ids[m.ClientMsgID] {
				t.Errorf("client message ID %s was used twice", m.ClientMsgID)
			}
			ids[m.ClientMsgID] = true
		})
	}
}

func TestCreateTextAtMessage_Limits(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	users := strings.Split(strings.Repeat("u,", 10)+"u", ",")
	info := []*sdk_struct.AtInfo{{AtUserID: "u", GroupNickname: "n"}}
	tests := []struct {
		name string
		text string
		at   []string
		ok   bool
		code int
	}{
		{"ten users", "hi", users[:10], true, 0},
		{"no users", "hi", nil, true, 0},
		{"everyone", "hi", []string{constant.AtAllString}, true, 0},
		{"eleven users", "hi", users, false, sdkerrs.ArgsError},
		{"empty text", "", users[:1], false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := e.c.CreateTextAtMessage(e.ctx, tt.text, tt.at, info, nil)
			if !tt.ok {
				if err == nil || m != nil {
					t.Fatalf("got %v, %v, want an error", m, err)
				}
				cmsgEq(t, "code", cmsgErrCode(err), tt.code)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cmsgCheckBasic(t, m, constant.AtText)
			cmsgEq(t, "at users", len(m.AtTextElem.AtUserList), len(tt.at))
			cmsgEq(t, "at info", m.AtTextElem.AtUsersInfo[0].GroupNickname, "n")
		})
	}
}

func TestCreateMessage_FromFiles(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	src := t.TempDir()
	// The same names exist inside the data directory for the variants that use relative paths.
	img, snd, vid, doc := cmsgPNG(t, src, "a.png", 7, 5), cmsgFile(t, src, "a.MP3", "sound"), cmsgFile(t, src, "a.mp4", "video!"), cmsgFile(t, src, "a.txt", "doc")
	cmsgPNG(t, e.dir, "b.png", 7, 5)
	cmsgFile(t, e.dir, "b.MP3", "sound")
	cmsgFile(t, e.dir, "b.mp4", "video!")
	cmsgFile(t, e.dir, "b.txt", "doc")
	copied := func(p string) string {
		b, err := os.ReadFile(utils.FileTmpPath(p, e.dir))
		if err != nil {
			t.Errorf("no temporary copy of %s: %v", p, err)
		}
		return string(b)
	}

	t.Run("image", func(t *testing.T) {
		full, err := e.c.CreateImageMessageFromFullPath(e.ctx, img)
		e.must(err)
		copied(img)
		rel, err := e.c.CreateImageMessage(e.ctx, "b.png")
		e.must(err)
		cmsgEq(t, "path", full.PictureElem.SourcePath, img)
		cmsgEq(t, "relative path", rel.PictureElem.SourcePath, e.dir+"b.png")
		for _, m := range []*sdk_struct.MsgStruct{full, rel} {
			cmsgCheckBasic(t, m, constant.Picture)
			p := m.PictureElem.SourcePicture
			if p.Width != 7 || p.Height != 5 || p.Type != "image/png" {
				t.Errorf("picture = %+v", p)
			}
		}
	})
	t.Run("sound", func(t *testing.T) {
		full, err := e.c.CreateSoundMessageFromFullPath(e.ctx, snd, 9)
		e.must(err)
		cmsgEq(t, "copy", copied(snd), "sound")
		rel, err := e.c.CreateSoundMessage(e.ctx, "b.MP3", 9)
		e.must(err)
		cmsgEq(t, "type", rel.SoundElem.SoundType, "audio/mp3")
		for _, m := range []*sdk_struct.MsgStruct{full, rel} {
			cmsgCheckBasic(t, m, constant.Sound)
			cmsgEq(t, "duration", m.SoundElem.Duration, int64(9))
			cmsgEq(t, "size", m.SoundElem.DataSize, int64(5))
		}
	})
	t.Run("sound without extension has no type", func(t *testing.T) {
		cmsgFile(t, e.dir, "noext", "x")
		m, err := e.c.CreateSoundMessage(e.ctx, "noext", 1)
		e.must(err)
		cmsgEq(t, "type", m.SoundElem.SoundType, "")
	})
	t.Run("video", func(t *testing.T) {
		full, err := e.c.CreateVideoMessageFromFullPath(e.ctx, vid, "video/mp4", 8, img)
		e.must(err)
		cmsgEq(t, "copy", copied(vid), "video!")
		rel, err := e.c.CreateVideoMessage(e.ctx, "b.mp4", "video/mp4", 8, "b.png")
		e.must(err)
		for _, m := range []*sdk_struct.MsgStruct{full, rel} {
			cmsgCheckBasic(t, m, constant.Video)
			v := m.VideoElem
			if v.VideoType != "video/mp4" || v.Duration != 8 || v.VideoSize != 6 || v.SnapshotWidth != 7 || v.SnapshotHeight != 5 || v.SnapshotSize == 0 {
				t.Errorf("video = %+v", v)
			}
		}
		none, err := e.c.CreateVideoMessage(e.ctx, "b.mp4", "video/mp4", 8, "")
		e.must(err)
		cmsgEq(t, "no snapshot", none.VideoElem.SnapshotPath, "")
	})
	t.Run("file", func(t *testing.T) {
		full, err := e.c.CreateFileMessageFromFullPath(e.ctx, doc, "report.txt")
		e.must(err)
		cmsgEq(t, "copy", copied(doc), "doc")
		rel, err := e.c.CreateFileMessage(e.ctx, "b.txt", "report.txt")
		e.must(err)
		for _, m := range []*sdk_struct.MsgStruct{full, rel} {
			cmsgCheckBasic(t, m, constant.File)
			cmsgEq(t, "name", m.FileElem.FileName, "report.txt")
			cmsgEq(t, "size", m.FileElem.FileSize, int64(3))
		}
	})
}

func TestCreateMessage_BadFilesAreRejected(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	src := t.TempDir()
	text, video := cmsgFile(t, src, "fake.png", "not an image"), cmsgFile(t, src, "v.mp4", "v")
	cmsgFile(t, e.dir, "fake.png", "not an image")
	cmsgFile(t, e.dir, "v.mp4", "v")
	missing := filepath.Join(src, "missing")
	tests := map[string]func() (*sdk_struct.MsgStruct, error){
		"missing image full path": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessageFromFullPath(e.ctx, missing) },
		"missing image":           func() (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessage(e.ctx, "missing") },
		"not an image full path":  func() (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessageFromFullPath(e.ctx, text) },
		"not an image":            func() (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessage(e.ctx, "fake.png") },
		"missing sound full path": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateSoundMessageFromFullPath(e.ctx, missing, 1) },
		"missing sound":           func() (*sdk_struct.MsgStruct, error) { return e.c.CreateSoundMessage(e.ctx, "missing", 1) },
		"missing file full path":  func() (*sdk_struct.MsgStruct, error) { return e.c.CreateFileMessageFromFullPath(e.ctx, missing, "n") },
		"missing file":            func() (*sdk_struct.MsgStruct, error) { return e.c.CreateFileMessage(e.ctx, "missing", "n") },
		"missing video full path": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageFromFullPath(e.ctx, missing, "t", 1, text)
		},
		"missing video": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateVideoMessage(e.ctx, "missing", "t", 1, "") },
		"missing snapshot full": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageFromFullPath(e.ctx, video, "t", 1, missing)
		},
		"bad snapshot full path": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageFromFullPath(e.ctx, video, "t", 1, text)
		},
		"bad snapshot": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessage(e.ctx, "v.mp4", "t", 1, "fake.png")
		},
		"missing snapshot in data": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessage(e.ctx, "v.mp4", "t", 1, "missing")
		},
	}
	for name, create := range tests {
		t.Run(name, func(t *testing.T) {
			if m, err := create(); err == nil || m != nil {
				t.Errorf("got %v, %v, want an error", m, err)
			}
		})
	}
}

func TestCreateForwardMessage(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for _, status := range []int32{0, constant.MsgStatusSending, constant.MsgStatusSendFailed, constant.MsgStatusHasDeleted} {
		if m, err := e.c.CreateForwardMessage(e.ctx, &sdk_struct.MsgStruct{Status: status}); err == nil || m != nil {
			t.Errorf("status %d: got %v, %v, want an error", status, m, err)
		}
	}
	src := &sdk_struct.MsgStruct{ClientMsgID: "old", SendID: cmsgPeer, Seq: 9, Status: constant.MsgStatusSendSuccess,
		ContentType: constant.Text, TextElem: &sdk_struct.TextElem{Content: "x"}, SenderNickname: "Peer"}
	m, err := e.c.CreateForwardMessage(e.ctx, src)
	e.must(err)
	cmsgCheckBasic(t, m, constant.Text)
	cmsgEq(t, "status", m.Status, int32(constant.MsgStatusSendSuccess))
	cmsgEq(t, "text", m.TextElem.Content, "x")
	if m.ClientMsgID == "old" {
		t.Error("the forwarded message kept the old client message ID")
	}
}

func TestCreateMessage_FailsWithoutLoginUserInfo(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	cmsgPNG(t, e.dir, "b.png", 1, 1)
	cmsgFile(t, e.dir, "b.txt", "x")
	img, doc := e.dir+"b.png", e.dir+"b.txt"
	// The login user is neither stored locally nor known to the server.
	e.c.SetLoginUserID("nobody")
	msg := &sdk_struct.MsgStruct{Status: constant.MsgStatusSendSuccess}
	tests := map[string]func() (*sdk_struct.MsgStruct, error){
		"text":            func() (*sdk_struct.MsgStruct, error) { return e.c.CreateTextMessage(e.ctx, "x") },
		"advanced text":   func() (*sdk_struct.MsgStruct, error) { return e.c.CreateAdvancedTextMessage(e.ctx, "x", nil) },
		"at text":         func() (*sdk_struct.MsgStruct, error) { return e.c.CreateTextAtMessage(e.ctx, "x", nil, nil, nil) },
		"location":        func() (*sdk_struct.MsgStruct, error) { return e.c.CreateLocationMessage(e.ctx, "x", 0, 0) },
		"custom":          func() (*sdk_struct.MsgStruct, error) { return e.c.CreateCustomMessage(e.ctx, "x", "", "") },
		"quote":           func() (*sdk_struct.MsgStruct, error) { return e.c.CreateQuoteMessage(e.ctx, "x", msg) },
		"advanced quote":  func() (*sdk_struct.MsgStruct, error) { return e.c.CreateAdvancedQuoteMessage(e.ctx, "x", msg, nil) },
		"card":            func() (*sdk_struct.MsgStruct, error) { return e.c.CreateCardMessage(e.ctx, nil) },
		"merger":          func() (*sdk_struct.MsgStruct, error) { return e.c.CreateMergerMessage(e.ctx, nil, "x", nil) },
		"face":            func() (*sdk_struct.MsgStruct, error) { return e.c.CreateFaceMessage(e.ctx, 0, "") },
		"forward":         func() (*sdk_struct.MsgStruct, error) { return e.c.CreateForwardMessage(e.ctx, msg) },
		"image full path": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessageFromFullPath(e.ctx, img) },
		"image":           func() (*sdk_struct.MsgStruct, error) { return e.c.CreateImageMessage(e.ctx, "b.png") },
		"image by url": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateImageMessageByURL(e.ctx, "", sdk_struct.PictureBaseInfo{}, sdk_struct.PictureBaseInfo{}, sdk_struct.PictureBaseInfo{})
		},
		"sound full path": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateSoundMessageFromFullPath(e.ctx, doc, 1) },
		"sound":           func() (*sdk_struct.MsgStruct, error) { return e.c.CreateSoundMessage(e.ctx, "b.txt", 1) },
		"sound by url": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateSoundMessageByURL(e.ctx, &sdk_struct.SoundBaseInfo{})
		},
		"video full path": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageFromFullPath(e.ctx, doc, "", 1, img)
		},
		"video": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateVideoMessage(e.ctx, "b.txt", "", 1, "") },
		"video by url": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateVideoMessageByURL(e.ctx, sdk_struct.VideoBaseInfo{})
		},
		"file full path": func() (*sdk_struct.MsgStruct, error) { return e.c.CreateFileMessageFromFullPath(e.ctx, doc, "") },
		"file":           func() (*sdk_struct.MsgStruct, error) { return e.c.CreateFileMessage(e.ctx, "b.txt", "") },
		"file by url": func() (*sdk_struct.MsgStruct, error) {
			return e.c.CreateFileMessageByURL(e.ctx, sdk_struct.FileBaseInfo{})
		},
	}
	for name, create := range tests {
		t.Run(name, func(t *testing.T) {
			m, err := create()
			if err == nil || m != nil {
				t.Fatalf("got %v, %v, want an error", m, err)
			}
		})
	}
}

func TestCreateQuote_QuotedQuoteBecomesText(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	quote := func() *sdk_struct.MsgStruct {
		return &sdk_struct.MsgStruct{ClientMsgID: "q", ContentType: constant.Quote, QuoteElem: &sdk_struct.QuoteElem{Text: "middle",
			QuoteMessage: &sdk_struct.MsgStruct{ClientMsgID: "oldest"}}}
	}
	for name, create := range cmsgQuoteCreators(e) {
		t.Run(name, func(t *testing.T) {
			got := create(quote())
			cmsgEq(t, "type", got.ContentType, int32(constant.Text))
			cmsgEq(t, "text", got.TextElem.Content, "middle")
		})
	}
}

// cmsgQuoteCreators returns, for each way of quoting, the quoted message as embedded in the new one.
func cmsgQuoteCreators(e *cmsgEnv) map[string]func(qs *sdk_struct.MsgStruct) *sdk_struct.MsgStruct {
	return map[string]func(qs *sdk_struct.MsgStruct) *sdk_struct.MsgStruct{
		"quote": func(qs *sdk_struct.MsgStruct) *sdk_struct.MsgStruct {
			m, err := e.c.CreateQuoteMessage(e.ctx, "new", qs)
			e.must(err)
			return m.QuoteElem.QuoteMessage
		},
		"advanced quote": func(qs *sdk_struct.MsgStruct) *sdk_struct.MsgStruct {
			m, err := e.c.CreateAdvancedQuoteMessage(e.ctx, "new", qs, nil)
			e.must(err)
			return m.QuoteElem.QuoteMessage
		},
		"at text": func(qs *sdk_struct.MsgStruct) *sdk_struct.MsgStruct {
			m, err := e.c.CreateTextAtMessage(e.ctx, "new", []string{"u"}, nil, qs)
			e.must(err)
			return m.AtTextElem.QuoteMessage
		},
	}
}

// KNOWN ISSUE, current behavior. Quoting a quote should drop the inner quotation, as the
// "Avoid nested references" comment says. The inner element stays, so every level is sent again.
func TestKnownIssue_QuotingAQuoteKeepsTheNestedMessage(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	for name, create := range cmsgQuoteCreators(e) {
		t.Run(name, func(t *testing.T) {
			got := create(&sdk_struct.MsgStruct{ContentType: constant.Quote, QuoteElem: &sdk_struct.QuoteElem{Text: "middle",
				QuoteMessage: &sdk_struct.MsgStruct{ClientMsgID: "oldest"}}})
			if got.QuoteElem == nil || got.QuoteElem.QuoteMessage.ClientMsgID != "oldest" {
				t.Errorf("nested quote is gone, the issue looks fixed: %+v", got.QuoteElem)
			}
		})
	}
}

// KNOWN ISSUE, current behavior. A quotation without a message should be rejected with an error.
// Creating it panics instead.
func TestKnownIssue_NilQuotedMessagePanics(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	cmsgWantPanic(t, func() { _, _ = e.c.CreateQuoteMessage(e.ctx, "x", nil) })
	cmsgWantPanic(t, func() { _, _ = e.c.CreateAdvancedQuoteMessage(e.ctx, "x", nil, nil) })
	cmsgWantPanic(t, func() { _, _ = e.c.CreateForwardMessage(e.ctx, nil) })
}

func cmsgWantPanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("no panic, the issue looks fixed")
		}
	}()
	f()
}

// KNOWN ISSUE, current behavior. The snapshot is optional, the code below the copy step handles an
// empty path. Copying the empty path fails first, so a video without a snapshot cannot be created.
func TestKnownIssue_VideoFromFullPathNeedsSnapshot(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	video := cmsgFile(t, t.TempDir(), "v.mp4", "v")
	if m, err := e.c.CreateVideoMessageFromFullPath(e.ctx, video, "video/mp4", 1, ""); err == nil {
		t.Errorf("got %v, the issue looks fixed", m)
	}
}

// KNOWN ISSUE, current behavior. SoundType is a media type such as "audio/mp3", which
// CreateSoundMessage produces. The full path variant returns the bare extension with its original
// case, and the upload then uses it as the content type.
func TestKnownIssue_SoundTypeFromFullPathIsNotAMediaType(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	m, err := e.c.CreateSoundMessageFromFullPath(e.ctx, cmsgFile(t, t.TempDir(), "a.MP3", "x"), 1)
	e.must(err)
	cmsgEq(t, "type", m.SoundElem.SoundType, "MP3")
}

// KNOWN ISSUE, current behavior. The picture size is read from the file but not copied into the
// message, so receivers see 0 and the sender cannot tell large pictures from small ones.
func TestKnownIssue_PictureSizeIsZero(t *testing.T) {
	t.Parallel()
	e := newCmsgEnv(t)
	m, err := e.c.CreateImageMessageFromFullPath(e.ctx, cmsgPNG(t, t.TempDir(), "a.png", 3, 3))
	e.must(err)
	cmsgPNG(t, e.dir, "b.png", 3, 3)
	rel, err := e.c.CreateImageMessage(e.ctx, "b.png")
	e.must(err)
	cmsgEq(t, "size", m.PictureElem.SourcePicture.Size, int64(0))
	cmsgEq(t, "relative size", rel.PictureElem.SourcePicture.Size, int64(0))
	cmsgEq(t, "estimated size", estimateMediaSize(m), int64(0))
}
