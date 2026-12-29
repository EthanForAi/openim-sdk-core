package third

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/internal/third/file"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/tools/errs"
)

// thirdServer answers the object and third APIs and keeps what was sent.
type thirdServer struct {
	server *httptest.Server
	bodies map[string][]byte
	fail   string // path that answers with an error code
}

func newThirdClient(t *testing.T, dir string) (*Third, *thirdServer, context.Context) {
	t.Helper()
	s := &thirdServer{bodies: map[string][]byte{}}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		s.bodies[r.URL.Path] = body
		if r.URL.Path == s.fail {
			fmt.Fprint(w, `{"errCode":1001,"errMsg":"refused"}`)
			return
		}
		data := `{}`
		switch r.URL.Path {
		case "/object/part_limit":
			data = `{"minPartSize":1048576,"maxPartSize":1048576,"maxNumSize":100}`
		case "/object/initiate_multipart_upload":
			data = fmt.Sprintf(`{"upload":{"uploadID":"logs","partSize":1048576,"sign":{"url":%q,"parts":[{"partNumber":1}]}}}`, s.server.URL+"/put")
		case "/object/complete_multipart_upload":
			data = `{"url":"https://example.com/logs.zip"}`
		}
		fmt.Fprintf(w, `{"errCode":0,"data":%s}`, data)
	}))
	t.Cleanup(s.server.Close)
	uploader := file.NewFile()
	uploader.SetLoginUserID("user")
	c := NewThird(uploader)
	c.SetLogFilePath(dir)
	c.SetLoginUserID("user")
	c.SetPlatform(2)
	c.SetAppFramework("Flutter")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	ctx = ccontext.WithInfo(ctx, &ccontext.GlobalConfig{UserID: "user", IMConfig: &sdk_struct.IMConfig{ApiAddr: s.server.URL}})
	return c, s, ccontext.WithOperationID(ctx, "third-test")
}

func (s *thirdServer) sent(t *testing.T, path string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(s.bodies[path], &m); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return m
}

func (s *thirdServer) zipped(t *testing.T) map[string]string {
	t.Helper()
	body := s.bodies["/put"]
	r, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, f := range r.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		out[f.Name] = string(data)
	}
	return out
}

func thirdWrite(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestThird_PushTokenAndBadge(t *testing.T) {
	c, s, ctx := newThirdClient(t, t.TempDir())
	if err := c.UpdateFcmToken(ctx, "device", 99); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"platformID": 2.0, "fcmToken": "device", "account": "user", "expireTime": 99.0}
	if got := s.sent(t, "/third/fcm_update_token"); !reflect.DeepEqual(got, want) {
		t.Errorf("token request = %v", got)
	}
	for _, count := range []int32{7, 0} {
		if err := c.SetAppBadge(ctx, count); err != nil {
			t.Fatal(err)
		}
		got := s.sent(t, "/third/set_app_badge")
		if n, _ := got["appUnreadCount"].(float64); got["userID"] != "user" || int32(n) != count {
			t.Errorf("badge request = %v, want %d", got, count)
		}
	}
	for path, call := range map[string]func() error{
		"/third/fcm_update_token": func() error { return c.UpdateFcmToken(ctx, "device", 99) },
		"/third/set_app_badge":    func() error { return c.SetAppBadge(ctx, 1) },
	} {
		s.fail = path
		var code errs.CodeError
		if err := call(); !errors.As(err, &code) || code.Code() != 1001 {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestUploadLogs_AllFilesReportAndProgress(t *testing.T) {
	dir := t.TempDir()
	thirdWrite(t, dir, map[string]string{
		"open-im-sdk-core.2026-01-01": "first", "open-im-sdk-core.2026-01-02": "second", "other.2026-01-01": "x",
		"open-im-sdk-core.2026-01-01.zip": "x", "open-im-sdk-core.2026-13-01": "x", "chat.db": "x"})
	if err := os.Mkdir(filepath.Join(dir, "open-im-sdk-core.2026-01-03"), 0o700); err != nil {
		t.Fatal(err)
	}
	c, s, ctx := newThirdClient(t, dir)
	p := &thirdProgress{}
	if err := c.UploadLogs(ctx, 0, "", "note", p); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"open-im-sdk-core.2026-01-01": "first", "open-im-sdk-core.2026-01-02": "second"}
	if got := s.zipped(t); !reflect.DeepEqual(got, want) {
		t.Errorf("zip = %v, want %v", got, want)
	}
	initiate := s.sent(t, "/object/initiate_multipart_upload")
	name, _ := initiate["name"].(string)
	if !strings.HasPrefix(name, "user/sdk_log_user_Flutter_Android_") || !strings.HasSuffix(name, ".zip") || initiate["cause"] != "sdklog" || initiate["contentType"] != "application/zip" {
		t.Errorf("initiate = %v", initiate)
	}
	report := s.sent(t, "/third/logs/upload")
	if report["platform"] != 2.0 || report["appFramework"] != "Flutter" || report["ex"] != "note" {
		t.Errorf("report = %v", report)
	}
	size := int64(len(s.bodies["/put"]))
	if len(p.steps) < 2 || p.steps[0] != [2]int64{0, size} || p.steps[len(p.steps)-1] != [2]int64{size, size} {
		t.Errorf("progress = %v, size %d", p.steps, size)
	}
}

type thirdProgress struct{ steps [][2]int64 }

func (p *thirdProgress) OnProgress(current, size int64) {
	p.steps = append(p.steps, [2]int64{current, size})
}

func TestUploadLogs_TailUsesNewestFile(t *testing.T) {
	dir := t.TempDir()
	thirdWrite(t, dir, map[string]string{"open-im-sdk-core.2025-12-31": "old", "open-im-sdk-core.2026-01-02": "a\nb\nc"})
	c, s, ctx := newThirdClient(t, dir)
	if err := c.UploadLogs(ctx, 2, "", "", nil); err != nil {
		t.Fatal(err)
	}
	got := s.zipped(t)
	if len(got) != 1 || got["open-im-sdk-core_temp.2026-01-02"] != "b\nc" {
		t.Errorf("zip = %v", got)
	}
}

func TestUploadLogs_FailuresLeaveNoTemporaryFiles(t *testing.T) {
	for _, fail := range []string{"/object/part_limit", "/object/initiate_multipart_upload", "/object/complete_multipart_upload", "/third/logs/upload"} {
		for _, line := range []int{0, 1} {
			dir := t.TempDir()
			thirdWrite(t, dir, map[string]string{"open-im-sdk-core.2026-01-02": "a"})
			c, s, ctx := newThirdClient(t, dir)
			s.fail = fail
			if err := c.UploadLogs(ctx, line, "", "", nil); err == nil {
				t.Errorf("%s failed but the upload succeeded", fail)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
				t.Errorf("%s: files left %v %v", fail, entries, err)
			}
		}
	}
}

func TestUploadLogs_Rejections(t *testing.T) {
	c, s, ctx := newThirdClient(t, t.TempDir())
	for _, line := range []int{0, 5} {
		if err := c.UploadLogs(ctx, line, "", "", nil); err == nil || !strings.Contains(err.Error(), "not found log file") {
			t.Errorf("no logs, line %d: %v", line, err)
		}
	}
	c.SetLogFilePath(filepath.Join(t.TempDir(), "none"))
	if err := c.UploadLogs(ctx, 0, "", "", nil); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing directory: %v", err)
	}
	if err := c.uploadZipAndReport(ctx, "", nil, "p", "c", "", "", nil); err == nil {
		t.Error("empty file list accepted")
	}
	c.logUploadLock.Lock()
	if err := c.UploadLogs(ctx, 0, "", "", nil); err == nil || !strings.Contains(err.Error(), "log file is uploading") {
		t.Errorf("second upload: %v", err)
	}
	c.logUploadLock.Unlock()
	if len(s.bodies) != 0 {
		t.Errorf("requests were sent: %v", s.bodies)
	}
}

func TestLog_FileNameFilter(t *testing.T) {
	for name, want := range map[string]bool{
		"open-im-sdk-core.2026-01-02": true, "open-im-sdk-core.linux.2026-01-02": true, "open-im-sdk-core.2026-02-30": false,
		"open-im-sdk-core.2026-01-02.txt": false, "xopen-im-sdk-core.2026-01-02": false, "open-im-sdk-core2026-01-02": false, "": false,
	} {
		if checkLogPath(name) != want {
			t.Errorf("checkLogPath(%q) = %v", name, !want)
		}
	}
}

func TestLog_TailAcrossReadBlocks(t *testing.T) {
	dir := t.TempDir()
	const block = 64 * 1024
	for _, size := range []int{block - 1, block, block + 1, 2*block + 1} {
		line := strings.Repeat("x", size)
		thirdWrite(t, dir, map[string]string{"in": "first\n" + line + "\n" + line})
		if err := writeLastNLines(context.Background(), filepath.Join(dir, "in"), filepath.Join(dir, "out"), 2); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(dir, "out"))
		if err != nil || string(got) != line+"\n"+line {
			t.Errorf("line of %d bytes: got %d bytes, error %v", size, len(got), err)
		}
	}
	if err := writeLastNLines(context.Background(), filepath.Join(dir, "none"), filepath.Join(dir, "out2"), 2); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing source: %v", err)
	}
	if err := writeLastNLines(context.Background(), filepath.Join(dir, "in"), filepath.Join(dir, "out"), 0); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "out")); len(got) != 0 {
		t.Errorf("zero lines wrote %d bytes", len(got))
	}
}

func TestLog_CopyReplacesTarget(t *testing.T) {
	dir := t.TempDir()
	thirdWrite(t, dir, map[string]string{"in": "new", "out": "longer old content"})
	c := &Third{}
	if err := c.fileCopy(filepath.Join(dir, "in"), filepath.Join(dir, "out")); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "out")); string(got) != "new" {
		t.Errorf("copied %q", got)
	}
	if err := c.fileCopy(filepath.Join(dir, "none"), filepath.Join(dir, "out")); err == nil {
		t.Error("missing source accepted")
	}
}

func TestZip_MissingFileAndTarget(t *testing.T) {
	dir := t.TempDir()
	if err := zipFiles(context.Background(), filepath.Join(dir, "a.zip"), []string{filepath.Join(dir, "none")}); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing file: %v", err)
	}
	if err := zipFiles(context.Background(), filepath.Join(dir, "none", "a.zip"), nil); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing directory: %v", err)
	}
}
