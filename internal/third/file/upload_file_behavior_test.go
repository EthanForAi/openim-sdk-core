//go:build !(js && wasm)

package file

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/ccontext"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db"
	"github.com/openimsdk/openim-sdk-core/v3/sdk_struct"
	"github.com/openimsdk/protocol/third"
)

// ufStore imitates the server's object API and the object storage behind the signed URLs.
type ufStore struct {
	t      *testing.T
	server *httptest.Server
	limit  *third.PartLimitResp

	mu         sync.Mutex
	calls      map[string]int
	initiated  []*third.InitiateMultipartUploadReq
	signed     [][]int32
	completed  []*third.CompleteMultipartUploadReq
	parts      map[int][]byte
	puts       map[int]int
	objects    map[string]string // hash -> URL of finished uploads
	partSize   int64             // part size returned by initiate, 0 means the requested one
	putStatus  func(part int) int
	rejectID   string // upload ID the server no longer knows
	signNobody bool
}

func ufNewStore(t *testing.T, limit *third.PartLimitResp) *ufStore {
	s := &ufStore{t: t, limit: limit, calls: map[string]int{}, parts: map[int][]byte{}, puts: map[int]int{}, objects: map[string]string{}}
	s.server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.server.Close)
	return s
}

func (s *ufStore) sign(numbers []int32) []*third.SignPart {
	parts := make([]*third.SignPart, 0, len(numbers))
	for _, n := range numbers {
		parts = append(parts, &third.SignPart{PartNumber: n, Url: fmt.Sprintf("%s/put/%d", s.server.URL, n)})
	}
	return parts
}

func (s *ufStore) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[r.URL.Path]++
	if part, ok := strings.CutPrefix(r.URL.Path, "/put/"); ok {
		n, _ := strconv.Atoi(part)
		s.puts[n]++
		status := http.StatusOK
		if s.putStatus != nil {
			status = s.putStatus(n)
		}
		if status/100 == 2 {
			s.parts[n] = body
		}
		w.WriteHeader(status)
		return
	}
	var data any
	reject := func() { fmt.Fprint(w, `{"errCode":1001,"errMsg":"NoSuchUpload"}`) }
	switch r.URL.Path {
	case "/object/part_limit":
		data = s.limit
	case "/object/initiate_multipart_upload":
		var req third.InitiateMultipartUploadReq
		ufCheck(s.t, json.Unmarshal(body, &req))
		s.initiated = append(s.initiated, &req)
		if url, ok := s.objects[req.Hash]; ok {
			data = &third.InitiateMultipartUploadResp{Url: url}
			break
		}
		partSize := req.PartSize
		if s.partSize != 0 {
			partSize = s.partSize
		}
		numbers := make([]int32, req.MaxParts)
		for i := range numbers {
			numbers[i] = int32(i + 1)
		}
		data = &third.InitiateMultipartUploadResp{Upload: &third.UploadInfo{UploadID: fmt.Sprintf("id-%d", len(s.initiated)), PartSize: partSize,
			ExpireTime: time.Now().Add(24 * time.Hour).UnixMilli(), Sign: &third.AuthSignParts{Parts: s.sign(numbers)}}}
	case "/object/auth_sign":
		var req third.AuthSignReq
		ufCheck(s.t, json.Unmarshal(body, &req))
		if req.UploadID == s.rejectID {
			reject()
			return
		}
		s.signed = append(s.signed, req.PartNumbers)
		resp := &third.AuthSignResp{Parts: s.sign(req.PartNumbers)}
		if s.signNobody {
			resp.Parts = nil
		}
		data = resp
	case "/object/complete_multipart_upload":
		var req third.CompleteMultipartUploadReq
		ufCheck(s.t, json.Unmarshal(body, &req))
		if req.UploadID == s.rejectID {
			reject()
			return
		}
		s.completed = append(s.completed, &req)
		sum := md5.Sum([]byte(strings.Join(req.Parts, ",")))
		hash := hex.EncodeToString(sum[:])
		s.objects[hash] = "https://example.com/" + req.Name
		data = &third.CompleteMultipartUploadResp{Url: s.objects[hash]}
	case "/object/access_url":
		data = &third.AccessURLResp{Url: "https://example.com/access"}
	default:
		s.t.Errorf("unexpected request %s", r.URL.Path)
	}
	payload, err := json.Marshal(data)
	ufCheck(s.t, err)
	fmt.Fprintf(w, `{"errCode":0,"data":%s}`, payload)
}

func (s *ufStore) stored() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []byte
	for i := 1; i <= len(s.parts); i++ {
		out = append(out, s.parts[i]...)
	}
	return out
}

func ufCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Error(err)
	}
}

func ufMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const ufPart = 1024

func ufLimit() *third.PartLimitResp {
	return &third.PartLimitResp{MinPartSize: ufPart, MaxPartSize: 64 * ufPart, MaxNumSize: 1000}
}

func ufContent(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*31 + i/ufPart)
	}
	return data
}

func ufFile(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.bin")
	ufMust(t, os.WriteFile(path, data, 0o600))
	return path
}

func ufClient(t *testing.T, s *ufStore) (*File, *db.DataBase, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	ctx = ccontext.WithInfo(ctx, &ccontext.GlobalConfig{UserID: "u", IMConfig: &sdk_struct.IMConfig{ApiAddr: s.server.URL}})
	ctx = ccontext.WithOperationID(ctx, "upload-test")
	database, err := db.NewDataBase(ctx, "u", t.TempDir(), 0)
	ufMust(t, err)
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	f := NewFile()
	f.SetDataBase(database)
	f.SetLoginUserID("u")
	return f, database, ctx
}

type ufEvents struct {
	emptyUploadCallback
	opened, partSize, last  int64
	partNum, typ, completed int
	parts                   map[int]int64
	hash                    string
	onUploadID              func()
}

func (e *ufEvents) Open(size int64)                     { e.opened = size }
func (e *ufEvents) PartSize(size int64, n int)          { e.partSize, e.partNum = size, n }
func (e *ufEvents) HashPartComplete(parts, _ string)    { e.hash = parts }
func (e *ufEvents) Complete(_ int64, _ string, typ int) { e.typ = typ; e.completed++ }
func (e *ufEvents) UploadComplete(_, streamed, _ int64) { e.last = max(e.last, streamed) }
func (e *ufEvents) UploadPartComplete(i int, n int64, _ string) {
	if e.parts == nil {
		e.parts = map[int]int64{}
	}
	e.parts[i] += n
}
func (e *ufEvents) UploadID(string) {
	if e.onUploadID != nil {
		e.onUploadID()
	}
}

func TestUploadFile_SizesAroundPartBoundaries(t *testing.T) {
	for _, tc := range []struct{ size, parts int }{
		{1, 1}, {ufPart - 1, 1}, {ufPart, 1}, {ufPart + 1, 2}, {2 * ufPart, 2}, {2*ufPart + 1, 3}, {20 * ufPart, 20}, {20*ufPart + 1, 21}, {45 * ufPart, 45},
	} {
		t.Run(fmt.Sprint(tc.size), func(t *testing.T) {
			s := ufNewStore(t, ufLimit())
			f, database, ctx := ufClient(t, s)
			data := ufContent(tc.size)
			cb := &ufEvents{}
			resp, err := f.UploadFile(ctx, &UploadFileReq{Filepath: ufFile(t, data), Name: "a.bin", Cause: "test"}, cb)
			ufMust(t, err)
			if resp.URL != "https://example.com/u/a.bin" {
				t.Errorf("URL = %s", resp.URL)
			}
			if !bytes.Equal(s.stored(), data) {
				t.Error("stored bytes differ from the source")
			}
			if len(s.puts) != tc.parts || cb.partNum != tc.parts || cb.partSize != ufPart || len(cb.parts) != tc.parts {
				t.Errorf("parts: put %d, reported %d of %d bytes, completed %d", len(s.puts), cb.partNum, cb.partSize, len(cb.parts))
			}
			req := s.initiated[0]
			if req.Size != int64(tc.size) || req.MaxParts != int32(min(20, tc.parts)) || req.Cause != "test" || req.Hash != cb.hash {
				t.Errorf("initiate request: %+v", req)
			}
			for _, numbers := range s.signed {
				if len(numbers) > 20 || int(numbers[len(numbers)-1]) > tc.parts {
					t.Errorf("signature request out of range: %v", numbers)
				}
			}
			if tc.parts <= 20 && len(s.signed) != 0 {
				t.Errorf("signatures from initiate were not used: %v", s.signed)
			}
			if cb.opened != int64(tc.size) || cb.last != int64(tc.size) || cb.typ != 1 || cb.completed != 1 {
				t.Errorf("callbacks: opened %d, progress %d, type %d, completed %d", cb.opened, cb.last, cb.typ, cb.completed)
			}
			if _, err := database.GetUpload(ctx, req.Hash); err == nil {
				t.Error("local upload record left after success")
			}
			if len(f.uploading) != 0 {
				t.Errorf("hash locks left: %d", len(f.uploading))
			}
		})
	}
}

func TestUploadFile_InvalidInput(t *testing.T) {
	s := ufNewStore(t, &third.PartLimitResp{MinPartSize: 10, MaxPartSize: 10, MaxNumSize: 2})
	f, _, ctx := ufClient(t, s)
	for name, req := range map[string]*UploadFileReq{
		"empty name":   {Filepath: ufFile(t, []byte("x"))},
		"missing file": {Filepath: filepath.Join(t.TempDir(), "none"), Name: "a"},
		"directory":    {Filepath: t.TempDir(), Name: "a"},
		"empty file":   {Filepath: ufFile(t, nil), Name: "a"},
		"too large":    {Filepath: ufFile(t, ufContent(21)), Name: "a"},
	} {
		t.Run(name, func(t *testing.T) {
			cb := &ufEvents{}
			resp, err := f.UploadFile(ctx, req, cb)
			if err == nil || resp != nil || cb.completed != 0 {
				t.Fatalf("resp %v, error %v, completed %d", resp, err, cb.completed)
			}
		})
	}
	if len(s.initiated) != 0 || len(s.puts) != 0 {
		t.Fatalf("invalid input reached the server: %v %v", s.initiated, s.puts)
	}
}

func TestUploadFile_NameAndContentType(t *testing.T) {
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 100)...)
	for _, tc := range []struct{ name, contentType, wantName, wantType string }{
		{"a.png", "", "u/a.png", "image/png"},
		{"/a.png", "", "u/a.png", "image/png"},
		{"u/a.png", "", "u/a.png", "image/png"},
		{"other/a.png", "application/custom", "u/other/a.png", "application/custom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := ufNewStore(t, ufLimit())
			f, _, ctx := ufClient(t, s)
			_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: ufFile(t, png), Name: tc.name, ContentType: tc.contentType}, nil)
			ufMust(t, err)
			if got := s.initiated[0]; got.Name != tc.wantName || got.ContentType != tc.wantType {
				t.Errorf("initiate: %q %q", got.Name, got.ContentType)
			}
			if got := s.completed[0]; got.Name != tc.wantName || got.ContentType != tc.wantType {
				t.Errorf("complete: %q %q", got.Name, got.ContentType)
			}
		})
	}
}

func TestUploadFile_ExistingObjectIsNotSentAgain(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	path := ufFile(t, ufContent(3*ufPart))
	_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, nil)
	ufMust(t, err)
	cb := &ufEvents{}
	resp, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "b"}, cb)
	ufMust(t, err)
	if resp.URL != "https://example.com/u/a" || cb.typ != 0 || cb.completed != 1 {
		t.Errorf("URL %s, type %d, completed %d", resp.URL, cb.typ, cb.completed)
	}
	for part, n := range s.puts {
		if n != 1 {
			t.Errorf("part %d sent %d times", part, n)
		}
	}
	if s.calls["/object/part_limit"] != 1 {
		t.Errorf("part limit requested %d times, want it cached", s.calls["/object/part_limit"])
	}
}

func TestUploadFile_ConcurrentSameFileIsSentOnce(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	path := ufFile(t, ufContent(5*ufPart))
	const n = 6
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, nil)
			errCh <- err
		}()
	}
	for i := 0; i < n; i++ {
		ufMust(t, <-errCh)
	}
	for part, times := range s.puts {
		if times != 1 {
			t.Errorf("part %d sent %d times", part, times)
		}
	}
	if len(f.uploading) != 0 || len(s.completed) != 1 {
		t.Errorf("locks %d, completed %d", len(f.uploading), len(s.completed))
	}
}
