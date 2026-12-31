//go:build !(js && wasm)

package file

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/db_interface"
	"github.com/openimsdk/openim-sdk-core/v3/pkg/db/model_struct"
	"github.com/openimsdk/protocol/third"
)

func ufHash(f *File, data []byte) string {
	var parts []string
	for len(data) > 0 {
		n := min(ufPart, len(data))
		sum := md5.Sum(data[:n])
		parts = append(parts, hex.EncodeToString(sum[:]))
		data = data[n:]
	}
	return f.partMD5(parts)
}

func TestUploadFile_RetryAfterFailedPartSendsOnlyTheRest(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, database, ctx := ufClient(t, s)
	data := ufContent(6 * ufPart)
	path := ufFile(t, data)
	s.putStatus = func(part int) int {
		if part == 6 {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	}
	cb := &ufEvents{}
	if _, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, cb); err == nil || cb.completed != 0 {
		t.Fatalf("error %v, completed %d", err, cb.completed)
	}
	record, err := database.GetUpload(ctx, cb.hash)
	ufMust(t, err)
	bits, err := base64.StdEncoding.DecodeString(record.UploadInfo)
	ufMust(t, err)
	bitmap := ParseBitmap(bits, 6)
	recorded := 0
	for i := 0; i < 5; i++ {
		if bitmap.Get(i) {
			recorded++
		}
	}
	// Part 6 only starts after at least two of the four workers are done.
	if bitmap.Get(5) || recorded < 2 {
		t.Fatalf("recorded parts = %d, rejected part recorded = %v", recorded, bitmap.Get(5))
	}
	// The server may still be handling a part that was canceled when part 6 failed.
	s.mu.Lock()
	s.putStatus = nil
	s.mu.Unlock()
	retry := &ufEvents{}
	_, err = f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, retry)
	ufMust(t, err)
	stored := s.stored()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !bytes.Equal(stored, data) || len(s.initiated) != 1 || retry.typ != 2 {
		t.Errorf("retry: initiated %d, type %d", len(s.initiated), retry.typ)
	}
	for i := 0; i < 5; i++ {
		if bitmap.Get(i) && s.puts[i+1] != 1 {
			t.Errorf("stored part %d sent %d times", i+1, s.puts[i+1])
		}
	}
}

func TestUploadFile_UnusableLocalRecordStartsOver(t *testing.T) {
	full := NewBitmap(3)
	for i := 0; i < 3; i++ {
		full.Set(i)
	}
	info := base64.StdEncoding.EncodeToString(full.Serialize())
	later := time.Now().Add(5 * time.Hour).UnixMilli()
	for name, record := range map[string]model_struct.LocalUpload{
		"expires within the hour": {UploadID: "old", UploadInfo: info, ExpireTime: time.Now().Add(59 * time.Minute).UnixMilli()},
		"no upload ID":            {UploadInfo: info, ExpireTime: later},
		"invalid bitmap":          {UploadID: "old", UploadInfo: "%%%", ExpireTime: later},
	} {
		t.Run(name, func(t *testing.T) {
			s := ufNewStore(t, ufLimit())
			f, database, ctx := ufClient(t, s)
			data := ufContent(3 * ufPart)
			record.PartHash = ufHash(f, data)
			ufMust(t, database.InsertUpload(ctx, &record))
			_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: ufFile(t, data), Name: "a"}, nil)
			ufMust(t, err)
			if len(s.initiated) != 1 || !bytes.Equal(s.stored(), data) || s.completed[0].UploadID != "id-1" {
				t.Errorf("initiated %d, completed %+v", len(s.initiated), s.completed)
			}
		})
	}
}

// KNOWN ISSUE, current behavior. A stored bitmap that is shorter than the number of parts panics inside UploadFile.
// Right behavior: the damaged record is dropped and the upload starts over, as for an undecodable bitmap.
func TestKnownIssue_UploadFilePanicsOnTruncatedLocalBitmap(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, database, ctx := ufClient(t, s)
	data := ufContent(3 * ufPart)
	ufMust(t, database.InsertUpload(ctx, &model_struct.LocalUpload{PartHash: ufHash(f, data), UploadID: "old", ExpireTime: time.Now().Add(5 * time.Hour).UnixMilli()}))
	path := ufFile(t, data)
	defer func() {
		if recover() == nil {
			t.Fatal("no panic, the issue is fixed")
		}
	}()
	_, _ = f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, nil)
}

// KNOWN ISSUE, current behavior. When the server no longer knows the stored upload ID, the local record is kept, so every
// retry fails the same way until the record expires. Right behavior: drop the record and start a new upload.
func TestKnownIssue_UploadFileKeepsRetryingRejectedUploadID(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	s.rejectID = "gone"
	f, database, ctx := ufClient(t, s)
	data := ufContent(3 * ufPart)
	ufMust(t, database.InsertUpload(ctx, &model_struct.LocalUpload{PartHash: ufHash(f, data), UploadID: "gone",
		UploadInfo: base64.StdEncoding.EncodeToString(NewBitmap(3).Serialize()), ExpireTime: time.Now().Add(24 * time.Hour).UnixMilli()}))
	path := ufFile(t, data)
	for i := 0; i < 3; i++ {
		_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, nil)
		if err == nil || !strings.Contains(err.Error(), "NoSuchUpload") {
			t.Fatalf("attempt %d: %v", i, err)
		}
	}
	if len(s.initiated) != 0 {
		t.Fatal("a new upload was started, the issue is fixed")
	}
}

func TestUploadFile_FileChangedAfterHashing(t *testing.T) {
	for name, change := range map[string]func(path string) error{
		"content": func(path string) error {
			f, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.WriteAt([]byte{255, 254}, 0)
			return err
		},
		"truncated": func(path string) error { return os.Truncate(path, ufPart+1) },
	} {
		t.Run(name, func(t *testing.T) {
			s := ufNewStore(t, ufLimit())
			f, _, ctx := ufClient(t, s)
			path := ufFile(t, ufContent(3*ufPart))
			cb := &ufEvents{onUploadID: func() { ufCheck(t, change(path)) }}
			resp, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, cb)
			if err == nil || resp != nil || len(s.completed) != 0 || cb.completed != 0 {
				t.Fatalf("changed file accepted: resp %v, error %v", resp, err)
			}
		})
	}
}

func TestUploadFile_PartSizeChangedOnServer(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	s.partSize = 2 * ufPart
	f, _, ctx := ufClient(t, s)
	path := ufFile(t, ufContent(4*ufPart))
	if _, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, nil); err == nil || len(s.puts) != 0 {
		t.Fatalf("mismatching part size accepted: %v", err)
	}
	// The cached limit is dropped, so the next attempt uses the new part size.
	s.limit = &third.PartLimitResp{MinPartSize: 2 * ufPart, MaxPartSize: 64 * ufPart, MaxNumSize: 1000}
	_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: path, Name: "a"}, nil)
	ufMust(t, err)
	if len(s.puts) != 2 {
		t.Fatalf("parts = %d, want 2", len(s.puts))
	}
}

func TestUploadFile_ServerSignsNothing(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	s.signNobody = true
	f, _, ctx := ufClient(t, s)
	_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: ufFile(t, ufContent(21*ufPart)), Name: "a"}, nil)
	if err == nil || !strings.Contains(err.Error(), "server part sign invalid") || len(s.completed) != 0 {
		t.Fatalf("error %v, completed %d", err, len(s.completed))
	}
}

// ufBrokenDB fails every access to the upload table.
type ufBrokenDB struct {
	db_interface.DataBase
	err error
}

func (d *ufBrokenDB) GetUpload(context.Context, string) (*model_struct.LocalUpload, error) {
	return nil, d.err
}
func (d *ufBrokenDB) InsertUpload(context.Context, *model_struct.LocalUpload) error { return d.err }
func (d *ufBrokenDB) UpdateUpload(context.Context, *model_struct.LocalUpload) error { return d.err }
func (d *ufBrokenDB) DeleteUpload(context.Context, string) error                    { return d.err }

func TestUploadFile_LocalDatabaseFailureDoesNotStopUpload(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	f.SetDataBase(&ufBrokenDB{err: errors.New("disk full")})
	data := ufContent(3 * ufPart)
	_, err := f.UploadFile(ctx, &UploadFileReq{Filepath: ufFile(t, data), Name: "a"}, nil)
	ufMust(t, err)
	if !bytes.Equal(s.stored(), data) {
		t.Fatal("stored bytes differ")
	}
}

func TestUploadFile_CanceledContextAndUnknownCancelID(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	if f.CancelUpload(ctx, "") != 0 || f.CancelUpload(ctx, "unknown") != 0 {
		t.Error("cancel of an unknown upload reported a hit")
	}
	same, stop := f.WithUploadCancel(ctx, "")
	defer stop()
	if same != ctx || len(f.cancel.data) != 0 {
		t.Error("an empty cancel ID must not register")
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.UploadFile(ctx, &UploadFileReq{Filepath: ufFile(t, ufContent(ufPart)), Name: "a"}, nil); err == nil {
		t.Fatal("upload with a canceled context succeeded")
	}
	if len(s.puts) != 0 || len(s.completed) != 0 {
		t.Fatal("canceled upload reached the storage")
	}
}

func ufPut(t *testing.T, status int) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(status)
	}))
	defer server.Close()
	req, err := http.NewRequest(http.MethodPut, server.URL, nil)
	ufMust(t, err)
	return NewFile().doPut(context.Background(), server.Client(), req.URL, http.Header{"X-Test": {"1"}}, NewMd5Reader(strings.NewReader("part")), 4)
}

func TestUploadFile_PutStatus(t *testing.T) {
	for _, tc := range []struct {
		status int
		ok     bool
	}{{200, true}, {201, true}, {204, true}, {400, false}, {403, false}, {404, false}, {500, false}, {503, false}} {
		if err := ufPut(t, tc.status); (err == nil) != tc.ok {
			t.Errorf("status %d: %v", tc.status, err)
		}
	}
}

// KNOWN ISSUE, current behavior. The check is StatusCode/200 != 1, so 3xx counts as success although nothing was stored.
// Right behavior: only 2xx is success.
func TestKnownIssue_UploadPutAcceptsRedirectAsSuccess(t *testing.T) {
	for _, status := range []int{304, 307, 308} {
		if err := ufPut(t, status); err != nil {
			t.Errorf("status %d is rejected now, the issue is fixed: %v", status, err)
		}
	}
}

func TestUploadFile_PartSizeSelection(t *testing.T) {
	for _, tc := range []struct {
		size, want int64
		fail       bool
	}{
		{size: -1, fail: true}, {size: 0, fail: true}, {size: 1, want: 10}, {size: 40, want: 10}, {size: 41, want: 11}, {size: 44, want: 11},
		{size: 45, want: 12}, {size: 399, want: 100}, {size: 400, want: 100}, {size: 401, fail: true},
	} {
		f := NewFile()
		f.partLimit = &third.PartLimitResp{MinPartSize: 10, MaxPartSize: 100, MaxNumSize: 4}
		got, err := f.partSize(context.Background(), tc.size)
		if (err != nil) != tc.fail || got != tc.want {
			t.Errorf("size %d: part size %d, error %v", tc.size, got, err)
		}
		if err == nil && f.getPartNum(tc.size, got) > 4 {
			t.Errorf("size %d needs %d parts", tc.size, f.getPartNum(tc.size, got))
		}
	}
}

func TestUploadFile_PartSignRequest(t *testing.T) {
	kv := func(k string, v ...string) *third.KeyValues { return &third.KeyValues{Key: k, Values: v} }
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	info := &UploadInfo{PartNum: 3, BatchSignNum: 20, f: f, CreateTime: time.Now(), Resp: &third.InitiateMultipartUploadResp{Upload: &third.UploadInfo{
		UploadID: "id", Sign: &third.AuthSignParts{
			Url: "http://storage/base?keep=1", Query: []*third.KeyValues{kv("q", "common"), kv("only", "c")}, Header: []*third.KeyValues{kv("H", "common")},
			Parts: []*third.SignPart{
				{PartNumber: 1, Query: []*third.KeyValues{kv("q", "part")}, Header: []*third.KeyValues{kv("H", "part")}},
				{PartNumber: 2, Url: "http://storage/two"},
				{PartNumber: 3, Url: "http://[bad"},
			}}}}}
	u, header, err := info.GetPartSign(ctx, 1)
	ufMust(t, err)
	if u.String() != "http://storage/base?keep=1&only=c&q=part" || !reflect.DeepEqual(header, http.Header{"H": {"part"}}) {
		t.Errorf("part values must override common ones: %s %v", u, header)
	}
	u, _, err = info.GetPartSign(ctx, 2)
	ufMust(t, err)
	if u.String() != "http://storage/two?only=c&q=common" {
		t.Errorf("part URL: %s", u)
	}
	if _, _, err = info.GetPartSign(ctx, 3); err == nil {
		t.Error("invalid URL accepted")
	}
	for _, n := range []int32{-1, 0, 4} {
		if _, _, err := info.GetPartSign(ctx, n); err == nil {
			t.Errorf("part number %d accepted", n)
		}
	}
	if len(s.signed) != 0 {
		t.Fatalf("fresh signatures were requested again: %v", s.signed)
	}
	info.CreateTime = time.Now().Add(-61 * time.Second)
	_, _, err = info.GetPartSign(ctx, 2)
	ufMust(t, err)
	if fmt.Sprint(s.signed) != "[[2 3]]" {
		t.Errorf("signatures older than a minute must be renewed from this part on: %v", s.signed)
	}
}

// KNOWN ISSUE, current behavior. A multipart reply without "sign" leads to a nil pointer panic in an upload goroutine,
// which would end the app. The current server always signs at least one part. Right behavior: request the signature.
func TestKnownIssue_UploadPartSignPanicsWithoutInitialSign(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	info := &UploadInfo{PartNum: 2, BatchSignNum: 2, f: f, Resp: &third.InitiateMultipartUploadResp{Upload: &third.UploadInfo{UploadID: "id"}}}
	defer func() {
		if recover() == nil {
			t.Fatal("no panic, the issue is fixed")
		}
	}()
	_, _, _ = info.GetPartSign(ctx, 1)
}

func TestUploadFile_SmallAPIHelpers(t *testing.T) {
	s := ufNewStore(t, ufLimit())
	f, _, ctx := ufClient(t, s)
	resp, err := f.accessURL(ctx, &third.AccessURLReq{Name: "u/a"})
	ufMust(t, err)
	if resp.Url != "https://example.com/access" {
		t.Errorf("URL = %s", resp.Url)
	}
	if _, err := f.authSign(ctx, &third.AuthSignReq{UploadID: "id"}); err == nil || s.calls["/object/auth_sign"] != 0 {
		t.Errorf("empty part list was sent: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.server.URL+"/put/1", strings.NewReader("x"))
	ufMust(t, err)
	body, httpResp, err := f.doHttpReq(req)
	if err != nil || httpResp.StatusCode != http.StatusOK || len(body) != 0 {
		t.Errorf("doHttpReq: %q %v %v", body, httpResp, err)
	}
}
