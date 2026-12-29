//go:build !(js && wasm)

package file

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestFileHelper_Bitmap(t *testing.T) {
	for _, size := range []int{1, 63, 64, 65, 128, 129} {
		b := NewBitmap(size)
		if b.Size() != size {
			t.Errorf("size = %d, want %d", b.Size(), size)
		}
		for i := 0; i < size; i += 3 {
			b.Set(i)
		}
		b.Set(size - 1)
		b.Set(0)
		b.Clear(0)
		raw := b.Serialize()
		if len(raw) != (size+63)/64*8 {
			t.Errorf("size %d serialized to %d bytes", size, len(raw))
		}
		parsed := ParseBitmap(raw, size)
		for i := 0; i < size; i++ {
			want := i != 0 && (i%3 == 0 || i == size-1)
			if b.Get(i) != want || parsed.Get(i) != want {
				t.Errorf("size %d bit %d: %v, parsed %v, want %v", size, i, b.Get(i), parsed.Get(i), want)
			}
		}
		for _, bad := range []int{-1, size} {
			for name, f := range map[string]func(){"Set": func() { b.Set(bad) }, "Clear": func() { b.Clear(bad) }, "Get": func() { b.Get(bad) }} {
				func() {
					defer func() {
						if recover() == nil {
							t.Errorf("%s(%d) on size %d did not panic", name, bad, size)
						}
					}()
					f()
				}()
			}
		}
	}
}

func TestFileHelper_ReadersCountAndHash(t *testing.T) {
	data := strings.Repeat("0123456789", 1000)
	h := NewMd5Reader(strings.NewReader(data))
	var steps []int64
	out, err := io.ReadAll(NewProgressReader(h, func(n int64) { steps = append(steps, n) }))
	if err != nil || string(out) != data {
		t.Fatalf("read %d bytes, error %v", len(out), err)
	}
	sum := md5.Sum([]byte(data))
	if h.Md5() != hex.EncodeToString(sum[:]) {
		t.Errorf("md5 = %s", h.Md5())
	}
	for i := 1; i < len(steps); i++ {
		if steps[i] <= steps[i-1] {
			t.Fatalf("progress is not increasing: %v", steps)
		}
	}
	if len(steps) == 0 || steps[len(steps)-1] != int64(len(data)) {
		t.Errorf("progress = %v", steps)
	}
	r := strings.NewReader("x")
	if NewProgressReader(r, nil) != io.Reader(r) || NewProgressReader(nil, func(int64) {}) != nil {
		t.Error("a missing reader or callback must return the reader unchanged")
	}
	failure := errors.New("disk error")
	if _, err := io.ReadAll(NewProgressReader(NewMd5Reader(iotest.ErrReader(failure)), func(int64) {})); !errors.Is(err, failure) {
		t.Errorf("read error lost: %v", err)
	}
}

// KNOWN ISSUE, current behavior. An io.Reader may return data together with io.EOF; both wrappers ignore that data.
// The readers used for uploads today do not do this. Right behavior: count and hash every n > 0 bytes.
func TestKnownIssue_FileHelperReadersIgnoreDataReturnedWithEOF(t *testing.T) {
	h := NewMd5Reader(iotest.DataErrReader(bytes.NewReader([]byte("abc"))))
	var last int64
	out, err := io.ReadAll(NewProgressReader(h, func(n int64) { last = n }))
	if err != nil || string(out) != "abc" {
		t.Fatalf("read %q, error %v", out, err)
	}
	empty := md5.Sum(nil)
	if h.Md5() != hex.EncodeToString(empty[:]) || last != 0 {
		t.Fatalf("data is counted now, the issue is fixed: md5 %s, progress %d", h.Md5(), last)
	}
}

func TestFileHelper_OpenAndRewind(t *testing.T) {
	data := ufContent(3000)
	f, err := Open(&UploadFileReq{Filepath: ufFile(t, data)})
	ufMust(t, err)
	defer f.Close()
	if f.Size() != 3000 {
		t.Errorf("size = %d", f.Size())
	}
	for round := 0; round < 2; round++ {
		out, err := io.ReadAll(f)
		if err != nil || !bytes.Equal(out, data) {
			t.Fatalf("round %d: read %d bytes, error %v", round, len(out), err)
		}
		ufMust(t, f.StartSeek(0))
	}
}

// KNOWN ISSUE, current behavior. The arguments of Seek are swapped, so only StartSeek(0) is reliable. All callers pass 0.
// Right behavior: StartSeek(n) continues reading at byte n.
func TestKnownIssue_FileHelperStartSeekIgnoresOffset(t *testing.T) {
	f, err := Open(&UploadFileReq{Filepath: ufFile(t, []byte("0123456789"))})
	ufMust(t, err)
	defer f.Close()
	ufMust(t, f.StartSeek(2)) // 2 is taken as io.SeekEnd, so nothing is left to read
	out, err := io.ReadAll(f)
	if err != nil || len(out) != 0 {
		t.Errorf("read %q after StartSeek(2), error %v; want %q once the issue is fixed", out, err, "23456789")
	}
}

func TestFileHelper_PartHashAndCount(t *testing.T) {
	// The server recomputes the same hash from the comma separated part hashes.
	sum := md5.Sum([]byte("a,b"))
	if got := NewFile().partMD5([]string{"a", "b"}); got != hex.EncodeToString(sum[:]) {
		t.Errorf("hash = %s", got)
	}
	for _, tc := range []struct {
		size, part int64
		want       int
	}{{1, 10, 1}, {10, 10, 1}, {11, 10, 2}, {0, 10, 0}} {
		if got := NewFile().getPartNum(tc.size, tc.part); got != tc.want {
			t.Errorf("%+v: %d", tc, got)
		}
	}
}
