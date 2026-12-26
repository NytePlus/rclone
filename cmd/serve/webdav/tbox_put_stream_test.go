//go:build !windows && !darwin

package webdav

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/serve/proxy"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// streamFixture overrides only the streaming path. Small uploads use Put and
// cannot expose an error returned while x/net/webdav is still writing a pipe.
type streamFixture struct {
	fs.Fs
	features fs.Features
}

func (f *streamFixture) Features() *fs.Features { return &f.features }

func streamingDAV(t *testing.T, put func(context.Context, io.Reader) error) (*WebDAV, string) {
	t.Helper()
	root := t.TempDir()
	base, err := fs.NewFs(context.Background(), root)
	require.NoError(t, err)
	fixture := &streamFixture{Fs: base, features: *base.Features()}
	fixture.features.PutStream = func(ctx context.Context, in io.Reader, _ fs.ObjectInfo, _ ...fs.OpenOption) (fs.Object, error) {
		return nil, put(ctx, in)
	}
	opt := Opt
	opt.HTTP.ListenAddr = []string{testBindAddress}
	w, err := newWebDAV(context.Background(), fixture, &opt, &vfscommon.Opt, &proxy.Opt)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, w.Shutdown()) })
	return w, root
}

func TestStreamingPutCancellationBeforeClose(t *testing.T) {
	t.Run("cancel_before_close", func(t *testing.T) {
		started := make(chan struct{})
		done := make(chan struct{})
		w, root := streamingDAV(t, func(_ context.Context, in io.Reader) error {
			close(started)
			defer close(done)
			_, err := io.Copy(io.Discard, in)
			return err
		})
		body := &putBody{expected: 2 << 20, complete: true}
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), webdavRequestResultKey{}, &webdavRequestResult{method: "PUT", input: body}))
		defer cancel()
		f, err := w.OpenFile(ctx, "/cancel-first", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0666)
		require.NoError(t, err)
		_, err = f.Write(make([]byte, body.expected))
		require.NoError(t, err)
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("streaming upload did not start")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("cancellation did not close the upload pipe")
		}
		require.ErrorIs(t, f.Close(), context.Canceled)
		require.NoFileExists(t, root+"/cancel-first")
	})
}

func (f *streamFixture) WithUploadSizeHint(ctx context.Context, remote string, n int64) context.Context {
	return context.WithValue(ctx, fixtureSizeKey{remote}, n)
}

// WebDAVFS can close a cancelled sequential write with a clean chunked EOF.
// The expected length is the only indication that a prefix is incomplete.
func TestWebDAVFSSequentialPut(t *testing.T) {
	for _, tc := range []struct {
		name          string
		lengths       []string
		contentLength int64
		body          string
		ok            bool
	}{
		{"short", []string{"6310512927"}, -1, "prefix", false},
		{"no_bytes", []string{"100"}, -1, "", false},
		{"excess", []string{"3"}, -1, "prefix", false},
		{"invalid", []string{"bad"}, -1, "prefix", false},
		{"negative", []string{"-1"}, -1, "prefix", false},
		{"plus", []string{"+6"}, -1, "prefix", false},
		{"empty", []string{""}, -1, "prefix", false},
		{"overflow", []string{"9223372036854775808"}, -1, "prefix", false},
		{"ambiguous", []string{"6", "6"}, -1, "prefix", false},
		{"conflict", []string{"7"}, 6, "prefix", false},
		{"both", []string{"6"}, 6, "prefix", true},
		{"zero", []string{"0"}, -1, "", true},
		{"exact", []string{"6"}, -1, "prefix", true},
		{"no_hint", nil, -1, "prefix", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, root := streamingDAV(t, func(context.Context, io.Reader) error { return errors.New("unexpected stream") })
			require.NoError(t, os.WriteFile(root+"/keep", []byte("original contents"), 0600))
			for _, name := range []string{"keep", "new"} {
				req := httptest.NewRequest(http.MethodPut, "http://fixture/"+name, strings.NewReader(tc.body))
				req.ContentLength = tc.contentLength
				if tc.contentLength < 0 {
					req.TransferEncoding = []string{"chunked"}
				}
				for _, v := range tc.lengths {
					req.Header.Add("X-Expected-Entity-Length", v)
				}
				out := httptest.NewRecorder()
				w.ServeHTTP(out, req)
				data, err := os.ReadFile(root + "/" + name)
				if tc.ok {
					require.Equal(t, http.StatusCreated, out.Code)
					require.NoError(t, err)
					require.Equal(t, tc.body, string(data))
				} else {
					require.Equal(t, http.StatusBadRequest, out.Code)
					if name == "keep" {
						require.NoError(t, err)
						require.Equal(t, "original contents", string(data))
						head := httptest.NewRecorder()
						w.ServeHTTP(head, httptest.NewRequest(http.MethodHead, "http://fixture/keep", nil))
						require.Equal(t, "17", head.Header().Get("Content-Length"))
						del := httptest.NewRecorder()
						w.ServeHTTP(del, httptest.NewRequest(http.MethodDelete, "http://fixture/keep", nil))
						require.Equal(t, http.StatusNoContent, del.Code)
					} else {
						require.ErrorIs(t, err, os.ErrNotExist)
					}
				}
			}
		})
	}
}

func TestWebDAVFSStreamingAbort(t *testing.T) {
	type outcome struct {
		hint int64
		err  error
	}
	result := make(chan outcome, 1)
	w, _ := streamingDAV(t, func(ctx context.Context, in io.Reader) error {
		n, _ := ctx.Value(fixtureSizeKey{"large.bin"}).(int64)
		_, err := io.Copy(io.Discard, in)
		result <- outcome{n, err}
		return errors.New("end of test")
	})
	// Exceed the default read buffer so PutStream starts before the short EOF.
	req := httptest.NewRequest(http.MethodPut, "http://fixture/large.bin", strings.NewReader(strings.Repeat("x", 20<<20)))
	req.ContentLength = -1
	req.TransferEncoding = []string{"chunked"}
	req.Header.Set("X-Expected-Entity-Length", "6310512927")
	out := httptest.NewRecorder()
	w.ServeHTTP(out, req)
	require.Equal(t, http.StatusBadRequest, out.Code)
	select {
	case got := <-result:
		require.Equal(t, int64(6310512927), got.hint)
		require.Error(t, got.err)
	default:
		t.Fatal("stream was not aborted at the backend")
	}
}
