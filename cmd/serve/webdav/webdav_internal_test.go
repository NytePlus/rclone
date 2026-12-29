package webdav

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/serve/proxy"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

type countedListFs struct {
	fs.Fs
	calls atomic.Int64
}

func (f *countedListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	f.calls.Add(1)
	return f.Fs.List(ctx, dir)
}

func TestPropfindBoundedListingsAndFreshNextRequest(t *testing.T) {
	for _, directory := range []string{"", "parent/child"} {
		t.Run(directory, func(t *testing.T) { checkPropfindListings(t, directory) })
	}
}

func checkPropfindListings(t *testing.T, directory string) {
	root := t.TempDir()
	fixture := filepath.Join(root, directory)
	require.NoError(t, os.MkdirAll(fixture, 0700))
	for i := 0; i < 20; i++ {
		require.NoError(t, os.WriteFile(filepath.Join(fixture, fmt.Sprintf("file-%02d.txt", i)), []byte("fixture"), 0600))
	}
	base, err := fs.NewFs(context.Background(), root)
	require.NoError(t, err)
	f := &countedListFs{Fs: base}
	opt := Opt
	opt.HTTP.ListenAddr = []string{"127.0.0.1:0"}
	vopt := vfscommon.Opt
	vopt.DirCacheTime = 0
	w, err := newWebDAV(context.Background(), f, &opt, &vopt, &proxy.Opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Shutdown()) })
	query := func() string {
		f.calls.Store(0)
		req := httptest.NewRequest("PROPFIND", "http://fixture/"+directory, nil)
		req.Header.Set("Depth", "1")
		out := httptest.NewRecorder()
		w.ServeHTTP(out, req)
		require.Equal(t, 207, out.Code)
		require.LessOrEqual(t, f.calls.Load(), int64(4), "one directory response must not relist for every child")
		t.Logf("backend listings: %d", f.calls.Load())
		return out.Body.String()
	}
	body := query()
	require.Contains(t, body, "file-19.txt")
	require.NoError(t, os.Rename(filepath.Join(fixture, "file-19.txt"), filepath.Join(fixture, "changed.txt")))
	body = query()
	require.Contains(t, body, "changed.txt")
	require.NotContains(t, body, "file-19.txt")
}

type listingErrorFs struct {
	fs.Fs
	err   error
	calls int
}

func (f *listingErrorFs) List(context.Context, string) (fs.DirEntries, error) {
	f.calls++
	return nil, f.err
}

func TestReadMetadataErrorStatus(t *testing.T) {
	for _, method := range []string{"GET", "HEAD"} {
		for _, tc := range []struct {
			name   string
			err    error
			status int
		}{
			{"permission", fs.ErrorPermissionDenied, 403},
			{"unavailable", errors.New("metadata temporarily unavailable"), 500},
			{"absent", fs.ErrorDirNotFound, 404},
		} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				base, err := fs.NewFs(context.Background(), t.TempDir())
				require.NoError(t, err)
				f := &listingErrorFs{Fs: base, err: tc.err}
				opt := Opt
				opt.HTTP.ListenAddr = []string{"127.0.0.1:0"}
				w, err := newWebDAV(context.Background(), f, &opt, &vfscommon.Opt, &proxy.Opt)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, w.Shutdown()) })
				out := httptest.NewRecorder()
				w.ServeHTTP(out, httptest.NewRequest(method, "http://fixture/existing", nil))
				require.Positive(t, f.calls, "must actually exercise failed metadata lookup")
				require.Equal(t, tc.status, out.Code)
				if method == "GET" && tc.status != 404 {
					require.Equal(t, http.StatusText(tc.status), out.Body.String())
				}
			})
		}
	}
}

type unavailableReadFs struct {
	fs.Fs
	failed atomic.Bool
	opens  atomic.Int32
}

func (f *unavailableReadFs) List(ctx context.Context, path string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, path)
	for i, entry := range entries {
		if o, ok := entry.(fs.Object); ok {
			entries[i] = &unavailableReadObject{Object: o, owner: f}
		}
	}
	return entries, err
}
func (f *unavailableReadFs) NewObject(ctx context.Context, path string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, path)
	if err != nil {
		return nil, err
	}
	return &unavailableReadObject{Object: o, owner: f}, nil
}

type unavailableReadObject struct {
	fs.Object
	owner *unavailableReadFs
}

func (o *unavailableReadObject) Open(ctx context.Context, opts ...fs.OpenOption) (io.ReadCloser, error) {
	o.owner.opens.Add(1)
	if o.owner.failed.Load() {
		return nil, errors.New("upstream read unavailable")
	}
	return o.Object.Open(ctx, opts...)
}

func TestReadOpenFailureDoesNotSendSuccess(t *testing.T) {
	for _, span := range []string{"", "bytes=2-7"} {
		t.Run(span, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.WriteFile(root+"/file.bin", []byte("0123456789abcdef"), 0600))
			base, err := fs.NewFs(context.Background(), root)
			require.NoError(t, err)
			f := &unavailableReadFs{Fs: base}
			f.failed.Store(true)
			opt := Opt
			opt.HTTP.ListenAddr = []string{"127.0.0.1:0"}
			vopt := vfscommon.Opt
			vopt.ReadWait = 0
			w, err := newWebDAV(context.Background(), f, &opt, &vopt, &proxy.Opt)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, w.Shutdown()) })
			request := func() *httptest.ResponseRecorder {
				r := httptest.NewRequest("GET", "http://fixture/file.bin", nil)
				r.Header.Set("Range", span)
				out := httptest.NewRecorder()
				w.ServeHTTP(out, r)
				return out
			}
			out := request()
			require.Positive(t, f.opens.Load())
			require.GreaterOrEqual(t, out.Code, 500, "unavailable data must not look like a successful empty/truncated representation")
			require.Empty(t, out.Header().Get("Content-Range"))
			f.failed.Store(false)
			out = request()
			if span == "" {
				require.Equal(t, 200, out.Code)
				require.Equal(t, "0123456789abcdef", out.Body.String())
			} else {
				require.Equal(t, 206, out.Code)
				require.Equal(t, "234567", out.Body.String())
			}
		})
	}
}

func TestDeferredReadHeadersPreserveBodylessResponses(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(root+"/empty.bin", nil, 0600))
	require.NoError(t, os.WriteFile(root+"/file.bin", []byte("content"), 0600))
	base, err := fs.NewFs(context.Background(), root)
	require.NoError(t, err)
	f := &unavailableReadFs{Fs: base}
	f.failed.Store(true)
	opt := Opt
	opt.HTTP.ListenAddr = []string{"127.0.0.1:0"}
	w, err := newWebDAV(context.Background(), f, &opt, &vfscommon.Opt, &proxy.Opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Shutdown()) })
	for _, tc := range []struct {
		method, path, span string
		status             int
	}{
		{"HEAD", "/file.bin", "", 200},
		{"GET", "/empty.bin", "", 200},
		{"GET", "/file.bin", "bytes=99-100", 416},
	} {
		r := httptest.NewRequest(tc.method, "http://fixture"+tc.path, nil)
		r.Header.Set("Range", tc.span)
		out := httptest.NewRecorder()
		w.ServeHTTP(out, r)
		require.Equal(t, tc.status, out.Code)
	}
	require.Zero(t, f.opens.Load(), "bodyless responses must not open remote content")
}
