//go:build !windows && !darwin

package webdav

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/rclone/rclone/cmd/serve/proxy"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCopyPreDeletesTarget(t *testing.T) {
	for _, reject := range []bool{false, true} {
		t.Run(fmt.Sprint(reject), func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.WriteFile(root+"/source", []byte("replacement"), 0600))
			require.NoError(t, os.WriteFile(root+"/target", []byte("original"), 0600))
			f, err := fs.NewFs(context.Background(), root)
			require.NoError(t, err)
			wrapped := &copyCheckingFs{Fs: f, root: root, reject: reject}
			opt := Opt
			opt.HTTP.ListenAddr = []string{testBindAddress}
			w, err := newWebDAV(context.Background(), wrapped, &opt, &vfscommon.Opt, &proxy.Opt)
			require.NoError(t, err)
			defer func() { assert.NoError(t, w.Shutdown()) }()
			request := func(overwrite string) *httptest.ResponseRecorder {
				r := httptest.NewRequest("COPY", "http://fixture/source", nil)
				r.Header.Set("Destination", "http://fixture/target")
				if overwrite != "" {
					r.Header.Set("Overwrite", overwrite)
				}
				out := httptest.NewRecorder()
				w.ServeHTTP(out, r)
				return out
			}
			require.Equal(t, 412, request("F").Code)
			require.Zero(t, wrapped.calls)
			require.FileExists(t, root+"/target")
			out := request("")
			require.Positive(t, wrapped.calls)
			require.True(t, wrapped.targetMissing, "expected deletion before backend upload")
			b, err := os.ReadFile(root + "/target")
			if reject {
				require.GreaterOrEqual(t, out.Code, 400)
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				require.NoError(t, err)
				require.Equal(t, 204, out.Code)
				require.Equal(t, "replacement", string(b))
			}
			b, err = os.ReadFile(root + "/source")
			require.NoError(t, err)
			require.Equal(t, "replacement", string(b))
		})
	}
}

type copyCheckingFs struct {
	fs.Fs
	root          string
	reject        bool
	calls         int
	targetMissing bool
}

func (f *copyCheckingFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, opts ...fs.OpenOption) (fs.Object, error) {
	f.calls++
	_, err := os.Stat(f.root + "/target")
	f.targetMissing = os.IsNotExist(err)
	if f.reject {
		return nil, errors.New("injected upload rejection")
	}
	return f.Fs.Put(ctx, in, src, opts...)
}

func TestCopyDirectoryBoundaries(t *testing.T) {
	for _, kind := range []string{"new-tree", "file-to-dir", "dir-to-file", "dir-to-dir"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(root+"/tree/nested", 0700))
			require.NoError(t, os.MkdirAll(root+"/target-dir", 0700))
			for name, content := range map[string]string{"tree/nested/file": "content", "tree/empty": "", "file": "source", "target-file": "old-file", "target-dir/child": "old-child"} {
				require.NoError(t, os.WriteFile(root+"/"+name, []byte(content), 0600))
			}
			f, err := fs.NewFs(context.Background(), root)
			require.NoError(t, err)
			opt := Opt
			opt.HTTP.ListenAddr = []string{testBindAddress}
			w, err := newWebDAV(context.Background(), f, &opt, &vfscommon.Opt, &proxy.Opt)
			require.NoError(t, err)
			defer func() { assert.NoError(t, w.Shutdown()) }()
			source, target := "tree", "new-tree"
			switch kind {
			case "file-to-dir":
				source, target = "file", "target-dir"
			case "dir-to-file":
				target = "target-file"
			case "dir-to-dir":
				target = "target-dir"
			}
			req := httptest.NewRequest("COPY", "http://fixture/"+source, nil)
			req.Header.Set("Destination", "http://fixture/"+target)
			req.Header.Set("Overwrite", "T")
			out := httptest.NewRecorder()
			w.ServeHTTP(out, req)
			wantFiles := map[string]string{"tree/nested/file": "content", "tree/empty": "", "file": "source", "target-file": "old-file"}
			if kind == "new-tree" {
				require.Equal(t, 201, out.Code)
			} else {
				require.Equal(t, 204, out.Code)
			}
			if target != "target-dir" {
				wantFiles["target-dir/child"] = "old-child"
			}
			if kind == "file-to-dir" {
				wantFiles[target] = "source"
			} else {
				delete(wantFiles, target)
				wantFiles[target+"/nested/file"] = "content"
				wantFiles[target+"/empty"] = ""
				if kind == "dir-to-dir" {
					_, err := os.Stat(root + "/target-dir/child")
					require.ErrorIs(t, err, os.ErrNotExist)
				}
			}
			for name, want := range wantFiles {
				b, e := os.ReadFile(root + "/" + name)
				require.NoError(t, e)
				require.Equal(t, want, string(b))
			}
		})
	}
}
