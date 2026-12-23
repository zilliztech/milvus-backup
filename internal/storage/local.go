package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
)

var _ Client = (*localClient)(nil)

type localClient struct {
	config Config
}

func newLocalClient(config Config) *localClient {
	return &localClient{config: config}
}

func (l *localClient) Config() Config {
	return l.config
}

func (l *localClient) CopyObject(_ context.Context, i CopyObjectInput) error {
	_, ok := i.SrcCli.(*localClient)
	if !ok {
		return fmt.Errorf("storage: local copy object only supports a local source client")
	}

	srcDir := filepath.Dir(i.SrcAttr.Key)
	srcDirInfo, err := os.Stat(srcDir)
	if err != nil {
		return fmt.Errorf("storage: local copy object get src parent dir info: %w", err)
	}
	destDir := filepath.Dir(i.DestKey)
	err = os.MkdirAll(destDir, srcDirInfo.Mode())
	if err != nil {
		return fmt.Errorf("storage: local copy object create dest parent dir: %w", err)
	}

	src, err := os.Open(i.SrcAttr.Key)
	if err != nil {
		return fmt.Errorf("storage: local copy object open src file: %w", err)
	}
	defer src.Close()
	dest, err := os.Create(i.DestKey)
	if err != nil {
		return fmt.Errorf("storage: local copy object create dest file: %w", err)
	}
	defer dest.Close()
	// os package does not support copy file, use io.Copy instead
	if _, err = io.Copy(dest, src); err != nil {
		return fmt.Errorf("storage: local copy object copy file: %w", err)
	}

	srcStat, err := os.Stat(i.SrcAttr.Key)
	if err != nil {
		return fmt.Errorf("storage: local copy object get src file stat: %w", err)
	}

	if err = os.Chmod(i.DestKey, srcStat.Mode()); err != nil {
		return fmt.Errorf("storage: local copy object chmod dest file: %w", err)
	}

	return nil
}

func (l *localClient) HeadObject(_ context.Context, key string) (ObjectAttr, error) {
	info, err := os.Stat(key)
	if err != nil {
		return ObjectAttr{}, wrapObjectErr("local head object", err, errors.Is(err, fs.ErrNotExist))
	}

	return ObjectAttr{Key: key, Length: info.Size()}, nil
}

func (l *localClient) GetObject(_ context.Context, key string) (*Object, error) {
	info, err := os.Stat(key)
	if err != nil {
		return nil, wrapObjectErr("local get object", err, errors.Is(err, fs.ErrNotExist))
	}

	f, err := os.Open(key)
	if err != nil {
		return nil, wrapObjectErr("local get object", err, errors.Is(err, fs.ErrNotExist))
	}

	return &Object{Length: info.Size(), Body: f}, nil
}

func (l *localClient) UploadObject(_ context.Context, i UploadObjectInput) error {
	dir := filepath.Dir(i.Key)
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return fmt.Errorf("storage: local upload object: %w", err)
	}

	f, err := os.Create(i.Key)
	if err != nil {
		return fmt.Errorf("storage: local upload object: %w", err)
	}
	defer f.Close()

	if _, err = io.Copy(f, i.Body); err != nil {
		return fmt.Errorf("storage: local upload object: %w", err)
	}

	return nil
}

// NewObjectIter lists the filesystem lazily: the walk happens inside the
// range, so no request is made until the first iteration and a stat or walk
// error surfaces through the sequence like a provider-backed iterator's
// error does.
func (l *localClient) NewObjectIter(_ context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		entries, err := listLocalPrefix(prefix, recursive)
		if err != nil {
			yield(ObjectAttr{}, err)
			return
		}
		for _, entry := range entries {
			if !yield(entry, nil) {
				return
			}
		}
	}
}

// listLocalPrefix lists the objects under prefix. A prefix that does not
// exist lists as empty, matching the provider-backed behavior of listing an
// absent key space.
func listLocalPrefix(prefix string, recursive bool) ([]ObjectAttr, error) {
	// check if prefix is a file
	info, err := os.Stat(prefix)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("storage: local list prefix stat: %w", err)
	}

	// if prefix is a file, list it directly
	if !info.IsDir() {
		return []ObjectAttr{{Key: prefix, Length: info.Size()}}, nil
	}

	if recursive {
		return listRecursive(prefix)
	}
	return listNonRecursive(prefix)
}

func listRecursive(prefix string) ([]ObjectAttr, error) {
	var entries []ObjectAttr
	err := filepath.Walk(prefix, func(path string, info os.FileInfo, err error) error {
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}

		if info.IsDir() {
			return nil
		}

		entries = append(entries, ObjectAttr{Key: path, Length: info.Size()})

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("storage: local list prefix recursive: %w", err)
	}
	return entries, nil
}

func listNonRecursive(prefix string) ([]ObjectAttr, error) {
	infos, err := os.ReadDir(prefix)
	if err != nil {
		return nil, fmt.Errorf("storage: local list prefix non recursive: %w", err)
	}

	entries := make([]ObjectAttr, 0, len(infos))
	for _, info := range infos {
		var size int64
		if !info.IsDir() {
			stat, err := os.Stat(filepath.Join(prefix, info.Name()))
			if err != nil {
				return nil, fmt.Errorf("storage: local list prefix: %w", err)
			}
			size = stat.Size()
		}
		entries = append(entries, ObjectAttr{Key: filepath.Join(prefix, info.Name()), Length: size})
	}
	return entries, nil
}

func (l *localClient) DeleteObject(_ context.Context, key string) error {
	if err := os.Remove(key); err != nil {
		return wrapObjectErr("local delete object", err, errors.Is(err, fs.ErrNotExist))
	}
	return nil
}

// cleanEmptyPrefix removes empty directories under prefix bottom-up, including
// prefix itself when it is an empty directory. Non-empty directories are left
// intact, symlinks are not traversed, and a missing prefix is a no-op.
func (l *localClient) cleanEmptyPrefix(ctx context.Context, prefix string) error {
	root := filepath.Clean(prefix)
	info, err := os.Lstat(root)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("storage: local clean empty prefix stat: %w", err)
	}
	if !info.IsDir() {
		return nil
	}

	var dirs []string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if os.IsNotExist(walkErr) {
			return nil
		}
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			dirs = append(dirs, path)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("storage: local clean empty prefix walk: %w", err)
	}

	// WalkDir visits parents before children, so reverse order removes the
	// deepest directories first. os.Remove only removes empty directories, so
	// anything that became non-empty concurrently is left untouched.
	for _, dir := range slices.Backward(dirs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := os.Remove(dir)
		if err == nil || os.IsNotExist(err) {
			continue
		}
		if entries, readErr := os.ReadDir(dir); readErr == nil && len(entries) > 0 {
			continue
		}
		return fmt.Errorf("storage: local clean empty prefix remove %s: %w", dir, err)
	}

	return nil
}

func (l *localClient) BucketExist(_ context.Context, _ string) (bool, error) {
	return true, nil
}

func (l *localClient) CreateBucket(_ context.Context) error {
	return nil
}

var _ Copier = (*localCopier)(nil)

const _localCopyBufSize = 1 << 20 // 1 MiB

var localCopyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, _localCopyBufSize)
		return &buf
	},
}

// localCopier copies files directly on the local filesystem while honoring
// context cancellation, preserving directory and file permission modes, and
// rolling back partial files and byte counts on failure.
type localCopier struct {
	src    *localClient
	dest   *localClient
	sem    *semaphore.Weighted
	logger *zap.Logger
}

func newLocalCopier(src, dest *localClient, concurrency int) *localCopier {
	if concurrency <= 0 {
		concurrency = _defaultCopyConcurrency
	}
	return &localCopier{
		src:  src,
		dest: dest,
		sem:  semaphore.NewWeighted(int64(concurrency)),
		logger: log.L().With(
			zap.String("src", src.config.Bucket),
			zap.String("dest", dest.config.Bucket),
			zap.String("copier", "local"),
		),
	}
}

func (c *localCopier) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
	var o CopyOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, subCtx := errgroup.WithContext(innerCtx)

	// Keep input order to preserve directory and disk locality on local filesystems.
	var acquireErr error
	for _, attr := range attrs {
		if attr.Src.IsEmpty() && strings.HasSuffix(attr.Src.Key, "/") {
			continue
		}
		if err := c.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		g.Go(func() error {
			defer c.sem.Release(1)
			return c.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := g.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: local copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (c *localCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
	var o CopyOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, subCtx := errgroup.WithContext(innerCtx)

	var iterErr, acquireErr error
	for src, err := range c.src.NewObjectIter(subCtx, srcPrefix, true) {
		if err != nil {
			iterErr = fmt.Errorf("storage: local copier iter object: %w", err)
			cancel()
			break
		}
		if src.IsEmpty() && strings.HasSuffix(src.Key, "/") {
			continue
		}
		if err := c.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		attr := CopyAttr{Src: src, DestKey: strings.Replace(src.Key, srcPrefix, destPrefix, 1)}
		g.Go(func() error {
			defer c.sem.Release(1)
			return c.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := g.Wait()
	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		return waitErr
	}
	if iterErr != nil {
		return iterErr
	}
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: local copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (c *localCopier) copyOne(ctx context.Context, copyAttr CopyAttr, copied *atomic.Int64) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("storage: local copier: %w", err)
	}

	c.logger.Debug("copy object", zap.String("src_key", copyAttr.Src.Key), zap.String("dest_key", copyAttr.DestKey))

	srcDirInfo, err := os.Stat(filepath.Dir(copyAttr.Src.Key))
	if err != nil {
		return wrapObjectErr("local copier stat src parent dir", err, errors.Is(err, fs.ErrNotExist))
	}

	src, err := os.Open(copyAttr.Src.Key)
	if err != nil {
		return wrapObjectErr("local copier open src file", err, errors.Is(err, fs.ErrNotExist))
	}
	defer src.Close()

	srcStat, err := src.Stat()
	if err != nil {
		return fmt.Errorf("storage: local copier stat src file: %w", err)
	}

	if destStat, statErr := os.Stat(copyAttr.DestKey); statErr == nil && os.SameFile(srcStat, destStat) {
		return fmt.Errorf("storage: local copier src %s and dest %s refer to the same file", copyAttr.Src.Key, copyAttr.DestKey)
	}

	if err := os.MkdirAll(filepath.Dir(copyAttr.DestKey), srcDirInfo.Mode()); err != nil {
		return fmt.Errorf("storage: local copier create dest parent dir: %w", err)
	}

	dest, err := os.Create(copyAttr.DestKey)
	if err != nil {
		return fmt.Errorf("storage: local copier create dest file: %w", err)
	}

	written, copyErr := c.copyData(ctx, dest, src, copied)
	if copyErr == nil {
		if chmodErr := dest.Chmod(srcStat.Mode()); chmodErr != nil {
			copyErr = fmt.Errorf("storage: local copier chmod dest file: %w", chmodErr)
		}
	}
	if closeErr := dest.Close(); copyErr == nil && closeErr != nil {
		copyErr = fmt.Errorf("storage: local copier close dest file: %w", closeErr)
	}
	if copyErr != nil {
		if written > 0 && copied != nil {
			copied.Add(-written)
		}
		_ = os.Remove(copyAttr.DestKey)
		return copyErr
	}

	return nil
}

func (c *localCopier) copyData(ctx context.Context, dest io.Writer, src io.Reader, copied *atomic.Int64) (int64, error) {
	bufp := localCopyBufPool.Get().(*[]byte)
	defer localCopyBufPool.Put(bufp)
	buf := *bufp

	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return written, fmt.Errorf("storage: local copier copy file: %w", err)
		}

		nr, readErr := src.Read(buf)
		if nr > 0 {
			nw, writeErr := dest.Write(buf[:nr])
			if nw > 0 {
				written += int64(nw)
				if copied != nil {
					copied.Add(int64(nw))
				}
			}
			if writeErr != nil {
				return written, fmt.Errorf("storage: local copier write dest file: %w", writeErr)
			}
			if nw != nr {
				return written, fmt.Errorf("storage: local copier write dest file: %w", io.ErrShortWrite)
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if err := ctx.Err(); err != nil {
					return written, fmt.Errorf("storage: local copier copy file: %w", err)
				}
				return written, nil
			}
			return written, fmt.Errorf("storage: local copier read src file: %w", readErr)
		}
	}
}
