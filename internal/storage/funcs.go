package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

const _deleteConcurrent = 10

func Size(ctx context.Context, cli Client, prefix string) (int64, error) {
	var total int64
	for attr, err := range cli.NewObjectIter(ctx, prefix, true) {
		if err != nil {
			return 0, fmt.Errorf("storage: size list prefix: %w", err)
		}
		total += attr.Length
	}

	return total, nil
}

// ExpectedDestObjects lists srcPrefix on src and returns the destination keys
// (mapped by replacing srcPrefix with destPrefix, matching CopyPrefixTask) to
// their sizes. The result feeds VerifyPrefixTask to verify a prefix copy.
// Directory markers (empty objects whose key ends with "/") are skipped,
// consistent with what CopyPrefixTask copies.
func ExpectedDestObjects(ctx context.Context, src Client, srcPrefix, destPrefix string) (map[string]int64, error) {
	expected := make(map[string]int64)
	for attr, err := range src.NewObjectIter(ctx, srcPrefix, true) {
		if err != nil {
			return nil, fmt.Errorf("storage: expected dest objects list prefix: %w", err)
		}
		if attr.Length == 0 && strings.HasSuffix(attr.Key, "/") {
			continue
		}
		destKey := strings.Replace(attr.Key, srcPrefix, destPrefix, 1)
		expected[destKey] = attr.Length
	}

	return expected, nil
}

// DeletePrefix deletes every object under prefix (and prunes empty directories
// on LocalClient) in a single listing pass without launching a separate
// progress-counting listing.
func DeletePrefix(ctx context.Context, cli Client, prefix string) error {
	if cli == nil {
		return errors.New("storage: delete prefix: nil client")
	}
	if prefix == "" {
		return errors.New("storage: delete prefix: prefix is empty")
	}

	if err := NewDeletePrefixTask(DeletePrefixOpt{Cli: cli, Prefix: prefix}).deleteObjects(ctx); err != nil {
		return err
	}

	if lc, ok := cli.(*LocalClient); ok && lc != nil {
		if err := newCleanEmptyDirsTask(lc, prefix).Execute(ctx); err != nil {
			return err
		}
	}

	return nil
}

func Exist(ctx context.Context, cli Client, prefix string) (bool, error) {
	for _, err := range cli.NewObjectIter(ctx, prefix, false) {
		if err != nil {
			return false, fmt.Errorf("storage: exist list prefix: %w", err)
		}
		// One yielded object is enough to prove existence; returning here
		// stops the listing through the sequence itself.
		return true, nil
	}
	return false, nil
}

func CreateBucketIfNotExist(ctx context.Context, cli Client, prefix string) error {
	exist, err := cli.BucketExist(ctx, prefix)
	if err != nil {
		return fmt.Errorf("storage: create bucket if not exist: %w", err)
	}

	if exist {
		return nil
	}

	if err := cli.CreateBucket(ctx); err != nil {
		return fmt.Errorf("storage: create bucket if not exist: %w", err)
	}

	return nil
}

func Read(ctx context.Context, cli Client, key string) ([]byte, error) {
	obj, err := cli.GetObject(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("storage: read to byte slice get object: %w", err)
	}
	defer obj.Body.Close()

	byts, err := io.ReadAll(obj.Body)
	if err != nil {
		return nil, fmt.Errorf("storage: read to byte slice read all: %w", err)
	}

	return byts, nil
}

func Write(ctx context.Context, cli Client, key string, body []byte) error {
	i := UploadObjectInput{Key: key, Body: bytes.NewReader(body), Size: int64(len(body))}
	if err := cli.UploadObject(ctx, i); err != nil {
		return fmt.Errorf("storage: write from byte slice upload object: %w", err)
	}

	return nil
}
