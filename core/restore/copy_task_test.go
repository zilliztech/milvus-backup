package restore

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

func TestDestKey(t *testing.T) {
	// a non-local target keeps the key as-is, whatever the root path says
	minio := newTestStorageClient(t, cfg.ProviderMinio)
	assert.Equal(t, "restore-temp-1/", destKey(minio, "/data", "restore-temp-1/"))

	// a local target resolves against the directory milvus-backup writes to,
	// keeping the key's trailing slash for the prefix replacement on copy
	local := newTestStorageClient(t, cfg.ProviderLocal)
	assert.Equal(t, "/data/restore-temp-1/", destKey(local, "/data", "restore-temp-1/"))
	assert.Equal(t, "/data/insert", destKey(local, "/data", "insert"))

	assert.Equal(t, "", destKey(local, "/data", ""))
}
