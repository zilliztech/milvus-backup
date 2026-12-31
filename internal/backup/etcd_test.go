package backup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/collref"
)

// fakeKV implements etcdReader with an in-memory map for exact and prefix Get
// and a healthy Status. Any other method would panic via the embedded nil
// interface, surfacing accidental use.
type fakeKV struct {
	clientv3.KV

	data map[string][]byte

	// gotKeys records every key or prefix asked for, so a test can assert which
	// collections were read rather than only what came back.
	gotKeys []string
}

func (f *fakeKV) Get(_ context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	f.gotKeys = append(f.gotKeys, key)

	resp := &clientv3.GetResponse{}
	if clientv3.OpGet(key, opts...).IsOptsWithPrefix() {
		for k, v := range f.data {
			if strings.HasPrefix(k, key) {
				resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{Key: []byte(k), Value: v})
			}
		}
		return resp, nil
	}

	if v, ok := f.data[key]; ok {
		resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{Key: []byte(key), Value: v})
	}
	return resp, nil
}

func (f *fakeKV) Status(context.Context, string) (*clientv3.StatusResponse, error) {
	return &clientv3.StatusResponse{}, nil
}

// blockingEtcd stands in for an endpoint that accepts the connection and then
// never answers -- the failure mode reported in #1216. Every call returns only
// when the caller's context is done, so a test that finishes proves the caller
// imposed a deadline of its own.
type blockingEtcd struct{ clientv3.KV }

func (b *blockingEtcd) Get(ctx context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (b *blockingEtcd) Status(ctx context.Context, _ string) (*clientv3.StatusResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// downEtcd fails every call immediately, as an endpoint that is not listening at
// all would.
type downEtcd struct{ clientv3.KV }

func (d *downEtcd) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return nil, errors.New("connection refused")
}

func (d *downEtcd) Status(context.Context, string) (*clientv3.StatusResponse, error) {
	return nil, errors.New("connection refused")
}

// oneUpEtcd answers only for upEndpoint, as a cluster with one down member does.
type oneUpEtcd struct {
	clientv3.KV

	upEndpoint string
}

func (o *oneUpEtcd) Status(_ context.Context, endpoint string) (*clientv3.StatusResponse, error) {
	if endpoint != o.upEndpoint {
		return nil, errors.New("connection refused")
	}
	return &clientv3.StatusResponse{}, nil
}

func TestEtcdMeta_Probe(t *testing.T) {
	t.Run("Reachable", func(t *testing.T) {
		etcd := newEtcdMeta(&fakeKV{}, []string{"localhost:2379"})
		assert.NoError(t, etcd.probe(context.Background()))
	})

	t.Run("OneReachableMemberIsEnough", func(t *testing.T) {
		etcd := newEtcdMeta(&oneUpEtcd{upEndpoint: "b:2379"}, []string{"a:2379", "b:2379"})
		assert.NoError(t, etcd.probe(context.Background()))
	})

	t.Run("UnreachableNamesEveryEndpoint", func(t *testing.T) {
		etcd := newEtcdMeta(&downEtcd{}, []string{"a:2379", "b:2379"})

		err := etcd.probe(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "a:2379")
		assert.Contains(t, err.Error(), "b:2379")
	})

	t.Run("SilentEndpointDoesNotBlock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			etcd := newEtcdMeta(&blockingEtcd{}, []string{"127.0.0.1:2379"})

			start := time.Now()
			err := etcd.probe(context.Background())
			require.Error(t, err)
			assert.Equal(t, _etcdRequestTimeout, time.Since(start))
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Contains(t, err.Error(), "127.0.0.1:2379")
		})
	})

	t.Run("NoEndpoint", func(t *testing.T) {
		etcd := newEtcdMeta(&fakeKV{}, nil)
		assert.ErrorContains(t, etcd.probe(context.Background()), "no etcd endpoint configured")
	})
}

func TestEtcdMeta_Get(t *testing.T) {
	t.Run("ExactKeyMatch", func(t *testing.T) {
		kv := &fakeKV{data: map[string][]byte{
			"by-dev/meta/root-coord/database/collection-info/1/1":  []byte("coll1"),
			"by-dev/meta/root-coord/database/collection-info/1/10": []byte("coll10"),
		}}
		etcd := newEtcdMeta(kv, []string{"127.0.0.1:2379"})

		resp, err := etcd.get(context.Background(), "by-dev/meta/root-coord/database/collection-info/1/1")
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		assert.Equal(t, []byte("coll1"), resp.Kvs[0].Value)
	})

	t.Run("SilentEndpointDoesNotBlock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			etcd := newEtcdMeta(&blockingEtcd{}, []string{"127.0.0.1:2379"})

			start := time.Now()
			_, err := etcd.get(context.Background(), "by-dev/meta/root-coord/database/collection-info/1/1")
			require.Error(t, err)
			assert.Equal(t, _etcdRequestTimeout, time.Since(start))
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Contains(t, err.Error(), "127.0.0.1:2379")
			assert.Contains(t, err.Error(), "by-dev/meta/root-coord/database/collection-info/1/1")
		})
	})
}

func TestEtcdMeta_GetPrefix(t *testing.T) {
	t.Run("SilentEndpointDoesNotBlock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			etcd := newEtcdMeta(&blockingEtcd{}, []string{"127.0.0.1:2379"})

			start := time.Now()
			_, err := etcd.getPrefix(context.Background(), "by-dev/meta/field-index/1/")
			require.Error(t, err)
			assert.Equal(t, _etcdRequestTimeout, time.Since(start))
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Contains(t, err.Error(), "127.0.0.1:2379")
			assert.Contains(t, err.Error(), "by-dev/meta/field-index/1/")
		})
	})
}

// TestEtcdMeta_ProbeWithRealClient pins the premise of the fix: clientv3.New
// does not dial, so a client built against an address nothing listens on is
// returned without error and only the probe reports the endpoint as unreachable.
func TestEtcdMeta_ProbeWithRealClient(t *testing.T) {
	// Port 1 is privileged and never an etcd, so the connection is refused.
	const endpoint = "127.0.0.1:1"

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	require.NoError(t, err, "clientv3.New must not dial, otherwise the probe would be redundant")
	defer cli.Close()

	etcd := newEtcdMeta(cli, []string{endpoint})
	etcd.timeout = 100 * time.Millisecond

	start := time.Now()
	err = etcd.probe(context.Background())
	require.Error(t, err)
	assert.Less(t, time.Since(start), time.Second)
	assert.Contains(t, err.Error(), endpoint)
}

func mustMarshalFieldIndex(t *testing.T, idx *indexpb.FieldIndex) []byte {
	data, err := proto.Marshal(idx)
	require.NoError(t, err)
	return data
}

func TestCollIndexExtraTaskExecute(t *testing.T) {
	const rootPath = "by-dev"

	newBuilder := func() *metaBuilder {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db1", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbName:         "db1",
			CollectionName: "coll1",
			IndexInfos:     []*backuppb.IndexInfo{{IndexId: 100, FieldName: "vec", IndexName: "vec_idx"}},
		}))

		return builder
	}

	t.Run("ScopesToBackupCollections", func(t *testing.T) {
		builder := newBuilder()
		kv := &fakeKV{data: map[string][]byte{
			// backed-up collection, matching index -> merged
			fmt.Sprintf("%s/meta/field-index/1/100", rootPath): mustMarshalFieldIndex(t, &indexpb.FieldIndex{
				IndexInfo:  &indexpb.IndexInfo{CollectionID: 1, IndexID: 100, FieldID: 5},
				CreateTime: 123,
			}),
			// deleted index of the backed-up collection -> skipped
			fmt.Sprintf("%s/meta/field-index/1/101", rootPath): mustMarshalFieldIndex(t, &indexpb.FieldIndex{
				IndexInfo: &indexpb.IndexInfo{CollectionID: 1, IndexID: 101},
				Deleted:   true,
			}),
			// index of a collection NOT in this backup -> must not be fetched,
			// otherwise it would have no matching IndexInfo and fail.
			fmt.Sprintf("%s/meta/field-index/999/200", rootPath): mustMarshalFieldIndex(t, &indexpb.FieldIndex{
				IndexInfo: &indexpb.IndexInfo{CollectionID: 999, IndexID: 200},
			}),
		}}

		task := newCollIndexExtraTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"localhost:2379"})}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		indexes := builder.collectionBackups[1].GetIndexInfos()
		require.Len(t, indexes, 1)
		assert.Equal(t, int64(5), indexes[0].GetFieldId())
		assert.Equal(t, uint64(123), indexes[0].GetCreateTime())
	})

	t.Run("UnreachableEtcdNamesEndpoint", func(t *testing.T) {
		etcd := newEtcdMeta(&downEtcd{}, []string{"127.0.0.1:2379"})

		task := newCollIndexExtraTask("task1", testClientsSlot(&runtimeClients{etcd: etcd}), rootPath, newBuilder())
		err := task.Execute(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "127.0.0.1:2379")
	})
}

func mustMarshalFieldSchema(t *testing.T, field *schemapb.FieldSchema) []byte {
	data, err := proto.Marshal(field)
	require.NoError(t, err)
	return data
}

func TestCollDynFieldTaskExecute(t *testing.T) {
	const rootPath = "by-dev"

	newBuilder := func() *metaBuilder {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db1", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbName:         "db1",
			CollectionName: "coll1",
			Schema:         &backuppb.CollectionSchema{EnableDynamicField: true},
		}))

		return builder
	}

	// The field key is "root-coord/fields/{collectionID}/{fieldID}", so the scan
	// is one read per backed-up collection. A collection outside the backup must
	// not be read at all: its fields would be fetched and discarded, and on a
	// large instance that is most of what comes back.
	t.Run("ScopesToBackupCollections", func(t *testing.T) {
		builder := newBuilder()
		kv := &fakeKV{data: map[string][]byte{
			fmt.Sprintf("%s/meta/root-coord/fields/1/100", rootPath): mustMarshalFieldSchema(t, &schemapb.FieldSchema{
				FieldID: 100, Name: "id",
			}),
			fmt.Sprintf("%s/meta/root-coord/fields/1/101", rootPath): mustMarshalFieldSchema(t, &schemapb.FieldSchema{
				FieldID: 101, Name: "$meta", IsDynamic: true, Nullable: true,
			}),
			// Not in this backup. Reading it would be waste, and its dynamic
			// field must not reach the meta builder.
			fmt.Sprintf("%s/meta/root-coord/fields/2/101", rootPath): mustMarshalFieldSchema(t, &schemapb.FieldSchema{
				FieldID: 101, Name: "$meta", IsDynamic: true,
			}),
		}}

		task := newCollDynFieldTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"127.0.0.1:2379"})}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		require.Len(t, kv.gotKeys, 1)
		assert.Equal(t, fmt.Sprintf("%s/meta/root-coord/fields/1/", rootPath), kv.gotKeys[0])

		colls := builder.data.GetCollectionBackups()
		require.Len(t, colls, 1)
		fields := colls[0].GetSchema().GetFields()
		require.Len(t, fields, 1)
		assert.Equal(t, "$meta", fields[0].GetName())
		assert.True(t, fields[0].GetNullable())
	})

	t.Run("UnreachableEtcdNamesEndpoint", func(t *testing.T) {
		etcd := newEtcdMeta(&downEtcd{}, []string{"127.0.0.1:2379"})

		task := newCollDynFieldTask("task1", testClientsSlot(&runtimeClients{etcd: etcd}), rootPath, newBuilder())
		err := task.Execute(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "127.0.0.1:2379")
	})
}

func mustMarshalCollectionInfo(t *testing.T, info *etcdpb.CollectionInfo) []byte {
	t.Helper()
	data, err := proto.Marshal(info)
	require.NoError(t, err)
	return data
}

func TestCollSchemaVersionTaskExecute(t *testing.T) {
	const rootPath = "by-dev"

	t.Run("BackfillsZeroVersionAndSkipsNonzero", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "coll_zero"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll_zero",
			Schema:         &backuppb.CollectionSchema{Name: "coll_zero", Version: 0},
		}))
		require.NoError(t, builder.addCollection(collref.New("default", "coll_already_set"), &backuppb.CollectionBackupInfo{
			CollectionId:   2,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll_already_set",
			Schema:         &backuppb.CollectionSchema{Name: "coll_already_set", Version: 5},
		}))
		require.NoError(t, builder.addCollection(collref.New("db2", "coll_custom_db"), &backuppb.CollectionBackupInfo{
			CollectionId:   10,
			DbId:           2,
			DbName:         "db2",
			CollectionName: "coll_custom_db",
			Schema:         &backuppb.CollectionSchema{Name: "coll_custom_db", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/1", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     1,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "coll_zero", Version: 3},
			}),
			// Must not be queried because coll 2 already has Version=5.
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/2", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     2,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "coll_already_set", Version: 99},
			}),
			// Exact-key check: coll 10 in db 1 must not collide with coll 1 in db 1.
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/10", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     10,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "other_coll", Version: 88},
			}),
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/2/10", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     10,
				DbId:   2,
				Schema: &schemapb.CollectionSchema{Name: "coll_custom_db", Version: 7},
			}),
		}}

		task := newCollSchemaVersionTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"127.0.0.1:2379"})}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		assert.Equal(t, []string{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/1", rootPath),
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/2/10", rootPath),
		}, kv.gotKeys)
		assert.Equal(t, int32(3), builder.collectionBackups[1].GetSchema().GetVersion())
		assert.Equal(t, int32(5), builder.collectionBackups[2].GetSchema().GetVersion())
		assert.Equal(t, int32(7), builder.collectionBackups[10].GetSchema().GetVersion())
	})

	t.Run("FallbackToLegacyCollectionKeyForDefaultDB", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "legacy_coll"), &backuppb.CollectionBackupInfo{
			CollectionId:   100,
			DbId:           0,
			DbName:         "default",
			CollectionName: "legacy_coll",
			Schema:         &backuppb.CollectionSchema{Name: "legacy_coll", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{
			// Default db key holds a legacy tombstone; must fall back to root-coord/collection/{id}.
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/100", rootPath): _etcdTombstone,
			fmt.Sprintf("%s/meta/root-coord/collection/100", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     100,
				Schema: &schemapb.CollectionSchema{Name: "legacy_coll", Version: 4},
			}),
		}}

		task := newCollSchemaVersionTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"127.0.0.1:2379"})}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		assert.Equal(t, []string{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/100", rootPath),
			fmt.Sprintf("%s/meta/root-coord/collection/100", rootPath),
		}, kv.gotKeys)
		assert.Equal(t, int32(4), builder.collectionBackups[100].GetSchema().GetVersion())
	})

	t.Run("MissingCollectionInfoKeepsZero", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db2", "missing"), &backuppb.CollectionBackupInfo{
			CollectionId:   200,
			DbId:           2,
			DbName:         "db2",
			CollectionName: "missing",
			Schema:         &backuppb.CollectionSchema{Name: "missing", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{}}
		task := newCollSchemaVersionTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"127.0.0.1:2379"})}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		assert.Equal(t, int32(0), builder.collectionBackups[200].GetSchema().GetVersion())
	})

	t.Run("SkipsEtcdWhenAllVersionsAlreadyPopulated", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll1",
			Schema:         &backuppb.CollectionSchema{Name: "coll1", Version: 2},
		}))

		kv := &fakeKV{data: map[string][]byte{}}
		task := newCollSchemaVersionTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"127.0.0.1:2379"})}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))
		assert.Empty(t, kv.gotKeys)
	})

	t.Run("InvalidProtoReturnsError", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db2", "corrupt"), &backuppb.CollectionBackupInfo{
			CollectionId:   300,
			DbId:           2,
			DbName:         "db2",
			CollectionName: "corrupt",
			Schema:         &backuppb.CollectionSchema{Name: "corrupt", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/2/300", rootPath): []byte("not-a-valid-proto"),
		}}
		task := newCollSchemaVersionTask("task1", testClientsSlot(&runtimeClients{etcd: newEtcdMeta(kv, []string{"127.0.0.1:2379"})}), rootPath, builder)
		err := task.Execute(context.Background())
		assert.ErrorContains(t, err, "unmarshal collection info")
	})

	t.Run("UnreachableEtcdNamesEndpoint", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll1",
			Schema:         &backuppb.CollectionSchema{Name: "coll1", Version: 0},
		}))

		etcd := newEtcdMeta(&downEtcd{}, []string{"127.0.0.1:2379"})
		task := newCollSchemaVersionTask("task1", testClientsSlot(&runtimeClients{etcd: etcd}), rootPath, builder)
		err := task.Execute(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "127.0.0.1:2379")
	})
}
