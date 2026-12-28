package ui

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/task"
)

type errWriter struct {
	err error
}

func (e errWriter) Write([]byte) (int, error) {
	return 0, e.err
}

func TestFormatPlan(t *testing.T) {
	cases := []struct {
		name string
		snap task.NodeSnapshot
		want string
	}{
		{
			name: "EmptySnapshot",
			snap: task.NodeSnapshot{},
			want: "",
		},
		{
			name: "SingleLeafWithoutDesc",
			snap: task.NodeSnapshot{
				Name: "delete",
				Kind: task.KindLeaf,
			},
			want: "Delete\n",
		},
		{
			name: "SingleLeafWithDesc",
			snap: task.NodeSnapshot{
				Name: "delete",
				Kind: task.KindLeaf,
				Desc: "prefix=s3://my-bucket/root/my_backup/",
			},
			want: "Delete (prefix=s3://my-bucket/root/my_backup/)\n",
		},
		{
			name: "SerialPlanWithSetupAndTeardown",
			snap: task.NodeSnapshot{
				Name: "migrate",
				Kind: task.KindSerial,
				Desc: "backup=my_backup",
				Children: []task.NodeSnapshot{
					{Name: "apply-volume", Kind: task.KindLeaf, Role: task.RoleSetup, Desc: "cluster=in01-abc"},
					{Name: "upload", Kind: task.KindLeaf, Desc: "src=s3://my-bucket/root/my_backup/, mode=streaming, concurrency=4"},
					{Name: "start-migrate", Kind: task.KindLeaf, Desc: "cluster=in01-abc"},
					{Name: "close-clients", Kind: task.KindLeaf, Role: task.RoleTeardown},
				},
			},
			want: "Migrate [serial] (backup=my_backup)\n" +
				"├── [setup] Apply Volume (cluster=in01-abc)\n" +
				"├── Upload (src=s3://my-bucket/root/my_backup/, mode=streaming, concurrency=4)\n" +
				"├── Start Migrate (cluster=in01-abc)\n" +
				"└── [teardown] Close Clients\n",
		},
		{
			name: "SerialPlan",
			snap: task.NodeSnapshot{
				Name: "migrate",
				Kind: task.KindSerial,
				Desc: "backup=my_backup",
				Children: []task.NodeSnapshot{
					{Name: "apply-volume", Kind: task.KindLeaf, Desc: "cluster=in01-abc"},
					{Name: "upload", Kind: task.KindLeaf, Desc: "src=s3://my-bucket/root/my_backup/, mode=streaming, concurrency=4"},
					{Name: "start-migrate", Kind: task.KindLeaf, Desc: "cluster=in01-abc"},
				},
			},
			want: "Migrate [serial] (backup=my_backup)\n" +
				"├── Apply Volume (cluster=in01-abc)\n" +
				"├── Upload (src=s3://my-bucket/root/my_backup/, mode=streaming, concurrency=4)\n" +
				"└── Start Migrate (cluster=in01-abc)\n",
		},
		{
			name: "NestedSerialParallelAcronymsAndQualifiedIdentifiers",
			snap: task.NodeSnapshot{
				Name: "restore",
				Kind: task.KindSerial,
				Children: []task.NodeSnapshot{
					{Name: "restore-db", Kind: task.KindLeaf, Desc: "dbs=default"},
					{Name: "restore-rbac", Kind: task.KindLeaf},
					{
						Name: "collections",
						Kind: task.KindParallel,
						Children: []task.NodeSnapshot{
							{
								Name: "coll:db.my-orders_v2",
								Kind: task.KindSerial,
								Children: []task.NodeSnapshot{
									{Name: "coll-ddl", Kind: task.KindLeaf},
									{
										Name: "partitions",
										Kind: task.KindParallel,
										Children: []task.NodeSnapshot{
											{Name: "part:2026-q4", Kind: task.KindLeaf, Desc: "2 segments"},
											{Name: "part:p2", Kind: task.KindLeaf, Desc: "1 segment"},
										},
									},
									{Name: "import-global-l0", Kind: task.KindLeaf},
								},
							},
							{
								Name: "coll:db.users",
								Kind: task.KindSerial,
								Children: []task.NodeSnapshot{
									{Name: "coll-ddl", Kind: task.KindLeaf},
								},
							},
						},
					},
					{Name: "empty-post", Kind: task.KindParallel},
				},
			},
			want: "Restore [serial]\n" +
				"├── Restore DB (dbs=default)\n" +
				"├── Restore RBAC\n" +
				"├── Collections [parallel]\n" +
				"│   ├── Coll: db.my-orders_v2 [serial]\n" +
				"│   │   ├── Coll DDL\n" +
				"│   │   ├── Partitions [parallel]\n" +
				"│   │   │   ├── Part: 2026-q4 (2 segments)\n" +
				"│   │   │   └── Part: p2 (1 segment)\n" +
				"│   │   └── Import Global L0\n" +
				"│   └── Coll: db.users [serial]\n" +
				"│       └── Coll DDL\n" +
				"└── Empty Post [parallel]\n",
		},
		{
			name: "NormalizesWhitespaceInDesc",
			snap: task.NodeSnapshot{
				Name: "step",
				Kind: task.KindLeaf,
				Desc: "  line1\r\nline2\n  ",
			},
			want: "Step (line1 line2)\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, FormatPlan(tc.snap))
		})
	}
}

func TestWritePlan(t *testing.T) {
	t.Run("WritesFormattedPlan", func(t *testing.T) {
		var buf bytes.Buffer
		snap := task.NodeSnapshot{
			Name: "delete",
			Kind: task.KindLeaf,
			Desc: "prefix=s3://my-bucket/root/my_backup/",
		}
		require.NoError(t, WritePlan(&buf, snap))
		assert.Equal(t, "Delete (prefix=s3://my-bucket/root/my_backup/)\n", buf.String())
	})

	t.Run("PropagatesWriteError", func(t *testing.T) {
		wantErr := errors.New("broken pipe")
		err := WritePlan(errWriter{err: wantErr}, task.NodeSnapshot{Name: "delete", Kind: task.KindLeaf})
		assert.ErrorIs(t, err, wantErr)
	})
}
