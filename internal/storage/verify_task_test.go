package storage

import (
	"context"
	"fmt"
	"iter"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestVerifyPrefixTask_Execute(t *testing.T) {
	manyExpected := make(map[string]int64, _missingSampleSize+3)
	for i := range _missingSampleSize + 3 {
		manyExpected[fmt.Sprintf("dest/%d", i)] = 1
	}

	tests := []struct {
		name     string
		iter     iter.Seq2[ObjectAttr, error] // nil means NewObjectIter must not be called
		expected map[string]int64
		wantErr  string
		checkErr func(t *testing.T, err error)
	}{
		{
			name: "AllPresent",
			iter: NewMockObjectIterator([]ObjectAttr{
				{Key: "dest/a", Length: 1},
				{Key: "dest/b", Length: 2},
			}),
			expected: map[string]int64{"dest/a": 1, "dest/b": 2},
		},
		{
			name: "ExtraObjectsIgnored",
			iter: NewMockObjectIterator([]ObjectAttr{
				{Key: "dest/a", Length: 1},
				{Key: "dest/extra", Length: 9},
			}),
			expected: map[string]int64{"dest/a": 1},
		},
		{
			name:     "SizeMismatch",
			iter:     NewMockObjectIterator([]ObjectAttr{{Key: "dest/a", Length: 3}}),
			expected: map[string]int64{"dest/a": 1},
			wantErr:  "size mismatch",
		},
		{
			name:     "Missing",
			iter:     NewMockObjectIterator([]ObjectAttr{{Key: "dest/a", Length: 1}}),
			expected: map[string]int64{"dest/a": 1, "dest/b": 2},
			wantErr:  "missing",
			checkErr: func(t *testing.T, err error) {
				assert.ErrorContains(t, err, "dest/b")
			},
		},
		{
			name:     "ManyMissingSampleCapped",
			iter:     NewMockObjectIterator(nil),
			expected: manyExpected,
			wantErr:  fmt.Sprintf("%d objects missing", _missingSampleSize+3),
			checkErr: func(t *testing.T, err error) {
				_, after, ok := strings.Cut(err.Error(), "[")
				require.True(t, ok, "expected bracketed sample in %q", err.Error())
				sample, _, ok := strings.Cut(after, "]")
				require.True(t, ok, "expected closing bracket in %q", err.Error())
				assert.Len(t, strings.Split(sample, ", "), _missingSampleSize)
			},
		},
		{
			// No NewObjectIter expectation: an empty expected set must not call the API.
			name:     "EmptyExpectedSkipsList",
			expected: map[string]int64{},
		},
		{
			name:     "IterError",
			iter:     seqFailing(assert.AnError),
			expected: map[string]int64{"dest/a": 1},
			wantErr:  "iter object",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := NewMockClient(t)
			if tt.iter != nil {
				cli.EXPECT().
					NewObjectIter(mock.Anything, "dest/", true).
					Return(tt.iter).Once()
			}

			task := NewVerifyPrefixTask(VerifyPrefixOpt{
				Cli:      cli,
				Prefix:   "dest/",
				Expected: tt.expected,
			})
			err := task.Execute(context.Background())
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, tt.wantErr)
			if tt.checkErr != nil {
				tt.checkErr(t, err)
			}
		})
	}
}

func TestExpectedDestObjects(t *testing.T) {
	t.Run("MapsKeysAndSkipsDirMarkers", func(t *testing.T) {
		cli := NewMockClient(t)
		objs := []ObjectAttr{
			{Key: "src/a", Length: 1},
			{Key: "src/sub/b", Length: 2},
			{Key: "src/dir/", Length: 0}, // directory marker, must be skipped
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "src/", true).
			Return(NewMockObjectIterator(objs)).Once()

		expected, err := ExpectedDestObjects(context.Background(), cli, "src/", "dest/")
		require.NoError(t, err)
		assert.Equal(t, map[string]int64{"dest/a": 1, "dest/sub/b": 2}, expected)
	})

	t.Run("IterError", func(t *testing.T) {
		cli := NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "src/", true).
			Return(seqFailingAfter([]ObjectAttr{{Key: "src/a", Length: 1}}, assert.AnError)).Once()

		_, err := ExpectedDestObjects(context.Background(), cli, "src/", "dest/")
		assert.ErrorContains(t, err, "list prefix")
	})
}
