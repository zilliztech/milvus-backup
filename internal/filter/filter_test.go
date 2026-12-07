package filter

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/collref"
)

type fakeLister struct {
	dbs             []string
	colls           map[string][]string
	listDBErr       error
	listCollsErr    error
	listDBCalls     int
	listCollsCalled []string
}

func (f *fakeLister) ListDatabases(_ context.Context) ([]string, error) {
	f.listDBCalls++
	if f.listDBErr != nil {
		return nil, f.listDBErr
	}
	return f.dbs, nil
}

func (f *fakeLister) ListCollections(_ context.Context, db string) ([]string, error) {
	f.listCollsCalled = append(f.listCollsCalled, db)
	if f.listCollsErr != nil {
		return nil, f.listCollsErr
	}
	return f.colls[db], nil
}

func TestFromDBColls(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		s, err := FromDBColls(nil)
		require.NoError(t, err)
		assert.Equal(t, Spec{}, s)
	})

	t.Run("Normal", func(t *testing.T) {
		got, err := FromDBColls(map[string][]string{
			"db1": {"*"},
			"db2": {"coll1", "coll2"},
			"db3": {},
		})
		require.NoError(t, err)

		want, err := Parse("db1.*,db2.coll1,db2.coll2,db3.")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("ConflictingWildcard", func(t *testing.T) {
		_, err := FromDBColls(map[string][]string{"db1": {"*", "coll1"}})
		assert.ErrorContains(t, err, "conflicting wildcard")
	})

	t.Run("InvalidNames", func(t *testing.T) {
		_, err := FromDBColls(map[string][]string{"": {"coll1"}})
		assert.Error(t, err)

		_, err = FromDBColls(map[string][]string{"db1": {"bad.name"}})
		assert.Error(t, err)
	})
}

func TestFromLegacyDBColls(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		s, err := FromLegacyDBColls(nil)
		require.NoError(t, err)
		assert.Equal(t, Spec{}, s)
	})

	t.Run("EmptySliceMeansAllowAllAndEmptyDBKeyMeansDefault", func(t *testing.T) {
		got, err := FromLegacyDBColls(map[string][]string{
			"db1": {},
			"db2": {"coll1", "coll2"},
			"":    {"coll3"},
		})
		require.NoError(t, err)

		want, err := Parse("db1.*,db2.coll1,db2.coll2,default.coll3")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("DuplicateDefaultAndEmptyKey", func(t *testing.T) {
		_, err := FromLegacyDBColls(map[string][]string{
			"":        {"coll1"},
			"default": {"coll2"},
		})
		assert.ErrorContains(t, err, "duplicate database")
	})
}

func TestFromCollNames(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		s, err := FromCollNames(nil)
		require.NoError(t, err)
		assert.Equal(t, Spec{}, s)
	})

	t.Run("Normal", func(t *testing.T) {
		got, err := FromCollNames([]string{"coll1", "db2.coll2", "db2.coll3"})
		require.NoError(t, err)

		want, err := Parse("default.coll1,db2.coll2,db2.coll3")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("Invalid", func(t *testing.T) {
		_, err := FromCollNames([]string{"db1.coll1.coll2"})
		assert.Error(t, err)
	})
}

func TestParse(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		s, err := Parse("")
		require.NoError(t, err)
		assert.Equal(t, Spec{}, s)
	})

	t.Run("Normal", func(t *testing.T) {
		s, err := Parse("db1.*,db2.coll1,coll3,db3.")
		require.NoError(t, err)
		assert.True(t, s.AllowDB("db1"))
		assert.True(t, s.AllowName(collref.New("db1", "anything")))
		assert.True(t, s.AllowName(collref.New("db2", "coll1")))
		assert.False(t, s.AllowName(collref.New("db2", "coll2")))
		assert.True(t, s.AllowName(collref.New("default", "coll3")))
		assert.True(t, s.AllowDB("db3"))
		assert.False(t, s.AllowName(collref.New("db3", "anything")))
	})

	t.Run("MultipleCollectionsSameDB", func(t *testing.T) {
		s, err := Parse("db1.coll1,db1.coll2,coll3,default.coll4")
		require.NoError(t, err)
		assert.True(t, s.AllowName(collref.New("db1", "coll1")))
		assert.True(t, s.AllowName(collref.New("db1", "coll2")))
		assert.True(t, s.AllowName(collref.New("default", "coll3")))
		assert.True(t, s.AllowName(collref.New("default", "coll4")))
	})

	t.Run("DuplicateCollectionsSameDB", func(t *testing.T) {
		got, err := Parse("db1.coll1,db1.coll1,coll2,default.coll2")
		require.NoError(t, err)
		want, err := Parse("db1.coll1,default.coll2")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("ConflictingRules", func(t *testing.T) {
		cases := []struct {
			name string
			rule string
		}{
			{"AllowAllThenColl", "db1.*,db1.coll1"},
			{"EmptyDBThenColl", "db1.,db1.coll1"},
			{"DefaultAllowAllThenImplicitColl", "default.*,coll1"},
			{"DefaultEmptyDBThenImplicitColl", "default.,coll1"},
			{"CollThenAllowAll", "db1.coll1,db1.*"},
			{"CollThenEmptyDB", "db1.coll1,db1."},
			{"ImplicitCollThenDefaultAllowAll", "coll1,default.*"},
			{"ImplicitCollThenDefaultEmptyDB", "coll1,default."},
			{"AllowAllThenEmptyDB", "db1.*,db1."},
			{"EmptyDBThenAllowAll", "db1.,db1.*"},
			{"DuplicateAllowAll", "db1.*,db1.*"},
			{"DuplicateEmptyDB", "db1.,db1."},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Parse(tc.rule)
				assert.ErrorContains(t, err, "conflicting rule")
			})
		}
	})

	t.Run("Invalid", func(t *testing.T) {
		for _, bad := range []string{"db1.*.,db2.coll1", ".coll1", "db-1.coll1", "db1.coll-1", ","} {
			_, err := Parse(bad)
			assert.Error(t, err, "input: %q", bad)
		}
	})
}

func TestSpec_AllowDBAndAllowName(t *testing.T) {
	t.Run("ZeroValueAllowsAll", func(t *testing.T) {
		var s Spec
		assert.True(t, s.AllowDB("db1"))
		assert.True(t, s.AllowName(collref.New("db1", "coll1")))
	})

	t.Run("Filtered", func(t *testing.T) {
		s, err := Parse("db1.*,db2.coll1,db3.")
		require.NoError(t, err)

		assert.True(t, s.AllowDB("db1"))
		assert.True(t, s.AllowDB("db2"))
		assert.True(t, s.AllowDB("db3"))
		assert.False(t, s.AllowDB("db4"))

		assert.True(t, s.AllowName(collref.New("db1", "coll1")))
		assert.True(t, s.AllowName(collref.New("db2", "coll1")))
		assert.False(t, s.AllowName(collref.New("db2", "coll2")))
		assert.False(t, s.AllowName(collref.New("db3", "coll1")))
		assert.False(t, s.AllowName(collref.New("db4", "coll1")))
	})
}

func TestSpec_Resolve(t *testing.T) {
	ctx := context.Background()

	t.Run("UnfilteredListsAllDatabasesAndCollections", func(t *testing.T) {
		lister := &fakeLister{
			dbs: []string{"db1", "db2"},
			colls: map[string][]string{
				"db1": {"c1", "c2"},
				"db2": {"c3"},
			},
		}

		var s Spec
		dbs, colls, err := s.Resolve(ctx, lister)
		require.NoError(t, err)
		assert.Equal(t, 1, lister.listDBCalls)
		assert.Equal(t, []string{"db1", "db2"}, lister.listCollsCalled)
		assert.Equal(t, []string{"db1", "db2"}, dbs)
		assert.Equal(t, []collref.Name{
			collref.New("db1", "c1"),
			collref.New("db1", "c2"),
			collref.New("db2", "c3"),
		}, colls)
	})

	t.Run("DBWildcardSkipsListDatabases", func(t *testing.T) {
		lister := &fakeLister{
			colls: map[string][]string{"db1": {"c1", "c2"}},
		}

		s, err := Parse("db1.*")
		require.NoError(t, err)

		dbs, colls, err := s.Resolve(ctx, lister)
		require.NoError(t, err)
		assert.Zero(t, lister.listDBCalls)
		assert.Equal(t, []string{"db1"}, lister.listCollsCalled)
		assert.Equal(t, []string{"db1"}, dbs)
		assert.Equal(t, []collref.Name{
			collref.New("db1", "c1"),
			collref.New("db1", "c2"),
		}, colls)
	})

	t.Run("ExplicitCollectionsAndEmptyDBMakeZeroCalls", func(t *testing.T) {
		lister := &fakeLister{
			listDBErr:    errors.New("must not call ListDatabases"),
			listCollsErr: errors.New("must not call ListCollections"),
		}

		s, err := Parse("db2.c2,db2.c1,db1.")
		require.NoError(t, err)

		dbs, colls, err := s.Resolve(ctx, lister)
		require.NoError(t, err)
		assert.Zero(t, lister.listDBCalls)
		assert.Empty(t, lister.listCollsCalled)
		assert.Equal(t, []string{"db1", "db2"}, dbs)
		assert.Equal(t, []collref.Name{
			collref.New("db2", "c1"),
			collref.New("db2", "c2"),
		}, colls)
	})

	t.Run("PropagatesListerErrors", func(t *testing.T) {
		var unfiltered Spec
		_, _, err := unfiltered.Resolve(ctx, &fakeLister{listDBErr: errors.New("db boom")})
		assert.ErrorContains(t, err, "db boom")

		_, _, err = unfiltered.Resolve(ctx, &fakeLister{dbs: []string{"db1"}, listCollsErr: errors.New("coll boom")})
		assert.ErrorContains(t, err, "coll boom")

		wildcard, err := Parse("db1.*")
		require.NoError(t, err)
		_, _, err = wildcard.Resolve(ctx, &fakeLister{listCollsErr: errors.New("wildcard boom")})
		assert.ErrorContains(t, err, "wildcard boom")
	})
}

func TestInferMapperRuleType(t *testing.T) {
	tests := []struct {
		name    string
		k, v    string
		want    int
		wantErr bool
	}{
		{"Rule1", "db1.*", "db2.*", 1, false},
		{"Rule2", "db1.coll1", "db2.coll2", 2, false},
		{"Rule3", "coll1", "coll2", 3, false},
		{"Rule4", "db1.", "db2.", 4, false},
		{"MismatchedRule1AndRule2", "db1.*", "db2.coll1", 0, true},
		{"MismatchedRule1AndRule3", "db1.*", "db2", 0, true},
		{"MismatchedRule3AndRule1", "db1", "db2.*", 0, true},
		{"MismatchedRule2AndRule3", "db1.coll1", "coll2", 0, true},
		{"InvalidKey", "db1.*.", "db2.*", 0, true},
		{"InvalidVal", "db1.*", "db2.*.", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rule, err := InferMapperRuleType(tt.k, tt.v)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, rule)
		})
	}
}
