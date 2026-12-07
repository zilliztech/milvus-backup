package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/internal/collref"
)

func TestFromDBColls(t *testing.T) {
	pb := map[string][]string{
		"db1": {"*"},
		"db2": {"coll1", "coll2"},
	}

	f, err := FromDBColls(pb)
	assert.NoError(t, err)
	assert.Equal(t, map[string]CollFilter{
		"db1": {AllowAll: true},
		"db2": {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
	}, f.DBCollFilter)
}

func TestParse(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		f, err := Parse("")
		assert.NoError(t, err)
		assert.Empty(t, f.DBCollFilter)
	})

	t.Run("Normal", func(t *testing.T) {
		f, err := Parse("db1.*,db2.coll1,coll3,db3.")
		assert.NoError(t, err)
		assert.Equal(t, map[string]CollFilter{
			"db1":     {AllowAll: true},
			"db2":     {CollName: map[string]struct{}{"coll1": {}}},
			"default": {CollName: map[string]struct{}{"coll3": {}}},
			"db3":     {},
		}, f.DBCollFilter)
	})

	t.Run("MultipleCollectionsSameDB", func(t *testing.T) {
		f, err := Parse("db1.coll1,db1.coll2,coll3,default.coll4")
		assert.NoError(t, err)
		assert.Equal(t, map[string]CollFilter{
			"db1":     {CollName: map[string]struct{}{"coll1": {}, "coll2": {}}},
			"default": {CollName: map[string]struct{}{"coll3": {}, "coll4": {}}},
		}, f.DBCollFilter)
	})

	t.Run("DuplicateCollectionsSameDB", func(t *testing.T) {
		f, err := Parse("db1.coll1,db1.coll1,coll2,default.coll2")
		assert.NoError(t, err)
		assert.Equal(t, map[string]CollFilter{
			"db1":     {CollName: map[string]struct{}{"coll1": {}}},
			"default": {CollName: map[string]struct{}{"coll2": {}}},
		}, f.DBCollFilter)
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
		_, err := Parse("db1.*.,db2.coll1,coll3,db3.")
		assert.Error(t, err)
	})
}

func TestFilter_AllowDB(t *testing.T) {
	t.Run("NoFilter", func(t *testing.T) {
		f := Filter{}
		assert.True(t, f.AllowDB("db1"))
	})

	t.Run("Filter", func(t *testing.T) {
		f := Filter{DBCollFilter: map[string]CollFilter{
			"db1": {AllowAll: true},
			"db2": {},
		}}
		assert.True(t, f.AllowDB("db1"))
		assert.True(t, f.AllowDB("db2"))
		assert.False(t, f.AllowDB("db3"))
	})
}

func TestFilter_AllowName(t *testing.T) {
	t.Run("NoFilter", func(t *testing.T) {
		f := Filter{}
		assert.True(t, f.AllowName(collref.New("db1", "coll1")))
	})

	t.Run("Filter", func(t *testing.T) {
		f := Filter{DBCollFilter: map[string]CollFilter{
			"db1": {AllowAll: true},
			"db2": {CollName: map[string]struct{}{"coll1": {}}},
		}}
		assert.True(t, f.AllowName(collref.New("db1", "coll1")))
		assert.True(t, f.AllowName(collref.New("db2", "coll1")))
		assert.False(t, f.AllowName(collref.New("db2", "coll2")))
		assert.False(t, f.AllowName(collref.New("db3", "coll1")))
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
		{"Invalid", "db1.*.", "db2.*.", 0, true},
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
