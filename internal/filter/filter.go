package filter

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/zilliztech/milvus-backup/internal/collref"
)

// ruleKind identifies the syntactic form of a filter or mapper token.
// Its numeric values match the rule types returned by InferMapperRuleType.
type ruleKind uint8

const (
	ruleAllowAll    ruleKind = iota + 1 // 1: "db.*"    — all collections in db
	ruleDBColl                          // 2: "db.coll" — specific collection in db
	ruleDefaultColl                     // 3: "coll"    — specific collection in default db
	ruleEmptyDB                         // 4: "db."     — db only, no collections
)

type rule struct {
	kind ruleKind
	raw  string
	db   string
	coll string
}

func isIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// parseRule parses a single filter or mapper token into its structured form (syntax only).
// Supported forms (identifiers match [A-Za-z0-9_]+):
//   - "db.*"    -> ruleAllowAll (all collections in db)
//   - "db.coll" -> ruleDBColl (specific collection in db)
//   - "coll"    -> ruleDefaultColl (specific collection in default db)
//   - "db."     -> ruleEmptyDB (db only, no collections)
func parseRule(s string) (rule, error) {
	before, after, hasDot := strings.Cut(s, ".")
	if !hasDot {
		if !isIdent(s) {
			return rule{}, fmt.Errorf("filter: invalid filter rule: %s", s)
		}
		return rule{kind: ruleDefaultColl, raw: s, db: collref.DefaultDBName, coll: s}, nil
	}

	if !isIdent(before) {
		return rule{}, fmt.Errorf("filter: invalid filter rule: %s", s)
	}
	switch {
	case after == "*":
		return rule{kind: ruleAllowAll, raw: s, db: before}, nil
	case after == "":
		return rule{kind: ruleEmptyDB, raw: s, db: before}, nil
	case isIdent(after):
		return rule{kind: ruleDBColl, raw: s, db: before, coll: after}, nil
	default:
		return rule{}, fmt.Errorf("filter: invalid filter rule: %s", s)
	}
}

// Spec selects which databases and collections are in scope for a backup or restore.
// The zero value is unfiltered and matches all databases and collections.
type Spec struct {
	byDB map[string]dbSpec
}

type dbSpec struct {
	allowAll bool
	colls    map[string]struct{} // non-nil only when len(colls) > 0
}

// Lister supplies database and collection names when resolving wildcards in a Spec.
type Lister interface {
	ListDatabases(ctx context.Context) ([]string, error)
	ListCollections(ctx context.Context, db string) ([]string, error)
}

// Parse parses a comma-separated CLI filter string (e.g. "db1.*,db2.coll1,coll3,db3.").
//
// Each rule must have one of four forms (identifiers match [A-Za-z0-9_]+):
//   - "db.*"    — all collections in db
//   - "db.coll" — a specific collection in db
//   - "coll"    — a specific collection in the default database
//   - "db."     — db only, with no collections
//
// An empty string returns the zero-value unfiltered Spec.
// Conflicting rules for the same database (e.g. "db1.*,db1.coll1") return an error.
func Parse(s string) (Spec, error) {
	if s == "" {
		return Spec{}, nil
	}

	// Stage 1: syntax — parse every token and group rules by database.
	byDB := make(map[string][]rule)
	var dbOrder []string
	for raw := range strings.SplitSeq(s, ",") {
		r, err := parseRule(raw)
		if err != nil {
			return Spec{}, err
		}
		if _, seen := byDB[r.db]; !seen {
			dbOrder = append(dbOrder, r.db)
		}
		byDB[r.db] = append(byDB[r.db], r)
	}

	// Stage 2: semantics — validate and lower each database's rules into dbSpec.
	specs := make(map[string]dbSpec, len(byDB))
	for _, db := range dbOrder {
		ds, err := buildDBSpec(db, byDB[db])
		if err != nil {
			return Spec{}, err
		}
		specs[db] = ds
	}

	return Spec{byDB: specs}, nil
}

func buildDBSpec(db string, rules []rule) (dbSpec, error) {
	if len(rules) == 1 {
		switch rules[0].kind {
		case ruleAllowAll:
			return dbSpec{allowAll: true}, nil
		case ruleEmptyDB:
			return dbSpec{}, nil
		}
	}

	// Otherwise every rule for the database must name a specific collection.
	colls := make(map[string]struct{}, len(rules))
	for _, r := range rules {
		if r.kind != ruleDBColl && r.kind != ruleDefaultColl {
			return dbSpec{}, fmt.Errorf("filter: conflicting rule %s for database %s", r.raw, db)
		}
		colls[r.coll] = struct{}{}
	}
	return dbSpec{colls: colls}, nil
}

// FromDBColls builds a Spec from the wire filter map (database -> collection list).
// For a database, ["*"] selects every collection and [] selects the database with no collections.
// An empty map returns the zero-value unfiltered Spec.
func FromDBColls(dbColls map[string][]string) (Spec, error) {
	if len(dbColls) == 0 {
		return Spec{}, nil
	}

	specs := make(map[string]dbSpec, len(dbColls))
	for dbName, colls := range dbColls {
		if !isIdent(dbName) {
			return Spec{}, fmt.Errorf("filter: invalid database name: %s", dbName)
		}
		if len(colls) == 0 {
			specs[dbName] = dbSpec{}
			continue
		}
		if len(colls) == 1 && colls[0] == "*" {
			specs[dbName] = dbSpec{allowAll: true}
			continue
		}

		set := make(map[string]struct{}, len(colls))
		for _, coll := range colls {
			if coll == "*" {
				return Spec{}, fmt.Errorf("filter: conflicting wildcard * for database %s", dbName)
			}
			if !isIdent(coll) {
				return Spec{}, fmt.Errorf("filter: invalid collection name %s in database %s", coll, dbName)
			}
			set[coll] = struct{}{}
		}
		specs[dbName] = dbSpec{colls: set}
	}

	return Spec{byDB: specs}, nil
}

// FromLegacyDBColls builds a Spec from the deprecated db_collections map, where
// an empty slice [] selects all collections in the database and an empty database
// key "" normalizes to the default database.
func FromLegacyDBColls(dbColls map[string][]string) (Spec, error) {
	if len(dbColls) == 0 {
		return Spec{}, nil
	}

	specs := make(map[string]dbSpec, len(dbColls))
	for dbName, colls := range dbColls {
		if dbName == "" {
			dbName = collref.DefaultDBName
		}
		if _, exists := specs[dbName]; exists {
			return Spec{}, fmt.Errorf("filter: duplicate database entry for %s", dbName)
		}

		if len(colls) == 0 {
			specs[dbName] = dbSpec{allowAll: true}
			continue
		}

		set := make(map[string]struct{}, len(colls))
		for _, coll := range colls {
			set[coll] = struct{}{}
		}
		specs[dbName] = dbSpec{colls: set}
	}

	return Spec{byDB: specs}, nil
}

// FromCollNames builds a Spec from the deprecated collection_names list
// (entries of the form "db.coll" or "coll").
func FromCollNames(names []string) (Spec, error) {
	if len(names) == 0 {
		return Spec{}, nil
	}

	specs := make(map[string]dbSpec)
	for _, nameStr := range names {
		collRef, err := collref.Parse(nameStr)
		if err != nil {
			return Spec{}, fmt.Errorf("filter: invalid collection name %s: %w", nameStr, err)
		}
		ds, ok := specs[collRef.DBName()]
		if !ok {
			ds = dbSpec{colls: make(map[string]struct{})}
			specs[collRef.DBName()] = ds
		}
		ds.colls[collRef.CollName()] = struct{}{}
	}

	return Spec{byDB: specs}, nil
}

func (s Spec) AllowDB(dbName string) bool {
	if s.byDB == nil {
		return true
	}

	_, ok := s.byDB[dbName]
	return ok
}

func (s Spec) AllowName(collRef collref.Name) bool {
	if s.byDB == nil {
		return true
	}

	ds, ok := s.byDB[collRef.DBName()]
	if !ok {
		return false
	}

	if ds.allowAll {
		return true
	}

	_, ok = ds.colls[collRef.CollName()]
	return ok
}

// Resolve turns s into concrete database names and collection references,
// querying lister only where wildcards require listing.
func (s Spec) Resolve(ctx context.Context, lister Lister) ([]string, []collref.Name, error) {
	if s.byDB == nil {
		dbNames, err := lister.ListDatabases(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("filter: list databases: %w", err)
		}

		var collRefs []collref.Name
		for _, dbName := range dbNames {
			colls, err := lister.ListCollections(ctx, dbName)
			if err != nil {
				return nil, nil, fmt.Errorf("filter: list collections for db %s: %w", dbName, err)
			}
			for _, coll := range colls {
				collRefs = append(collRefs, collref.New(dbName, coll))
			}
		}
		return dbNames, collRefs, nil
	}

	dbNames := slices.Sorted(maps.Keys(s.byDB))
	var collRefs []collref.Name
	for _, dbName := range dbNames {
		ds := s.byDB[dbName]
		if ds.allowAll {
			colls, err := lister.ListCollections(ctx, dbName)
			if err != nil {
				return nil, nil, fmt.Errorf("filter: list collections for db %s: %w", dbName, err)
			}
			for _, coll := range colls {
				collRefs = append(collRefs, collref.New(dbName, coll))
			}
			continue
		}

		for _, coll := range slices.Sorted(maps.Keys(ds.colls)) {
			collRefs = append(collRefs, collref.New(dbName, coll))
		}
	}

	return dbNames, collRefs, nil
}

// InferMapperRuleType determines if both key and value match the same rule form,
// returning the rule type used for rename/mapping operations:
//   - 1: "db1.*"     -> "db2.*"     (all collections in a database)
//   - 2: "db1.coll1" -> "db2.coll2" (explicit database and collection)
//   - 3: "coll1"     -> "coll2"     (collection in the default database)
//   - 4: "db1."      -> "db2."      (database only, no collections)
func InferMapperRuleType(k, v string) (int, error) {
	rk, err := parseRule(k)
	if err != nil {
		return 0, fmt.Errorf("filter: invalid mapper rule: %s -> %s", k, v)
	}
	rv, err := parseRule(v)
	if err != nil || rk.kind != rv.kind {
		return 0, fmt.Errorf("filter: invalid mapper rule: %s -> %s", k, v)
	}

	return int(rk.kind), nil
}
