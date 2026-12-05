package filter

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/zilliztech/milvus-backup/internal/collref"
)

// filter format
//
// rule 1. key: db1.*
// rule 2. key: db1.coll1
// rule 3. key: coll1, means use default db
// rule 4. key: db1.

var (
	_rule1Regex = regexp.MustCompile(`^(\w+)\.\*$`)
	_rule2Regex = regexp.MustCompile(`^(\w+)\.(\w+)$`)
	_rule3Regex = regexp.MustCompile(`^(\w+)$`)
	_rule4Regex = regexp.MustCompile(`^(\w+)\.$`)
)

type ruleKind int

const (
	ruleAllowAll ruleKind = iota + 1 // db1.* (all collections in database)
	ruleColl                         // db1.coll1 or coll1 (specific collection)
	ruleEmptyDB                      // db1. (database only, empty collection list)
)

type rule struct {
	kind ruleKind
	raw  string
	db   string
	coll string
}

// parseRule parses a single filter token into its structured form (syntax only).
func parseRule(s string) (rule, error) {
	if m := _rule1Regex.FindStringSubmatch(s); m != nil {
		return rule{kind: ruleAllowAll, raw: s, db: m[1]}, nil
	}

	if m := _rule2Regex.FindStringSubmatch(s); m != nil {
		return rule{kind: ruleColl, raw: s, db: m[1], coll: m[2]}, nil
	}

	if m := _rule3Regex.FindStringSubmatch(s); m != nil {
		return rule{kind: ruleColl, raw: s, db: collref.DefaultDBName, coll: m[1]}, nil
	}

	if m := _rule4Regex.FindStringSubmatch(s); m != nil {
		return rule{kind: ruleEmptyDB, raw: s, db: m[1]}, nil
	}

	return rule{}, fmt.Errorf("filter: invalid filter rule: %s", s)
}

// FromDBColls builds the filter from a plain database-to-collections map,
// the shape the transports normalize their filter fields into. The single
// entry ["*"] selects every collection of the database.
func FromDBColls(filter map[string][]string) (Filter, error) {
	dbCollFilter := make(map[string]CollFilter)
	for dbName, colls := range filter {
		if len(colls) == 1 && colls[0] == "*" {
			dbCollFilter[dbName] = CollFilter{AllowAll: true}
			continue
		}

		dbCollFilter[dbName] = CollFilter{CollName: make(map[string]struct{}, len(colls))}
		for _, coll := range colls {
			dbCollFilter[dbName].CollName[coll] = struct{}{}
		}
	}

	return Filter{DBCollFilter: dbCollFilter}, nil
}

func Parse(s string) (Filter, error) {
	if s == "" {
		return Filter{}, nil
	}

	// Stage 1: syntax — parse every token and group rules by database.
	byDB := make(map[string][]rule)
	var dbOrder []string
	for raw := range strings.SplitSeq(s, ",") {
		r, err := parseRule(raw)
		if err != nil {
			return Filter{}, err
		}
		if _, seen := byDB[r.db]; !seen {
			dbOrder = append(dbOrder, r.db)
		}
		byDB[r.db] = append(byDB[r.db], r)
	}

	// Stage 2: semantics — validate and lower each database's rules into CollFilter.
	dbCollFilter := make(map[string]CollFilter, len(byDB))
	for _, db := range dbOrder {
		cf, err := buildCollFilter(db, byDB[db])
		if err != nil {
			return Filter{}, err
		}
		dbCollFilter[db] = cf
	}

	return Filter{DBCollFilter: dbCollFilter}, nil
}

func buildCollFilter(db string, rules []rule) (CollFilter, error) {
	if len(rules) == 1 {
		switch rules[0].kind {
		case ruleAllowAll:
			return CollFilter{AllowAll: true}, nil
		case ruleEmptyDB:
			return CollFilter{}, nil
		}
	}

	// Otherwise every rule for the database must name a specific collection.
	colls := make(map[string]struct{}, len(rules))
	for _, r := range rules {
		if r.kind != ruleColl {
			return CollFilter{}, fmt.Errorf("filter: conflicting rule %s for database %s", r.raw, db)
		}
		colls[r.coll] = struct{}{}
	}
	return CollFilter{CollName: colls}, nil
}

type CollFilter struct {
	AllowAll bool
	CollName map[string]struct{}
}

type Filter struct {
	DBCollFilter map[string]CollFilter
}

func (f Filter) AllowDB(dbName string) bool {
	if f.DBCollFilter == nil {
		return true
	}

	_, ok := f.DBCollFilter[dbName]
	return ok
}

func (f Filter) AllowName(collRef collref.Name) bool {
	if f.DBCollFilter == nil {
		return true
	}

	collFilter, ok := f.DBCollFilter[collRef.DBName()]
	if !ok {
		return false
	}

	if collFilter.AllowAll {
		return true
	}

	_, ok = collFilter.CollName[collRef.CollName()]
	return ok
}

// InferMapperRuleType determines if both key and value match the same rule type.
// Used for rename/mapping operations.
func InferMapperRuleType(k, v string) (int, error) {
	if _rule1Regex.MatchString(k) && _rule1Regex.MatchString(v) {
		return 1, nil
	}

	if _rule2Regex.MatchString(k) && _rule2Regex.MatchString(v) {
		return 2, nil
	}

	if _rule3Regex.MatchString(k) && _rule3Regex.MatchString(v) {
		return 3, nil
	}

	if _rule4Regex.MatchString(k) && _rule4Regex.MatchString(v) {
		return 4, nil
	}

	return 0, fmt.Errorf("filter: invalid mapper rule: %s -> %s", k, v)
}
