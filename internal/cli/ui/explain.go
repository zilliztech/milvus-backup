package ui

import (
	"io"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/zilliztech/milvus-backup/internal/task"
)

// FormatPlan renders snap as a human-readable indented execution plan tree.
// An empty snapshot (no name and no children) renders as an empty string.
func FormatPlan(snap task.NodeSnapshot) string {
	if snap.Name == "" && len(snap.Children) == 0 {
		return ""
	}

	var b strings.Builder
	writePlanNode(&b, snap, "", "", true)
	return b.String()
}

// WritePlan writes the human-readable execution plan tree for snap to w.
func WritePlan(w io.Writer, snap task.NodeSnapshot) error {
	_, err := io.WriteString(w, FormatPlan(snap))
	return err
}

func writePlanNode(b *strings.Builder, snap task.NodeSnapshot, prefix, connector string, isRoot bool) {
	if !isRoot {
		b.WriteString(prefix)
		b.WriteString(connector)
	}
	writePlanLabel(b, snap)
	b.WriteByte('\n')

	for i, child := range snap.Children {
		last := i == len(snap.Children)-1
		childConnector := "├── "
		nextPrefix := prefix
		if !isRoot {
			if connector == "└── " {
				nextPrefix += "    "
			} else {
				nextPrefix += "│   "
			}
		}
		if last {
			childConnector = "└── "
		}
		writePlanNode(b, child, nextPrefix, childConnector, false)
	}
}

var planAcronyms = map[string]string{
	"2pc":  "2PC",
	"db":   "DB",
	"dbs":  "DBs",
	"ddl":  "DDL",
	"ddls": "DDLs",
	"dml":  "DML",
	"dmls": "DMLs",
	"gc":   "GC",
	"id":   "ID",
	"ids":  "IDs",
	"l0":   "L0",
	"rbac": "RBAC",
	"rpc":  "RPC",
}

func writePlanLabel(b *strings.Builder, snap task.NodeSnapshot) {
	if snap.Role == task.RoleSetup || snap.Role == task.RoleTeardown {
		b.WriteByte('[')
		b.WriteString(snap.Role.String())
		b.WriteString("] ")
	}
	b.WriteString(formatPlanTitle(snap.Name))
	if snap.Kind == task.KindSerial || snap.Kind == task.KindParallel {
		b.WriteString(" [")
		b.WriteString(snap.Kind.String())
		b.WriteByte(']')
	}
	if desc := sanitizePlanDesc(snap.Desc); desc != "" {
		b.WriteString(" (")
		b.WriteString(desc)
		b.WriteByte(')')
	}
}

// formatPlanTitle converts a kebab-case node identifier (such as "apply-volume"
// or "coll:db.orders") into a human-readable Title Case operator label ("Apply
// Volume", "Coll: db.orders") while keeping any colon-qualified data identifier
// verbatim.
func formatPlanTitle(name string) string {
	if head, tail, ok := strings.Cut(name, ":"); ok && head != "" && tail != "" {
		return formatKebabTitle(head) + ": " + tail
	}
	return formatKebabTitle(name)
}

func formatKebabTitle(s string) string {
	parts := strings.Split(s, "-")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		if acr, ok := planAcronyms[strings.ToLower(p)]; ok {
			out = append(out, acr)
			continue
		}
		r, size := utf8.DecodeRuneInString(p)
		out = append(out, string(unicode.ToUpper(r))+p[size:])
	}
	if len(out) == 0 {
		return s
	}
	return strings.Join(out, " ")
}

func sanitizePlanDesc(desc string) string {
	desc = strings.TrimSpace(desc)
	if desc == "" {
		return ""
	}
	desc = strings.ReplaceAll(desc, "\r\n", " ")
	desc = strings.ReplaceAll(desc, "\n", " ")
	desc = strings.ReplaceAll(desc, "\r", " ")
	return desc
}
