package ui

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mattn/go-runewidth"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"

	"github.com/zilliztech/milvus-backup/internal/task"
)

const (
	defaultPollInterval = 200 * time.Millisecond
	maxVisibleLeaves    = 8
	maxLeafLabelWidth   = 26
)

// asciiWidth measures display columns with EastAsianWidth disabled so ambiguous
// punctuation widths never depend on the host's $LANG / $LC_CTYPE locale.
var asciiWidth = &runewidth.Condition{EastAsianWidth: false}

// Wait blocks until taskID settles in mgr or ctx is done, returning the
// terminal NodeSnapshot. When os.Stderr is a terminal, it renders live progress
// bars directly from the task tree's snapshots; otherwise it waits silently so
// piped and CI output never sees bar frames.
func Wait(ctx context.Context, mgr *task.Manager, taskID string) (task.NodeSnapshot, error) {
	if !IsTerminal() {
		return mgr.Wait(ctx, taskID)
	}

	sess := NewSession()
	defer sess.Close()

	return renderTree(ctx, sess, mgr, taskID, defaultPollInterval)
}

type barRow struct {
	label   string
	phase   string
	stats   string
	current int64
	total   int64
	showBar bool
	failed  bool
}

type renderFrame struct {
	order []string
	rows  map[string]barRow
}

type liveBar struct {
	bar *mpb.Bar
	row atomic.Pointer[barRow]
}

func projectFrame(root task.NodeSnapshot, now time.Time, debounce time.Duration) renderFrame {
	var leaves []task.NodeSnapshot
	var doneLeaves int

	var walk func(n task.NodeSnapshot)
	walk = func(n task.NodeSnapshot) {
		if len(n.Children) == 0 {
			leaves = append(leaves, n)
			if n.State == task.StateSucceeded {
				doneLeaves++
			}
			return
		}
		for _, child := range n.Children {
			walk(child)
		}
	}
	walk(root)

	totalLeaves := len(leaves)
	rows := make(map[string]barRow, totalLeaves+1)

	// A 1-leaf tree is represented in full by its root row alone.
	if totalLeaves <= 1 {
		rows[""] = leafRow(root.Name+"  ", root, now)
		var order []string
		if shouldShowLeaf(root, now, debounce) {
			order = []string{""}
		}
		return renderFrame{order: order, rows: rows}
	}

	var active []task.NodeSnapshot
	for _, leaf := range leaves {
		rows[leaf.Path] = leafRow("  "+fitLabel(leaf.Path, maxLeafLabelWidth)+"  ", leaf, now)
		if leaf.State == task.StateRunning && shouldShowLeaf(leaf, now, debounce) {
			active = append(active, leaf)
		}
	}

	// Child rows only earn their space when several leaves run side by side.
	// With a root meter and at most one active leaf (a serial chain), the child
	// row would repeat the root's progress, so render one root row carrying the
	// active leaf's phase instead — unless that active leaf is an unmetered slow
	// stage (such as flush-all), whose elapsed time the root meter cannot convey.
	unmeteredSlow := len(active) == 1 && active[0].Slow && active[0].Meter == nil
	if root.Meter != nil && len(active) <= 1 && !unmeteredSlow {
		r := leafRow(root.Name+"  ", root, now)
		if len(active) == 1 && active[0].Meter != nil && active[0].Meter.Phase != "" {
			r.phase = active[0].Meter.Phase + "  "
		}
		rows[""] = r
		return renderFrame{order: []string{""}, rows: rows}
	}

	visible := min(len(active), maxVisibleLeaves)
	order := make([]string, 0, 1+visible)
	order = append(order, "")
	for _, leaf := range active[:visible] {
		order = append(order, leaf.Path)
	}
	rows[""] = aggregateRow(root, doneLeaves, totalLeaves, len(active)-visible, now)

	return renderFrame{order: order, rows: rows}
}

func shouldShowLeaf(leaf task.NodeSnapshot, now time.Time, debounce time.Duration) bool {
	if leaf.Slow || leaf.Meter != nil {
		return true
	}
	return !leaf.StartTime.IsZero() && now.Sub(leaf.StartTime) >= debounce
}

func leafRow(label string, n task.NodeSnapshot, now time.Time) barRow {
	r := barRow{
		label:  label,
		failed: n.State == task.StateFailed || n.State == task.StateCanceled,
	}
	if n.Meter == nil {
		r.stats = elapsedString(n.StartTime, now)
		return r
	}
	if n.Meter.Phase != "" {
		r.phase = n.Meter.Phase + "  "
	}
	r.showBar, r.current, r.total, r.stats = meterBarFields(*n.Meter, n.StartTime, now)
	return r
}

func aggregateRow(root task.NodeSnapshot, doneLeaves, totalLeaves, hidden int, now time.Time) barRow {
	r := barRow{
		label:  root.Name + "  ",
		failed: root.State == task.StateFailed || root.State == task.StateCanceled,
	}
	var parts []string
	// Leaf counts are internal plan structure; show them only when the root has
	// no meter to report user-facing progress with.
	if root.Meter != nil {
		var s string
		r.showBar, r.current, r.total, s = meterBarFields(*root.Meter, root.StartTime, now)
		if s != "" {
			parts = append(parts, s)
		} else if elapsed := elapsedString(root.StartTime, now); elapsed != "" {
			parts = append(parts, elapsed)
		}
	} else {
		r.showBar, r.current, r.total = true, int64(doneLeaves), int64(totalLeaves)
		parts = append(parts, fmt.Sprintf("%s / %s tasks", FormatCount(int64(doneLeaves)), FormatCount(int64(totalLeaves))))
	}
	if hidden > 0 {
		parts = append(parts, fmt.Sprintf("+%d active", hidden))
	}
	r.stats = strings.Join(parts, "  ")
	return r
}

func renderTree(ctx context.Context, sess *Session, mgr *task.Manager, taskID string, interval time.Duration) (task.NodeSnapshot, error) {
	bars := make(map[string]*liveBar)
	abortAll := func() {
		for _, lb := range bars {
			lb.bar.Abort(true)
		}
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		snap, err := mgr.Snapshot(taskID)
		if err != nil {
			abortAll()
			return task.NodeSnapshot{}, fmt.Errorf("ui: snapshot task %s: %w", taskID, err)
		}

		frame := projectFrame(snap, time.Now(), interval)

		if snap.State.Terminal() {
			for key, lb := range bars {
				if row, ok := frame.rows[key]; ok {
					lb.row.Store(&row)
				}
				if snap.State == task.StateSucceeded {
					lb.bar.SetTotal(-1, true)
				} else {
					lb.bar.Abort(true)
				}
			}
			return snap, nil
		}

		removed := reconcileBars(sess.Progress(), bars, frame)
		sess.Refresh()
		if removed {
			// mpb draws a completed/aborted bar one last time on shutdown==1
			// before dropping it from the heap; a second refresh erases it
			// immediately instead of leaving a 1-tick ghost row on screen.
			sess.Refresh()
		}

		select {
		case <-ctx.Done():
			abortAll()
			return task.NodeSnapshot{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func reconcileBars(p *mpb.Progress, bars map[string]*liveBar, frame renderFrame) (removed bool) {
	shown := make(map[string]struct{}, len(frame.order))
	for _, key := range frame.order {
		shown[key] = struct{}{}
		row := frame.rows[key]
		lb, ok := bars[key]
		if !ok {
			lb = newBar(p, row)
			bars[key] = lb
		} else {
			lb.row.Store(&row)
		}
		if row.total > 0 || row.showBar {
			lb.bar.SetTotal(row.total, false)
			lb.bar.SetCurrent(row.current)
		}
	}

	for key, lb := range bars {
		if _, ok := shown[key]; ok {
			continue
		}
		if row, exists := frame.rows[key]; !exists || row.failed {
			lb.bar.Abort(true)
		} else {
			lb.bar.SetTotal(-1, true)
		}
		delete(bars, key)
		removed = true
	}
	return removed
}

func newBar(p *mpb.Progress, initial barRow) *liveBar {
	lb := &liveBar{}
	lb.row.Store(&initial)

	lb.bar = p.AddBar(0,
		mpb.BarWidth(DefaultBarWidth),
		mpb.BarFillerTrim(),
		mpb.BarFillerMiddleware(func(base mpb.BarFiller) mpb.BarFiller {
			return mpb.BarFillerFunc(func(w io.Writer, stat decor.Statistics) error {
				r := lb.row.Load()
				if !r.showBar || stat.AvailableWidth <= 2 {
					return nil
				}
				stat.AvailableWidth -= 2
				if err := base.Fill(w, stat); err != nil {
					return err
				}
				if r.stats != "" {
					_, err := io.WriteString(w, "  ")
					return err
				}
				return nil
			})
		}),
		mpb.PrependDecorators(
			decor.Any(func(decor.Statistics) string { return lb.row.Load().label }),
			decor.Any(func(decor.Statistics) string { return lb.row.Load().phase }),
		),
		mpb.AppendDecorators(
			decor.Any(func(decor.Statistics) string { return lb.row.Load().stats }),
		),
		mpb.BarRemoveOnComplete(),
	)
	return lb
}

func meterBarFields(m task.Meter, start, now time.Time) (showBar bool, current, total int64, stats string) {
	// Nothing discovered yet: "0 / ~0" reads as an empty target, so leave the
	// row to the phase label until the first unit is found.
	if !m.TotalExact && m.Total == 0 && m.Done == 0 {
		return false, 0, 0, ""
	}
	done := min(m.Done, max(m.Total, m.Done))
	var counters string
	if !m.TotalExact {
		counters = fmt.Sprintf("%s / ~%s", formatUnit(m.Unit, done), formatUnit(m.Unit, m.Total))
	} else {
		counters = fmt.Sprintf("%s / %s", formatUnit(m.Unit, done), formatUnit(m.Unit, m.Total))
	}

	parts := []string{counters}
	rate := meterRate(m.Done, start, now)
	if rate >= 1 {
		switch m.Unit {
		case task.UnitBytes:
			parts = append(parts, sizeB1024(int64(rate))+"/s")
		case task.UnitObjects:
			parts = append(parts, fmt.Sprintf("%.0f obj/s", rate))
		}
		if m.TotalExact && m.Total > m.Done {
			if eta := time.Duration(float64(m.Total-m.Done) / rate * float64(time.Second)).Truncate(time.Second); eta > 0 {
				parts = append(parts, "ETA "+eta.String())
			}
		}
	}

	return m.TotalExact && m.Total > 0, done, m.Total, strings.Join(parts, "  ")
}

func meterRate(done int64, start, now time.Time) float64 {
	if start.IsZero() || done <= 0 {
		return 0
	}
	elapsed := now.Sub(start)
	if elapsed < time.Second {
		return 0
	}
	return float64(done) / elapsed.Seconds()
}

func elapsedString(start, now time.Time) string {
	if start.IsZero() {
		return ""
	}
	d := now.Sub(start)
	if d <= 0 {
		return ""
	}
	if d >= time.Second {
		return d.Truncate(time.Second).String()
	}
	return d.Round(100 * time.Millisecond).String()
}

// fitLabel pads or left-truncates s to exact terminal column width without
// splitting multi-byte UTF-8 runes or miscounting double-width CJK runes.
func fitLabel(s string, width int) string {
	if width <= 0 {
		return ""
	}
	sw := asciiWidth.StringWidth(s)
	if sw <= width {
		return s + strings.Repeat(" ", width-sw)
	}
	if width <= 3 {
		return asciiWidth.FillRight(asciiWidth.Truncate(s, width, ""), width)
	}
	tail, tailWidth := takeRightColumns(s, width-3)
	return "..." + tail + strings.Repeat(" ", (width-3)-tailWidth)
}

func takeRightColumns(s string, maxCols int) (string, int) {
	r := []rune(s)
	var cols int
	start := len(r)
	for start > 0 {
		rw := asciiWidth.RuneWidth(r[start-1])
		if cols+rw > maxCols {
			break
		}
		cols += rw
		start--
	}
	return string(r[start:]), cols
}

func formatUnit(unit task.WorkUnit, n int64) string {
	switch unit {
	case task.UnitBytes:
		return sizeB1024(n)
	case task.UnitObjects:
		return FormatCount(n)
	default:
		return strconv.FormatInt(n, 10)
	}
}

func sizeB1024(n int64) string {
	return fmt.Sprintf("% .2f", decor.SizeB1024(max(n, 0)))
}

// FormatCount renders n with thousands separators (8902 -> "8,902").
func FormatCount(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + (len(s)-1)/3)
	lead := len(s) % 3
	if lead > 0 {
		b.WriteString(s[:lead])
	}
	for i := lead; i < len(s); i += 3 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}
