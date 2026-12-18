package del

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestDeleteOptionsAndSummaryLine(t *testing.T) {
	t.Run("RequiresBackupName", func(t *testing.T) {
		var o options
		assert.ErrorContains(t, o.validate(), "backup name is required")
		o.name = "b1"
		assert.NoError(t, o.validate())
	})

	t.Run("FormatsSummaryLine", func(t *testing.T) {
		t0 := time.Unix(100, 0)
		m1 := task.Meter{Unit: task.UnitObjects, Done: 9344}
		assert.Equal(t, `delete backup "my_backup" done: 9,344 objects in 27s`,
			deleteSummaryLine("my_backup", task.NodeSnapshot{
				StartTime: t0,
				EndTime:   t0.Add(27*time.Second + 567*time.Millisecond),
				Meter:     &m1,
			}))

		m2 := task.Meter{Unit: task.UnitObjects, Done: 41}
		assert.Equal(t, `delete backup "my_backup" done: 41 objects in 912ms`,
			deleteSummaryLine("my_backup", task.NodeSnapshot{
				StartTime: t0,
				EndTime:   t0.Add(912345 * time.Microsecond),
				Meter:     &m2,
			}))
	})
}
