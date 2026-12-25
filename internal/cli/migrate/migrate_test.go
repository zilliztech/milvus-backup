package migrate

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMigrateOptionsValidate(t *testing.T) {
	var o options
	assert.ErrorContains(t, o.validate(), "cluster id is required")

	o.clusterID = "in01-abc"
	assert.ErrorContains(t, o.validate(), "backup name is required")

	o.backupName = "backup_1"
	assert.NoError(t, o.validate())
}
