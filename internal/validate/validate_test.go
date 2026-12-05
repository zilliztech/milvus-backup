package validate

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHasSpecialChar(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{"Empty", "", false},
		{"Underscore", "_", false},
		{"Letter", "a", false},
		{"Digit", "1", false},
		{"Alphanumeric", "a1", false},
		{"UnderscoreInMiddle", "a_1", false},
		{"LeadingUnderscore", "_a1", false},
		{"Hyphen", "a-1", true},
		{"Space", "a 1", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, HasSpecialChar(tt.input))
		})
	}
}

func TestHasWhitespace(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{"Empty", "", false},
		{"Letter", "a", false},
		{"Space", "a b", true},
		{"Tab", "a\tb", true},
		{"Newline", "a\nb", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, HasWhitespace(tt.input))
		})
	}
}

func TestRestoreTaskID(t *testing.T) {
	assert.NoError(t, RestoreTaskID("Restore_123-a"))
	for _, id := range []string{"", "team//job", "job.1", "任务", "job 1"} {
		assert.Error(t, RestoreTaskID(id), id)
	}
}
