package writefreely

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPublishJobRetryDelayCaps(t *testing.T) {
	assert.Equal(t, publishJobRetryDelays[0], publishJobRetryDelay(0))
	assert.Equal(t, publishJobRetryDelays[0], publishJobRetryDelay(1))
	assert.Equal(t, publishJobRetryDelays[1], publishJobRetryDelay(2))
	assert.Equal(t, publishJobRetryDelays[len(publishJobRetryDelays)-1], publishJobRetryDelay(100))
}

func TestTruncatePublishJobError(t *testing.T) {
	short := "smtp timeout"
	assert.Equal(t, short, truncatePublishJobError(short))

	long := strings.Repeat("x", publishJobErrorMaxBytes+10)
	assert.Len(t, truncatePublishJobError(long), publishJobErrorMaxBytes)
}
