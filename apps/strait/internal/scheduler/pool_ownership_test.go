package scheduler

import "testing"

func TestDLQAgeOut_CloseIsIdempotent(t *testing.T) {
	t.Parallel()

	archiver := NewDLQAgeOut(&fakeDLQAgeOutStore{}, DLQAgeOutConfig{})
	archiver.Close()
	archiver.Close()
}
