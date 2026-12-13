package protocol

import (
	"time"

	"strait/internal/domain"
)

// The limits of the protocol. A .proto file cannot hold them, so the gateway checks them when a
// message arrives, and the worker protocol reference lists them.
const (
	// MaxWorkerMessageBytes is the largest message a worker may send.
	MaxWorkerMessageBytes = 1 << 20
	// MaxServerMessageBytes is the largest message a gateway sends.
	MaxServerMessageBytes = 4 << 20

	// MaxInlineOutputBytes is the largest output a result carries itself. A larger one goes by
	// reference.
	MaxInlineOutputBytes = domain.InlineValueLimit
	// MaxOutputBytes is the largest output Strait accepts at all.
	MaxOutputBytes = domain.MaxValueSize

	// MaxSavedResultsBytes bounds the saved step results of one assignment together. A step result
	// that would not fit goes by reference.
	MaxSavedResultsBytes = 1 << 20

	// MaxCredits is the most calls one worker holds at once.
	MaxCredits = 1024

	// MaxTools is the most tools one worker serves.
	MaxTools = 128
	// MaxToolDescriptionBytes bounds the description of one tool.
	MaxToolDescriptionBytes = 4 << 10
	// MaxToolSchemaBytes bounds the input schema of one tool.
	MaxToolSchemaBytes = 64 << 10
	// MaxToolSchemaDepth bounds how deep an input schema nests, because the cost of compiling one
	// grows with the square of it.
	MaxToolSchemaDepth = 64
	// MaxToolHiddenFields is the most hidden fields one tool declares.
	MaxToolHiddenFields = 64
	// MaxToolHiddenFieldBytes bounds one hidden field pointer.
	MaxToolHiddenFieldBytes = 512
	// MaxToolCatalogBytes bounds a whole catalog, so that it fits a worker message with room to
	// spare.
	MaxToolCatalogBytes = 512 << 10
	// MaxToolTimeout is the longest timeout a tool declares, the same as for an attempt of a job.
	MaxToolTimeout = 24 * time.Hour
)
