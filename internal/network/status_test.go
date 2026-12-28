package network

import (
	"errors"
	"fmt"
	"testing"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

func TestStatusForStorageErrors(t *testing.T) {
	if got := statusForError(fmt.Errorf("persist message: %w", broker.ErrStorageFailure)); got != protocol.StatusStorageError {
		t.Fatalf("storage failure status = %v, want STORAGE_ERROR", got)
	}
	if got := statusForError(fmt.Errorf("payload: %w", broker.ErrMessageTooLarge)); got != protocol.StatusMessageTooLarge {
		t.Fatalf("message too large status = %v, want MESSAGE_TOO_LARGE", got)
	}
	if got := statusForError(errors.New("unknown")); got != protocol.StatusInternalError {
		t.Fatalf("unknown error status = %v, want INTERNAL_ERROR", got)
	}
}
