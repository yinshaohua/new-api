package common

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/relaykit/types"
)

type StreamEndReason string

const (
	StreamEndReasonNone        StreamEndReason = ""
	StreamEndReasonDone        StreamEndReason = "done"
	StreamEndReasonTimeout     StreamEndReason = "timeout"
	StreamEndReasonClientGone  StreamEndReason = "client_gone"
	StreamEndReasonScannerErr  StreamEndReason = "scanner_error"
	StreamEndReasonHandlerStop StreamEndReason = "handler_stop"
	StreamEndReasonEOF         StreamEndReason = "eof"
	StreamEndReasonPanic       StreamEndReason = "panic"
	StreamEndReasonPingFail    StreamEndReason = "ping_fail"
)

const maxStreamErrorEntries = 20

type StreamFailureCategory string

const (
	StreamFailureTransient     StreamFailureCategory = "transient_upstream"
	StreamFailureRequest       StreamFailureCategory = "request_specific"
	StreamFailureConfiguration StreamFailureCategory = "channel_configuration"
	StreamFailureUnknown       StreamFailureCategory = "unknown_upstream"
)

// StreamOutcome carries a terminal protocol error without returning it through
// the normal HTTP error path after an SSE response has already been committed.
type StreamOutcome struct {
	TerminalError     *types.NewAPIError
	Category          StreamFailureCategory
	EventType         string
	EventsSent        int
	ResponseCommitted bool
	OutputSent        bool
	UsageReceived     bool
}

type StreamErrorEntry struct {
	Message   string
	Timestamp time.Time
}

type StreamStatus struct {
	EndReason StreamEndReason
	EndError  error
	endMu     sync.Mutex

	mu         sync.Mutex
	Errors     []StreamErrorEntry
	ErrorCount int
}

func NewStreamStatus() *StreamStatus {
	return &StreamStatus{}
}

func (s *StreamStatus) SetEndReason(reason StreamEndReason, err error) {
	if s == nil {
		return
	}
	s.endMu.Lock()
	defer s.endMu.Unlock()
	if s.EndReason == StreamEndReasonNone {
		s.EndReason = reason
		s.EndError = err
	}
}

func (s *StreamStatus) SetHandlerStop(err error) {
	if s == nil {
		return
	}
	s.endMu.Lock()
	defer s.endMu.Unlock()
	if s.EndReason == StreamEndReasonNone || s.EndReason == StreamEndReasonDone || s.EndReason == StreamEndReasonEOF {
		s.EndReason = StreamEndReasonHandlerStop
		s.EndError = err
	}
}

func (s *StreamStatus) RecordError(msg string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ErrorCount++
	if len(s.Errors) < maxStreamErrorEntries {
		s.Errors = append(s.Errors, StreamErrorEntry{
			Message:   msg,
			Timestamp: time.Now(),
		})
	}
}

func (s *StreamStatus) HasErrors() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ErrorCount > 0
}

func (s *StreamStatus) TotalErrorCount() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ErrorCount
}

func (s *StreamStatus) IsNormalEnd() bool {
	if s == nil {
		return true
	}
	return s.EndReason == StreamEndReasonDone ||
		s.EndReason == StreamEndReasonEOF ||
		s.EndReason == StreamEndReasonHandlerStop
}

func (s *StreamStatus) Summary() string {
	if s == nil {
		return "StreamStatus<nil>"
	}
	b := &strings.Builder{}
	fmt.Fprintf(b, "reason=%s", s.EndReason)
	if s.EndError != nil {
		fmt.Fprintf(b, " end_error=%q", s.EndError.Error())
	}
	s.mu.Lock()
	if s.ErrorCount > 0 {
		fmt.Fprintf(b, " soft_errors=%d", s.ErrorCount)
	}
	s.mu.Unlock()
	return b.String()
}
