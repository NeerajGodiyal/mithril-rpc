package feed

import (
	"errors"
	"fmt"
)

var (
	// ErrSlowConsumer indicates a subscriber's bounded queue overflowed.
	ErrSlowConsumer = errors.New("feed: slow consumer queue overflow")
	// ErrGap indicates replay capture or hub ingress dropped a bank.
	ErrGap = errors.New("feed: capture or hub gap")
	// ErrOutOfRange indicates a requested from_slot cannot be served cleanly.
	ErrOutOfRange = errors.New("feed: requested slot is outside retained coverage")
	// ErrTooManySubscribers indicates MaxSubscribers was reached.
	ErrTooManySubscribers = errors.New("feed: too many active subscribers")
	// ErrFilterLimit indicates subscriber/union key or firehose limits were exceeded.
	ErrFilterLimit = errors.New("feed: filter exceeds configured limits")
	// ErrInvalidFilter indicates an invalid or unsupported filter specification.
	ErrInvalidFilter = errors.New("feed: invalid filter")
	// ErrHubClosed indicates the feed hub has been shut down.
	ErrHubClosed = errors.New("feed: hub closed")
)

// SlowConsumerError carries the last bank delivered before the subscriber was
// disconnected for falling behind.
type SlowConsumerError struct {
	LastBank BankID
}

func (e *SlowConsumerError) Error() string {
	return fmt.Sprintf("%s (last delivered slot=%d gen=%d)", ErrSlowConsumer, e.LastBank.Slot, e.LastBank.Gen)
}

func (e *SlowConsumerError) Unwrap() error { return ErrSlowConsumer }

// GapError carries the last bank delivered before a capture or hub gap occurred.
type GapError struct {
	LastBank BankID
	Reason   string
}

func (e *GapError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("%s: %s (last delivered slot=%d gen=%d)", ErrGap, e.Reason, e.LastBank.Slot, e.LastBank.Gen)
	}
	return fmt.Sprintf("%s (last delivered slot=%d gen=%d)", ErrGap, e.LastBank.Slot, e.LastBank.Gen)
}

func (e *GapError) Unwrap() error { return ErrGap }

// OutOfRangeError reports the earliest slot the hub can cleanly serve when a
// resume request is rejected.
type OutOfRangeError struct {
	FirstServableSlot uint64
	Reason            string
}

func (e *OutOfRangeError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("%s: %s (first servable slot=%d)", ErrOutOfRange, e.Reason, e.FirstServableSlot)
	}
	return fmt.Sprintf("%s (first servable slot=%d)", ErrOutOfRange, e.FirstServableSlot)
}

func (e *OutOfRangeError) Unwrap() error { return ErrOutOfRange }
