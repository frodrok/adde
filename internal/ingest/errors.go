package ingest

import "errors"

// ErrUnknownTable means no schema exists for the event's table.
var ErrUnknownTable = errors.New("unknown table")

// InvalidEventError means the event can never be stored as it is, so trying
// again is pointless.
type InvalidEventError struct{ Reason string }

func (e *InvalidEventError) Error() string { return e.Reason }

// Rejected reports whether the event itself is at fault. Other errors, such
// as a lost database connection, are worth retrying.
func Rejected(err error) bool {
	var invalid *InvalidEventError
	return errors.Is(err, ErrUnknownTable) || errors.As(err, &invalid)
}
