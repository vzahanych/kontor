// Package runtime holds what business functions share, whether an event, an
// RPC or a job calls them.
package runtime

import "fmt"

// Refusal is the error of a business function that rejects its input by a
// rule of the service. The same input would be rejected again, so nothing
// repeats the call.
type Refusal struct {
	Reason string
	// Missing is set when the input names an object that does not exist.
	Missing bool
}

func (r *Refusal) Error() string {
	return r.Reason
}

// Refuse returns a refusal with the formatted reason.
func Refuse(format string, args ...any) error {
	return &Refusal{Reason: fmt.Sprintf(format, args...)}
}

// NotFound returns a refusal for an object that does not exist. The caller of
// an RPC can tell it from the other refusals.
func NotFound(format string, args ...any) error {
	return &Refusal{Reason: fmt.Sprintf(format, args...), Missing: true}
}

// Unavailable is the error of a component that could not answer a call. The
// input is not the cause, so the call is repeated without a limit.
type Unavailable struct {
	Component string
	Err       error
}

// The type has no method Unwrap. The package db would take a broken
// connection to the component for one to the database.
func (u *Unavailable) Error() string {
	return u.Component + " is unavailable: " + u.Err.Error()
}
