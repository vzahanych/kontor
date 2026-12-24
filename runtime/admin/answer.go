package admin

import (
	"encoding/json/v2"
	"errors"
	"net/http"

	"kontor/runtime"
	"kontor/runtime/inbox"
	"kontor/runtime/internal/attempt"
)

// fault is the error of a request that the person can read.
type fault struct {
	status   int
	sentence string
}

func (f *fault) Error() string { return f.sentence }

// states are the answers to an action that finds another state than it needs.
var states = map[error]*fault{
	inbox.ErrMissing:   {http.StatusNotFound, "The event is not held, or the request to discard it does not exist."},
	inbox.ErrReleased:  {http.StatusConflict, "The key of the event is released already."},
	inbox.ErrNotFirst:  {http.StatusConflict, "Another event of the key comes before this one."},
	inbox.ErrRequested: {http.StatusConflict, "The discard of the event is requested already."},
}

// faultOf returns the answer for an error. The answer for an error of the
// service says nothing about its cause.
func faultOf(err error) *fault {
	if f, ok := errors.AsType[*fault](err); ok {
		return f
	}
	for state, f := range states {
		if errors.Is(err, state) {
			return f
		}
	}
	if _, ok := errors.AsType[*runtime.Unavailable](err); ok {
		return &fault{http.StatusServiceUnavailable, "The database cannot be reached."}
	}
	return &fault{http.StatusInternalServerError, "The service could not answer the request."}
}

// causeOf names the cause of an error of the service for the log. The text of
// an error can quote a value of an event.
func causeOf(err error) string {
	if down, ok := errors.AsType[*runtime.Unavailable](err); ok {
		return down.Component
	}
	return attempt.Kind(err)
}

func problem(sentence string) []byte {
	// A map of texts has no value that JSON lacks.
	body, _ := json.Marshal(map[string]string{"error": sentence})
	return body
}

type outcome string

const (
	done        outcome = "done"
	denied      outcome = "denied"
	invalid     outcome = "invalid"
	conflict    outcome = "conflict"
	unavailable outcome = "unavailable"
	failed      outcome = "failed"
)

func outcomeOf(status int) outcome {
	switch status {
	case http.StatusOK:
		return done
	case http.StatusForbidden:
		return denied
	case http.StatusBadRequest, http.StatusNotFound:
		return invalid
	case http.StatusConflict:
		return conflict
	case http.StatusServiceUnavailable:
		return unavailable
	}
	return failed
}
