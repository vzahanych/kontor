// Package attempt holds what the packages share that repeat their work: the
// wait at the start of a process, the call of a business function, the
// reading of its error and the waits between two attempts.
package attempt

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/internal/observe"
)

const (
	startLimit = 10 * time.Second
	startWait  = time.Minute
	firstWait  = time.Second
)

// Await repeats check until it succeeds or ctx ends.
func Await(ctx context.Context, role string, check func(context.Context) error) error {
	for failures := 1; ; failures++ {
		attempt, cancel := context.WithTimeout(ctx, startLimit)
		err := check(attempt)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		wait := Wait(failures, startWait)
		slog.ErrorContext(ctx, "start of the "+role+" failed", "error", observe.Cause(err), "retry_in", wait)
		if !Pause(ctx, wait) {
			return context.Cause(ctx)
		}
	}
}

// Wait returns the wait after a number of failures in succession. It begins
// at one second and doubles up to longest.
func Wait(failures int, longest time.Duration) time.Duration {
	wait := firstWait
	for range failures - 1 {
		if wait >= longest {
			break
		}
		wait *= 2
	}
	return min(wait, longest)
}

// Pause returns false when ctx ends before the wait does.
func Pause(ctx context.Context, wait time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(wait):
		return true
	}
}

// Call calls a business function and returns its panic as an error. A panic
// would end the process, and the next process would meet it again.
func Call(ctx context.Context, fn func() error) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			slog.ErrorContext(ctx, "business function panicked", "stack", string(debug.Stack()))
			err = fmt.Errorf("the business function panicked: %v", cause)
		}
	}()
	return fn()
}

// Database is the component of an outage that PostgreSQL reports.
const Database = "database"

// Outage returns the component whose outage is the cause of err, and it is
// empty for a failure of the business function. PostgreSQL has to name its
// state itself. A connection to it that broke during the call is counted as
// a failure, because the function can be the cause: its statement can crash
// the server, and reading a document that ends early gives the same error.
// An outage that lasts is met before the next call.
func Outage(err error) string {
	if down, ok := errors.AsType[*runtime.Unavailable](err); ok {
		return down.Component
	}
	if _, ok := errors.AsType[*pgconn.PgError](err); ok && db.Unavailable(err) {
		return Database
	}
	return ""
}

// Kind names an error of a business function without its message, which can
// quote a value of the service.
func Kind(err error) string {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		return answer.Code
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return fmt.Sprintf("%T", err)
}

// Clean returns a reason that PostgreSQL accepts as a text.
func Clean(reason string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(reason, "\uFFFD"), "\x00", "\uFFFD")
}
