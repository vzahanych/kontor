package db

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	deadlock             = "40P01"
	serialisationFailure = "40001"
	transactionTimeout   = "25P04"
)

// The class of an error is the first two characters of its code. These are a
// failed connection and an error of the system below PostgreSQL.
var unavailableClasses = []string{"08", "58"}

// PostgreSQL shuts down, has crashed, does not accept connections yet, or
// has no disk space or no connection left. A lack of memory is not among
// them, because a single statement can cause it.
var unavailable = []string{"57P01", "57P02", "57P03", "53100", "53300"}

// code returns the error code of PostgreSQL or of the pooler in err.
func code(err error) string {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		return answer.Code
	}
	return ""
}

// Unavailable reports whether err means that the database could not be
// reached or cannot work: no connection could be opened, a connection ended
// without an answer, the pooler or PostgreSQL refused the connection, or
// PostgreSQL cannot store data. A transaction that ran into its time limit is
// not unavailable.
func Unavailable(err error) bool {
	if code := code(err); code != "" {
		return slices.Contains(unavailableClasses, code[:2]) || slices.Contains(unavailable, code)
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
}

// repeatable names the cause for which a transaction is run again, and it
// is empty for every other error.
func repeatable(err error) string {
	switch code(err) {
	case deadlock:
		return "deadlock"
	case serialisationFailure:
		return "serialisation"
	}
	return ""
}

func outcome(ctx context.Context, err error) string {
	switch {
	case err == nil:
		return "committed"
	case Unavailable(err):
		return "unavailable"
	case ctx.Err() != nil || code(err) == transactionTimeout:
		return "timeout"
	}
	return "rolled_back"
}
