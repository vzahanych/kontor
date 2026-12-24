// Package dial carries the dial function of a test to the pool. Only the
// packages below kontor/runtime/db can import it.
package dial

import (
	"context"

	"github.com/jackc/pgx/v5/pgconn"
)

type key struct{}

// With returns a context whose pool connects through fn.
func With(ctx context.Context, fn pgconn.DialFunc) context.Context {
	return context.WithValue(ctx, key{}, fn)
}

// From returns the function that With stored in ctx, and nil without one.
func From(ctx context.Context) pgconn.DialFunc {
	fn, _ := ctx.Value(key{}).(pgconn.DialFunc)
	return fn
}
