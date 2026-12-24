package logic

import (
	"context"
	"errors"

	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) WritePayment(ctx context.Context, q *gen.Queries, state *gen.Payment) error {
	return errors.New("WritePayment is not written")
}
