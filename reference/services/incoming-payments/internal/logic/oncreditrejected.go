package logic

import (
	"context"
	"errors"

	bookingv1 "reference/gen/booking/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnCreditRejected(ctx context.Context, tx *gen.Tx, e *bookingv1.CreditRejected) error {
	return errors.New("OnCreditRejected is not written")
}
