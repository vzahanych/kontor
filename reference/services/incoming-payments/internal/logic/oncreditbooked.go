package logic

import (
	"context"
	"errors"

	bookingv1 "reference/gen/booking/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnCreditBooked(ctx context.Context, tx *gen.Tx, e *bookingv1.CreditBooked) error {
	return errors.New("OnCreditBooked is not written")
}
