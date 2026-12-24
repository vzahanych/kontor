package logic

import (
	"context"
	"errors"

	gatewayv1 "reference/gen/gateway/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnPaymentMessageReceived(ctx context.Context, tx *gen.Tx, e *gatewayv1.PaymentMessageReceived) error {
	return errors.New("OnPaymentMessageReceived is not written")
}
