package logic

import (
	"context"
	"errors"

	incomingpaymentsv1 "reference/gen/incomingpayments/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) GetIncomingPayment(ctx context.Context, q *gen.Queries, req *incomingpaymentsv1.GetIncomingPaymentRequest) (*incomingpaymentsv1.GetIncomingPaymentResponse, error) {
	return nil, errors.New("GetIncomingPayment is not written")
}
