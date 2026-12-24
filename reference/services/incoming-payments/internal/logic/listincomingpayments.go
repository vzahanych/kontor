package logic

import (
	"context"
	"errors"

	incomingpaymentsv1 "reference/gen/incomingpayments/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) ListIncomingPayments(ctx context.Context, q *gen.Queries, req *incomingpaymentsv1.ListIncomingPaymentsRequest) (*incomingpaymentsv1.ListIncomingPaymentsResponse, error) {
	return nil, errors.New("ListIncomingPayments is not written")
}
