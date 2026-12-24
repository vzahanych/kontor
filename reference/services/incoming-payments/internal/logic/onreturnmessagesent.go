package logic

import (
	"context"
	"errors"

	gatewayv1 "reference/gen/gateway/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnReturnMessageSent(ctx context.Context, tx *gen.Tx, e *gatewayv1.ReturnMessageSent) error {
	return errors.New("OnReturnMessageSent is not written")
}
