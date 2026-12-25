package logic

import (
	"context"
	"errors"

	gatewayv1 "reference/gen/gateway/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnIncomingTransferReceived(ctx context.Context, tx *gen.Tx, e *gatewayv1.IncomingTransferReceived) error {
	return errors.New("OnIncomingTransferReceived is not written")
}
