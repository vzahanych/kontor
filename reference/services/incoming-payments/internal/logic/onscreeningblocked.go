package logic

import (
	"context"
	"errors"

	screeningv1 "reference/gen/screening/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnScreeningBlocked(ctx context.Context, tx *gen.Tx, e *screeningv1.ScreeningBlocked) error {
	return errors.New("OnScreeningBlocked is not written")
}
