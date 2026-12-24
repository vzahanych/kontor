package logic

import (
	"context"
	"errors"

	screeningv1 "reference/gen/screening/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnScreeningCleared(ctx context.Context, tx *gen.Tx, e *screeningv1.ScreeningCleared) error {
	return errors.New("OnScreeningCleared is not written")
}
