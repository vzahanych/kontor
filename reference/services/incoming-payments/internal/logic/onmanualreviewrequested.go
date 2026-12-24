package logic

import (
	"context"
	"errors"

	screeningv1 "reference/gen/screening/v1"
	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OnManualReviewRequested(ctx context.Context, tx *gen.Tx, e *screeningv1.ManualReviewRequested) error {
	return errors.New("OnManualReviewRequested is not written")
}
