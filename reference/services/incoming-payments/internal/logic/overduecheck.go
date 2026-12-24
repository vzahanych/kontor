package logic

import (
	"context"
	"errors"

	"reference/services/incoming-payments/internal/gen"
)

func (l *Logic) OverdueCheck(ctx context.Context, tx *gen.Tx) (done bool, err error) {
	return false, errors.New("OverdueCheck is not written")
}
