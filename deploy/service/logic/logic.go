// Package logic holds the business functions with which the programs test the
// generated code of incoming-payments. They are shorter than the ones of the
// service, and the embedded interface is nil, so every function that is
// missing here panics.
package logic

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	"kontor/runtime"
	gatewayv1 "reference/gen/gateway/v1"
	incomingpaymentsv1 "reference/gen/incomingpayments/v1"
	paymentv1 "reference/gen/payment/v1"
	screeningv1 "reference/gen/screening/v1"
	"reference/services/incoming-payments/internal/gen"
)

// batch is smaller than the number of payments that wait, so the job is
// called again.
const batch = 5

type Logic struct {
	gen.Logic
}

func (*Logic) OnPaymentMessageReceived(ctx context.Context, tx *gen.Tx, e *gatewayv1.PaymentMessageReceived) error {
	p, err := tx.LoadPayment(ctx, e.PaymentId)
	if err != nil {
		return err
	}
	if p.Version() != 0 {
		return runtime.Refuse("the payment exists")
	}
	return p.RecordIncomingPaymentReceived(ctx, &incomingpaymentsv1.IncomingPaymentReceived{PaymentId: e.PaymentId, Payment: e.Payment, ReceivedAt: e.ReceivedAt})
}

// OnReturnMessageSent records two events, because the table accepts a returned
// payment only with a reason.
func (*Logic) OnReturnMessageSent(ctx context.Context, tx *gen.Tx, e *gatewayv1.ReturnMessageSent) error {
	p, err := existing(ctx, tx, e.PaymentId)
	if err != nil {
		return err
	}
	err = p.RecordIncomingPaymentCreditRejected(ctx, &incomingpaymentsv1.IncomingPaymentCreditRejected{
		PaymentId: e.PaymentId, Reason: paymentv1.CreditRejectionReason_CREDIT_REJECTION_REASON_ACCOUNT_CLOSED, RejectedAt: e.SentAt,
	})
	if err != nil {
		return err
	}
	return p.RecordIncomingPaymentReturned(ctx, &incomingpaymentsv1.IncomingPaymentReturned{PaymentId: e.PaymentId, ReturnId: e.ReturnId, ReturnedAt: e.SentAt})
}

// OnManualReviewRequested fails while the payment is missing, so the key is
// held until an operator releases it.
func (*Logic) OnManualReviewRequested(ctx context.Context, tx *gen.Tx, e *screeningv1.ManualReviewRequested) error {
	p, err := tx.LoadPayment(ctx, e.PaymentId)
	if err != nil {
		return err
	}
	if p.Version() == 0 {
		return errors.New("the payment has not arrived")
	}
	return p.RecordIncomingPaymentReviewRequested(ctx, &incomingpaymentsv1.IncomingPaymentReviewRequested{PaymentId: e.PaymentId, ScreeningId: e.ScreeningId, RequestedAt: e.RequestedAt})
}

func (*Logic) OnScreeningCleared(ctx context.Context, tx *gen.Tx, e *screeningv1.ScreeningCleared) error {
	p, err := existing(ctx, tx, e.PaymentId)
	if err != nil {
		return err
	}
	return p.RecordIncomingPaymentCleared(ctx, &incomingpaymentsv1.IncomingPaymentCleared{PaymentId: e.PaymentId, ScreeningId: e.ScreeningId, ClearedAt: e.ClearedAt})
}

func (*Logic) GetIncomingPayment(ctx context.Context, q *gen.Queries, req *incomingpaymentsv1.GetIncomingPaymentRequest) (*incomingpaymentsv1.GetIncomingPaymentResponse, error) {
	row, err := q.GetPayment(ctx, req.PaymentId)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, runtime.NotFound("the payment does not exist")
	}
	if err != nil {
		return nil, err
	}
	response := &incomingpaymentsv1.GetIncomingPaymentResponse{
		Summary: &incomingpaymentsv1.IncomingPaymentSummary{
			PaymentId:       row.ID,
			Status:          incomingpaymentsv1.IncomingPaymentStatus(incomingpaymentsv1.IncomingPaymentStatus_value["INCOMING_PAYMENT_STATUS_"+strings.ToUpper(row.Status)]),
			ReceivedAt:      timestamppb.New(row.ReceivedAt),
			StatusChangedAt: timestamppb.New(row.StatusChangedAt),
			Overdue:         row.Overdue,
		},
		Payment: &paymentv1.Payment{
			TransactionId:  row.TransactionID,
			EndToEndId:     string(row.EndToEndID),
			Amount:         &paymentv1.Amount{MinorUnits: string(row.Amount), Currency: row.Currency},
			SettlementDate: row.SettlementDate.Format(time.DateOnly),
			Debtor:         &paymentv1.Party{Name: string(row.DebtorName), Account: string(row.DebtorAccount)},
			Creditor:       &paymentv1.Party{Name: string(row.CreditorName), Account: string(row.CreditorAccount)},
			RemittanceInfo: string(row.RemittanceInfo),
		},
	}
	if row.RejectionReason != nil {
		response.RejectionReason = paymentv1.CreditRejectionReason(paymentv1.CreditRejectionReason_value["CREDIT_REJECTION_REASON_"+strings.ToUpper(*row.RejectionReason)])
	}
	return response, nil
}

func existing(ctx context.Context, tx *gen.Tx, id string) (*gen.PaymentObject, error) {
	p, err := tx.LoadPayment(ctx, id)
	if err == nil && p.Version() == 0 {
		err = runtime.Refuse("the payment does not exist")
	}
	return p, err
}

func (*Logic) OverdueCheck(ctx context.Context, tx *gen.Tx) (done bool, err error) {
	now := time.Now()
	ids, err := tx.ListWaitingPayments(ctx, gen.ListWaitingPaymentsParams{Status: "received", ChangedBefore: now, BatchSize: batch})
	if err != nil {
		return false, err
	}
	for _, id := range ids {
		p, err := tx.LoadPayment(ctx, id)
		if err != nil {
			return false, err
		}
		err = p.RecordIncomingPaymentOverdue(ctx, &incomingpaymentsv1.IncomingPaymentOverdue{
			PaymentId: id, WaitingSince: p.State.StatusChangedAt, DetectedAt: timestamppb.New(now),
		})
		if err != nil {
			return false, err
		}
	}
	return len(ids) < batch, nil
}

func (*Logic) ApplyIncomingPaymentReceived(state *gen.Payment, e *incomingpaymentsv1.IncomingPaymentReceived) {
	state.PaymentId = e.PaymentId
	state.Status = "received"
	state.Payment = e.Payment
	state.ReceivedAt = e.ReceivedAt
	state.StatusChangedAt = e.ReceivedAt
}

func (*Logic) ApplyIncomingPaymentReviewRequested(state *gen.Payment, e *incomingpaymentsv1.IncomingPaymentReviewRequested) {
	state.Status = "in_review"
	state.StatusChangedAt = e.RequestedAt
}

func (*Logic) ApplyIncomingPaymentCleared(state *gen.Payment, e *incomingpaymentsv1.IncomingPaymentCleared) {
	state.Status = "cleared"
	state.StatusChangedAt = e.ClearedAt
}

func (*Logic) ApplyIncomingPaymentCreditRejected(state *gen.Payment, e *incomingpaymentsv1.IncomingPaymentCreditRejected) {
	state.Status = "credit_rejected"
	state.StatusChangedAt = e.RejectedAt
	state.RejectionReason = e.Reason
}

func (*Logic) ApplyIncomingPaymentReturned(state *gen.Payment, e *incomingpaymentsv1.IncomingPaymentReturned) {
	state.Status = "returned"
	state.StatusChangedAt = e.ReturnedAt
}

func (*Logic) ApplyIncomingPaymentOverdue(state *gen.Payment, _ *incomingpaymentsv1.IncomingPaymentOverdue) {
	state.Overdue = true
}

func (*Logic) WritePayment(ctx context.Context, q *gen.Queries, state *gen.Payment) error {
	settled, err := time.Parse(time.DateOnly, state.Payment.SettlementDate)
	if err != nil {
		return err
	}
	row := gen.UpsertPaymentParams{
		ID:              state.PaymentId,
		ReceivedAt:      state.ReceivedAt.AsTime(),
		StatusChangedAt: state.StatusChangedAt.AsTime(),
		SettlementDate:  settled,
		Overdue:         state.Overdue,
		Status:          state.Status,
		TransactionID:   state.Payment.TransactionId,
		EndToEndID:      gen.IncomingPaymentEndToEndID(state.Payment.EndToEndId),
		Amount:          gen.IncomingPaymentAmount(state.Payment.Amount.MinorUnits),
		Currency:        state.Payment.Amount.Currency,
		DebtorName:      gen.IncomingPaymentDebtorName(state.Payment.Debtor.Name),
		DebtorAccount:   gen.IncomingPaymentDebtorAccount(state.Payment.Debtor.Account),
		CreditorName:    gen.IncomingPaymentCreditorName(state.Payment.Creditor.Name),
		CreditorAccount: gen.IncomingPaymentCreditorAccount(state.Payment.Creditor.Account),
		RemittanceInfo:  gen.IncomingPaymentRemittanceInfo(state.Payment.RemittanceInfo),
	}
	if state.RejectionReason == paymentv1.CreditRejectionReason_CREDIT_REJECTION_REASON_ACCOUNT_CLOSED {
		row.RejectionReason = new("account_closed")
	}
	return q.UpsertPayment(ctx, row)
}
