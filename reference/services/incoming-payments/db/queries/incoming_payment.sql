-- name: UpsertPayment :exec
insert into incoming_payment (
  id, received_at, status_changed_at, settlement_date, overdue, status, rejection_reason,
  transaction_id, end_to_end_id, amount, currency,
  debtor_name, debtor_account, creditor_name, creditor_account, remittance_info
) values (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16
)
on conflict (tenant_id, id) do update set
  status_changed_at = excluded.status_changed_at,
  overdue = excluded.overdue,
  status = excluded.status,
  rejection_reason = excluded.rejection_reason;

-- name: GetPayment :one
select id, received_at, status_changed_at, settlement_date, overdue, status, rejection_reason,
  transaction_id, end_to_end_id, amount, currency,
  debtor_name, debtor_account, creditor_name, creditor_account, remittance_info
from incoming_payment
where id = $1;

-- name: ListPayments :many
select id, received_at, status_changed_at, overdue, status
from incoming_payment
where status = @status
  and (status_changed_at, id) > (@after_changed_at::timestamptz, @after_id::text)
order by status_changed_at, id
limit @page_size;

-- name: ListWaitingPayments :many
select id
from incoming_payment
where status = @status
  and not overdue
  and status_changed_at < @changed_before
order by status_changed_at, id
limit @batch_size;
