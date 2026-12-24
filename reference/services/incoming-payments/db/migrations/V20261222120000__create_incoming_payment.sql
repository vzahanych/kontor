-- The columns of type bytea are classified and hold encrypted values.
create table incoming_payment (
  tenant_id         text not null default current_setting('kontor.tenant') check (tenant_id <> ''),
  id                text not null check (id <> ''),
  received_at       timestamptz not null,
  status_changed_at timestamptz not null,
  settlement_date   date not null,
  overdue           boolean not null,
  status            text not null check (status in ('received', 'in_review', 'cleared', 'blocked', 'credited', 'credit_rejected', 'returned')),
  rejection_reason  text check (rejection_reason in ('account_unknown', 'account_closed', 'account_blocked', 'currency_not_accepted')),
  transaction_id    text not null,
  end_to_end_id     bytea not null,
  amount            bytea not null,
  currency          text not null,
  debtor_name       bytea not null,
  debtor_account    bytea not null,
  creditor_name     bytea not null,
  creditor_account  bytea not null,
  remittance_info   bytea not null,
  primary key (tenant_id, id),
  check ((rejection_reason is not null) = (status in ('credit_rejected', 'returned')))
);

create index incoming_payment_status on incoming_payment (tenant_id, status, status_changed_at, id);
