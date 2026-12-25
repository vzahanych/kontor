-- The columns of type bytea are classified and hold encrypted values.
create table incoming_payment (
  tenant_id         text not null default current_setting('kontor.tenant') check (tenant_id <> ''),
  id                text not null check (id <> ''),
  received_at       timestamptz not null,
  status_changed_at timestamptz not null,
  settlement_date   date not null,
  overdue           boolean not null,
  status            text not null check (status in ('received', 'in_review', 'cleared', 'blocked', 'credited', 'credit_rejected', 'returned')),
  rejection_reason  text check (rejection_reason in ('account_unknown', 'account_closed', 'account_blocked', 'asset_not_accepted')),
  network           text not null,
  -- The units of the amount, which have another data class than the transfer.
  amount            bytea not null,
  -- The JSON form of transfer.v1.IncomingTransfer without the units of the amount.
  transfer          bytea not null,
  primary key (tenant_id, id),
  check ((rejection_reason is not null) = (status in ('credit_rejected', 'returned')))
);

create index incoming_payment_status on incoming_payment (tenant_id, status, status_changed_at, id);
