create table card (
  tenant_id   text not null default current_setting('kontor.tenant') check (tenant_id <> ''),
  id          text not null check (id <> ''),
  holder_name bytea not null,
  frozen      boolean not null,
  primary key (tenant_id, id)
);
