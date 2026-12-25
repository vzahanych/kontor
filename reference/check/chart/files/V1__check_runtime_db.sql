-- The table of the job check-runtime-db. It gets its policy and its rights
-- from the generated block, as every table of a service does.
create table check_runtime_db (
  tenant_id text not null check (tenant_id <> ''),
  id        bigint generated always as identity,
  reference text not null,
  primary key (tenant_id, id)
);
