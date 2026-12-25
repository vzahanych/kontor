# The package `jobs`

`jobs` is the package of the runtime library that calls the periodic jobs of a service. It runs each job once per interval and tenant across all replicas, and it keeps a record of every run. It is the eighth package in the order of implementation and the last one of step 2, and it needs `db` alone.

This document describes the design of the package and of its table. It implements the section "Periodic jobs" of the first version. The package is written in the folder `runtime/jobs/`. What the document states about PostgreSQL was observed against the PostgreSQL 18.7 of the local environment, in trials with `psql` in sessions of the application role and by the job of the section "Tests".

## Task

The package has three tasks, and each of them concerns the runs of the declared jobs.

1. **The schedule.** The package determines when a run of a job is due for each tenant of the environment.
2. **The run.** It lets one replica call the business function, in a transaction that also stores the outcome of the run.
3. **The repeat.** It repeats a run that failed until the run succeeds or the next one is due.

A job acts on the state of the service, such as the payments that have waited too long, and not on an input that arrives. The package therefore needs no store for work that waits. A run that did not take place leaves its work to the next one, which finds the same payments again.

## The runs

A run is identified by the tenant, the job and its scheduled time. The scheduled times of a job are the multiples of its interval in UTC, so a job of one minute is due at every full minute and a job of 24 hours at midnight. Every replica derives them from its clock alone, and all replicas arrive at the same times without talking to each other.

A run is due until the next one is. A replica that starts at three o'clock therefore finds the daily run of midnight due when no other replica has ended it, and it begins the run at once. A new job and a new tenant get their first run in the same way, directly after the rollout and not at the next multiple of the interval.

Runs that nobody started while the service stood still are not made up for. The run that is due when the service returns does their work, because it acts on the present state.

A clock that is wrong moves the runs of its replica and does not double them. Two replicas with different clocks claim the same scheduled times, and the second one finds each run ended.

## Interface

The interface consists of a job, a configuration and a scheduler with one method. The sketch shows it.

```go
// Job is a business function that is called at an interval.
type Job struct {
	Name  string
	Every time.Duration
	Run   func(ctx context.Context, tx db.Tx) (done bool, err error)
}

type Config struct {
	Service         string
	Jobs            []Job
	EnvironmentFile string
}

// Open returns when the database has answered a read of the job runs.
func Open(ctx context.Context, pool *db.Pool, cfg Config) (*Scheduler, error)

// Run calls the jobs until ctx ends.
func (s *Scheduler) Run(ctx context.Context)
```

The generated `main.go` opens the scheduler in a process of the role `jobs` and passes one `Job` for every entry of the manifest, and one more for the verification of the audit log, which `15-audit-package.md` describes. `Open` refuses a configuration without the name of the service, which the audit records of the jobs name, a job without a name, two jobs of one name and an interval outside the limits of the table below. It then reads the table of the runs, and it repeats a failed read after a wait of one second that doubles up to one minute, as the packages before it do.

The business function receives the transaction of one tenant and returns whether its work is done. A transaction ends after 30 seconds, as `05-db-package.md` describes, so a job with more work handles a part of it in each call. It returns false while work remains. The package then commits the part and calls the function again in a new transaction.

The function refuses a run with `runtime.Refuse`, as it refuses an event.

The tenants come from the settings of the environment, because no other part of the framework knows all of them. The key `tenants` of the file `/etc/kontor/environment.json` lists their names.

```json
{
  "tenants": ["bank-a", "bank-b"]
}
```

A tenant is added with a rollout, like every change of a setting. `Open` returns an error when the list is missing or empty or names a tenant twice, so a process without the list does not run its jobs for nobody in silence.

The following values are fixed in the package and are no settings.

| Value | Fixed at |
| --- | --- |
| Shortest and longest interval of a job | 1 second and 30 days |
| Wait after a failed attempt | 1 second, doubled after each further one up to 1 minute |
| Wait after an outage | 1 second, doubled after each further one up to 10 seconds |
| Wait while another replica works on the run | 5 seconds |
| Age at which the row of a run is removed | 90 days after its scheduled time |
| Interval at which old rows are removed | 1 hour |

## The table

The package has one table in the schema `kontor`, which holds a row for each run that was started.

```sql
create table kontor.job_runs (
  tenant_id    text not null check (tenant_id <> ''),
  job          text not null check (job <> ''),
  scheduled_at timestamptz not null,
  state        text not null check (state in ('open', 'done', 'failed', 'refused')),
  failures     integer not null default 0,
  reason       text,
  changed_at   timestamptz not null default clock_timestamp(),
  primary key (tenant_id, job, scheduled_at),
  check ((state in ('failed', 'refused')) = (reason is not null))
);

create index job_runs_scheduled_at on kontor.job_runs (scheduled_at);
```

The state of a row changes until the run has ended.

| State | Meaning | Ended |
| --- | --- | --- |
| `open` | A part of the work is committed, and more remains | No |
| `done` | The business function has done its work | Yes |
| `failed` | The last attempt failed | No |
| `refused` | The business function refused the run | Yes |

A run that is `open` or `failed` when the next one is due keeps this state for good. The table therefore shows which runs did not succeed, and a scheduled time without a row shows that no attempt at the run was committed. `failures` counts the attempts that failed or were refused, and `reason` is the error of the last one. The reason can quote a value of the service, so the package writes it to this table alone and to no log line, span or metric.

The generator for runtime tables writes the migration of the table.

### The policies and the rights

A transaction of a tenant works on the runs of its tenant, and a transaction without a tenant reads and removes the rows of every tenant.

```sql
alter table kontor.job_runs enable row level security;
alter table kontor.job_runs force row level security;
create policy claim on kontor.job_runs for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.job_runs for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true) or coalesce(current_setting('kontor.tenant', true), '') = '');
create policy change on kontor.job_runs for update to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
create policy prune on kontor.job_runs for delete to incoming_payments_app
  using (coalesce(current_setting('kontor.tenant', true), '') = '');
grant insert, select, update, delete on kontor.job_runs to incoming_payments_app;
```

The policy for the update does not protect a run that has ended. The trial restricted it to the states `open` and `failed`, and PostgreSQL then ended the claim of a finished run with an error, because it applies the policy before the condition of the statement. The condition in the statements of the package is what keeps an ended run as it is. The table is a working record of the framework and no audit log. The audit record of what a job changed is written by `audit`, as for every change.

## Running a job

Each job of each tenant has a goroutine of its own in every replica. A slow job of one tenant therefore delays no other job and no other tenant, and the size of the pool of `db` limits how many of them have a transaction at the same time.

### The claim

A replica claims a run with the first statement of the transaction in which it calls the business function.

```sql
-- name: JobsClaim :one
with lock as materialized (
  select pg_try_advisory_xact_lock(1802464874, $3) as free
), claim as (
  insert into kontor.job_runs as run (tenant_id, job, scheduled_at, state)
  select current_setting('kontor.tenant', true), $1, $2, 'open' from lock where free
  on conflict (tenant_id, job, scheduled_at) do update
  set state = 'open', reason = null, changed_at = excluded.changed_at
  where run.state in ('open', 'failed') returning 1
)
select free, exists (select from claim) from lock
```

The statement has three results.

| `free` | Claim | What the replica does |
| --- | --- | --- |
| True | True | Calls the business function |
| True | False | Nothing more, because the run has ended |
| False | False | Asks again after 5 seconds, because another replica works on the job |

The row and the change of the function are committed together. A replica that crashes during a run therefore leaves neither, and another replica runs the job within 5 seconds of the end of that transaction. If the row were committed before the call, a crash would lose the run, and if it were committed after it, a crash would let the job take effect twice.

The advisory lock belongs to the job and the tenant and not to the run, and it ends with the transaction. A run that takes longer than its interval thus keeps the next one from starting beside it, in its own replica and in every other. Its number is the FNV-1a hash of the tenant and the job. Two jobs whose hashes are equal wait for each other, which delays a run and loses none.

The lock is tried and not waited for. The insert alone would order the replicas as well, but the second one would wait inside PostgreSQL for the whole run of the first, with a connection of the pooler and one of PostgreSQL in use. The trial showed both: the claim with the lock returned at once, and a claim that passed the lock waited until the other transaction ended and then found the run ended.

### The end of a run

A run is ended by a second statement of the same transaction when the function returns true.

```sql
-- name: JobsFinish :exec
update kontor.job_runs set state = 'done', changed_at = clock_timestamp()
where tenant_id = current_setting('kontor.tenant', true) and job = $1 and scheduled_at = $2
```

When the function returns false, the transaction commits with the state `open`, and the replica claims the same run again. When the next run has become due in the meantime, the replica claims that one. It continues with the work that remains, and the earlier run stays `open`.

A commit whose answer is lost is resolved by the row. The replica stores a failure, the statement of the next section finds the run ended and changes nothing, and the replica goes on to the next run.

## Failed attempts

An attempt fails when the function returns an error, panics or exceeds the time of the transaction. The transaction is rolled back with the claim, and the package stores the failure in a second one.

```sql
-- name: JobsFail :one
insert into kontor.job_runs as run (tenant_id, job, scheduled_at, state, failures, reason)
values (current_setting('kontor.tenant', true), $1, $2, $3, 1, $4)
on conflict (tenant_id, job, scheduled_at) do update
set state = excluded.state, failures = run.failures + 1, reason = excluded.reason, changed_at = excluded.changed_at
where run.state in ('open', 'failed') returning failures
```

The run is repeated until it succeeds or the next one is due, and there is no largest number of attempts. An event is held after five attempts because the events behind it wait. Nothing waits behind a run, and a daily job that gave up after 15 seconds would miss a day because of an outage of a minute.

The wait follows from the number of failures in the table, so a restart of the process does not begin at one second again. Every replica repeats a failed run on its own. With two replicas a run that keeps failing is therefore attempted about twice a minute, and never by both at the same time.

A refusal ends the run with the state `refused`, and the transaction that stores this state writes an audit record. The same run would be refused again, and the next one is called at its time.

An error counts as a failure under the rule of the section "Failed attempts" of `10-events-package.md`. An error before the call, an error with which PostgreSQL reports its own outage and an outage of another component, such as Vault, are no failures. The attempt is repeated after its wait and leaves no row. `jobs` and `events` share this rule, the handling of a panic, the waits and the loop of the start in the package `runtime/internal/attempt`, which no service can import.

## Old runs

Once an hour every replica removes the rows whose scheduled time lies 90 days back.

```sql
-- name: JobsPrune :exec
delete from kontor.job_runs where scheduled_at < now() - make_interval(secs => $1)
```

The statement runs in a transaction of the scope `Shared`, which is the only work of the package without a tenant next to the read of the start. The first removal comes at a random moment within the first hour, so the replicas do not remove rows together. A job of one minute adds 60 rows an hour for each tenant, so one statement removes them without the batches of `inbox`.

The age is longer than the longest interval, because a row that is removed while its run is due would let the run take place a second time.

## The stop

`Run` returns when its context ends, which is the stop signal in a service. The signal ends every wait and never a transaction, so the call in hand finishes and commits. A run whose work remains stays `open`, and another replica continues it.

The work in hand lasts at most 70 seconds: the 35 seconds of the transaction and, when the function failed at the end of that time, the 35 seconds of the one that stores the failure. The grace period of a pod of the role `jobs` has to exceed that time, together with the wait and the last export of `04-telemetry-package.md`.

## Telemetry

The package creates a span for each attempt and publishes three metrics.

The span `jobs.run` begins a trace of its own, with the transaction below it. It carries the job, the tenant, the scheduled time and the outcome. An attempt at a run that another replica works on or has ended has the outcome `busy` or `ended`, and the metrics leave it out.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.jobs.attempts` | Counter | The attempts | `job_name`, `outcome` |
| `kontor.jobs.attempt.duration` | Histogram, seconds | The time of an attempt | `job_name` |
| `kontor.jobs.delay` | Gauge, seconds | The time since the scheduled time of the first run that has not ended, for the tenant with the longest | `job_name` |

- **`outcome`** is `done`, `continued`, `refused`, `failed` or `unavailable`. The value `continued` stands for a call after which work remained.
- **`job_name`** is not called `job`, because Prometheus stores the name of the service under that label.

The gauge is the value for an alert. It is zero while no run is due, and it grows across the intervals for as long as no run ends, whether the function fails, the database is missing or a transaction hangs. A refused run ends and sets it to zero, so an alert on refusals needs the counter.

The package writes a log line for each attempt that failed or was refused, with the kind of the error and the number of failures, and for each one that the database or another component did not allow.

## What the environment provides

The package needs three things from the environment, and the local environment provides one of them outside of a run of `check.sh`.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| PostgreSQL behind the pooler, as `05-db-package.md` describes | The chart `platform` | Present |
| The table `kontor.job_runs` with its policies and rights | The generator for runtime tables | Missing outside of a run of `check.sh`, whose job of the migration certificate applies the generated migrations |
| The key `tenants` in the settings of the environment | The deployment generator from step 5 on | Missing, so the chart `check` adds it to the file of its jobs |

## Tests

The package is tested in two ways, as the earlier packages are.

The first group of tests needs no environment. It uses the stand-in for the pooler on the simulated clock of `testing/synctest`. The tests cover the scheduled times for two tenants, a run that another replica works on or has ended, a run in several parts, the waits after failures and the change to the next run, a panic, a refusal, a database that is missing before and after the call, a run that ended while its failure was stored, the stop, the removal of old rows, the refused configurations, the wait for the table and the telemetry.

The second group runs in the local environment as the job `check-runtime-jobs` of the chart `check`, under the service account `incoming-payments`, with a program of the folder `reference/check/jobs/`. The package is complete when the job shows eight things.

1. Two replicas run a job of two seconds once for each interval and tenant. The runs have no gap when the replica that began is stopped.
2. The runs of a job that takes longer than its interval do not overlap.
3. A run whose work remains is called again until it is done.
4. A run that fails, and one during whose call PostgreSQL reports that it ends the connection, is repeated, and its row counts the first alone as a failure.
5. A refused run is stored with its reason and not repeated.
6. A tenant changes its own runs alone, and only a transaction without a tenant removes rows.
7. Jaeger holds the span of a run at the root of its trace, with the transaction and the claim below it.
8. Prometheus holds the number of attempts for the outcomes of the test.

## Not part of the package

The following parts concern a job and belong elsewhere.

- **The declaration.** The manifest names the jobs with their intervals, and the generators of step 3 write the empty business function and the lines of `main.go`.
- **The audit record of a change.** `eventstore` writes it for an event that a job records. The scheduler provides the cause, and it writes the record of a refused run itself, as `15-audit-package.md` describes.
- **The tasks of the runtime library itself.** `inbox` and `jobs` remove their old rows in loops of their own, because these tasks belong to no tenant and are correct when they run twice.
- **The alerts.** The package publishes the values, and the first version has no component that evaluates them.

## Decisions

Fifteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Scheduled time | The multiples of the interval in UTC, by the clock of the replica | The runs |
| Time for which a run is due | Until the next one is | The runs |
| Missed runs | Not made up for | The runs |
| Tenants | A list in the settings of the environment | Interface |
| Long work | Divided by the function, which returns whether it is done | Interface |
| Record of a run | One row with a state, the number of failures and the last reason | The table |
| Claim | The first statement of the transaction of the business function | The claim |
| Overlap | Excluded for a job and a tenant by an advisory lock of the transaction, which is tried and not waited for | The claim |
| Parallel work | One goroutine for each job and tenant | Running a job |
| Attempts | Without a limit until the next run is due, with waits of up to one minute | Failed attempts |
| Refusal | Ends the run | Failed attempts |
| Kind of a failure | The rule of `events` | Failed attempts |
| Old runs | Removed after 90 days | Old runs |
| Trace | One for each attempt | Telemetry |
| Value for an alert | The delay of the first run that has not ended | Telemetry |

## Open points

The following points are known and not solved by the design of the package.

- **Times of a calendar.** A job that has to run at a local time, on business days or after the close of a business date cannot be declared, because the manifest states an interval alone. The reference service has no such job.
- **The scheduled time in the function.** The business function does not receive the scheduled time of its run. A job that works for a business date needs it, and it would be added together with the times of a calendar.
- **The number of tenants.** Every replica holds one goroutine for each job and tenant, and all of them claim at the same moment. With hundreds of tenants the runs wait for the connections of the pool, and a claim that waits for more than 30 seconds is repeated as an outage.
