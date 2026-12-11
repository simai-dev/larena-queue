# Larena Queue

Mandatory system package for governed background execution, load smoothing, retry, timeout, worker supervision and hosting-safe operation scheduling across Larena packages.

The current bounded runtime provides registered, database-backed jobs with
idempotent dispatch, deterministic priority, persisted attempts, expiring
leases, heartbeat, retry, timeout, cooperative cancellation, crash reclaim and
sanitized diagnostics. Laravel applications discover the package provider and
its reversible Queue-owned migrations.

A handler that must wait for something not ready yet returns
`QueueJobResult::retryLater($delaySeconds, $reasonCode)`: the job becomes
`deferred`, keeps its reason and runs again after the delay (1 s to 1 hour)
without spending an attempt. Deferrals are counted apart and bounded by the
descriptor's `maxDeferrals` (`DeferrableJobDescriptor`, default 288 — about a
day at five minutes); past it the job fails with `job_deferral_limit_reached`.
A deferred job is cancelled at once; a retry by hand starts the count afresh.

The package also registers `larena:queue-work`. The command processes one job
by default and accepts a bounded `--max-jobs=1..100` option, so an external
process supervisor can invoke it without embedding consumer business logic or
turning Queue into a scheduler.

When `larena/monitoring` is installed, the worker reports `queue.job` (run
duration, tags `job_type` and `outcome` ok / error / timeout / rejected, and
skipped with `reason` deferred for a «not yet») and
`queue.wait` (from `available_at` to the claim) through its `Metrics` contract,
and the provider declares them by registering `monitoring.yaml` in the metric
catalog. Queue does not depend on monitoring: the contract is resolved from the
container only when bound, otherwise nothing is recorded.

Consumers keep ownership of authorization, Audit policy, payload validation
and business execution. Queue stores bounded payloads and result metadata but
does not store raw secrets or absorb consumer business logic.

A job keeps the mark of the process that queued it (`QueueJobMark`; larena/access
binds its owner for a person's short token a machine was issued). The mark is
taken at dispatch, never from the payload, kept in the job row (`acting_mark`)
and given back around the handler, so the job's own Access checks stay under the
ceiling it was queued under. A mark that cannot be kept refuses the dispatch; a
mark the owner cannot restore (no owner, or a spoiled one) fails the job at once
as `job_mark_unavailable` before the handler runs, without spending attempts.
Whether the table keeps marks is asked once per process and connection.

The exception: Laravel's own queue (`Bus`, `dispatch()`, `ShouldQueue` jobs,
queued mail and notifications) carries no mark. A job queued there from a token
request runs without the ceiling. No Larena package and no Root code uses it as
of 2026-12-11; work that may be started from a token request and asks Access
must go through this package, not Laravel's queue.

This is not a general workflow engine or a production-readiness claim. Signed
web tick, schedules, remote brokers, frontend and process supervision are not
part of this runtime slice.

Canonical specifications are in `simai/larena-specs`.
