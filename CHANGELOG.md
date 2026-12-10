# Changelog

## Unreleased

- T-039: a job keeps the mark of the process that queued it. New contract `QueueJobMark` (`capture()` at dispatch, `within()` around the handler): the dispatcher takes the mark from the dispatching process — never from the payload — and the store keeps it in the new nullable column `larena_queue_jobs.acting_mark` (migration `2026_12_11_000000_add_larena_queue_job_marks`); the worker restores it around the handler. larena/access binds its own (a person acting through a short token a machine was issued stays under the machine subjects' ceiling in the job). The default `UnmarkedQueueJobs` keeps nothing and fails a marked job as `job_mark_unavailable` rather than run it without its mark; a marked dispatch before the migration is refused the same way. Test `tests/Integration/QueueJobMarkTest.php`.
