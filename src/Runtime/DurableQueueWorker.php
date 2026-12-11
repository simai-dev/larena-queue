<?php

declare(strict_types=1);

namespace Larena\Queue\Runtime;

use Closure;
use DateInterval;
use DateTimeImmutable;
use Larena\Queue\Contracts\DeferrableJobDescriptor;
use Larena\Queue\Contracts\QueueClock;
use Larena\Queue\Contracts\QueueJobMark;
use Larena\Queue\Contracts\QueueWorker;
use Larena\Queue\Data\QueueExecutionContext;
use Larena\Queue\Data\QueueJobSnapshot;
use Larena\Queue\Exceptions\QueueExecutionCancelled;
use Larena\Queue\Exceptions\QueueExecutionTimedOut;
use Larena\Queue\Exceptions\QueueOperationFailed;
use Larena\Queue\Storage\DatabaseQueueStore;
use Throwable;

final readonly class DurableQueueWorker implements QueueWorker
{
    public function __construct(
        private JobTypeRegistry $registry,
        private DatabaseQueueStore $store,
        private QueueClock $clock,
        private QueueMetrics $metrics = new QueueMetrics(),
        // The mark kept at dispatch is restored around the handler; one that cannot be fails the job.
        private QueueJobMark $marks = new UnmarkedQueueJobs(),
    ) {
    }

    public function runNext(string $workerRef): ?QueueJobSnapshot
    {
        $lease = $this->store->claim($workerRef, $this->clock->now());
        if ($lease === null) {
            return null;
        }
        $started = hrtime(true);
        $this->metrics->wait($lease->job->jobType, self::waitedMs($lease->job, $this->clock->now()));
        $outcome = 'error';

        $deadline = $this->clock->now()->add(
            new DateInterval('PT'.$lease->job->timeoutSeconds.'S'),
        );
        $context = new QueueExecutionContext(
            jobId: $lease->job->id,
            correlationId: $lease->job->correlationId,
            attempt: $lease->job->attempts,
            lease: $lease,
            deadline: $deadline,
            clock: $this->clock,
            store: $this->store,
        );

        try {
            $context->checkpoint();
            $handler = $this->registry->handler($lease->job->jobType);
            $result = $this->underMark($lease->job->mark, static fn () => $handler->handle($context, $lease->job->payload));
            $context->checkpoint();
            if ($result->succeeded) {
                $this->store->complete($lease, $result, $this->clock->now());
                $outcome = 'ok';
            } elseif ($result->deferSeconds !== null) {
                // «Not yet»: rescheduled without spending the attempt, until the descriptor's deferral limit.
                $outcome = $this->store->defer(
                    $lease,
                    $result->deferSeconds,
                    $result->reasonCode ?? 'job_deferred',
                    $this->maxDeferrals($lease->job->jobType),
                    $result->metadata,
                    $this->clock->now(),
                ) ? 'deferred' : 'error';
            } else {
                $this->store->fail(
                    $lease,
                    $result->reasonCode ?? 'operation_failed',
                    $result->retryable,
                    false,
                    $result->metadata,
                    $this->clock->now(),
                );
            }
        } catch (QueueExecutionCancelled) {
            $outcome = 'rejected';
            $this->store->cancelLease($lease, $this->clock->now());
        } catch (QueueExecutionTimedOut) {
            $outcome = 'timeout';
            $this->store->fail(
                $lease,
                'execution_timed_out',
                true,
                true,
                [],
                $this->clock->now(),
            );
        } catch (QueueOperationFailed $exception) {
            $outcome = $exception->reasonCode === 'job_type_not_registered' ? 'rejected' : 'error';
            $this->store->fail(
                $lease,
                $exception->reasonCode,
                false,
                false,
                [],
                $this->clock->now(),
            );
        } catch (Throwable) {
            $outcome = 'error';
            $this->store->fail(
                $lease,
                'handler_exception',
                true,
                false,
                [],
                $this->clock->now(),
            );
        } finally {
            $this->metrics->job($lease->job->jobType, $outcome, (hrtime(true) - $started) / 1_000_000);
        }

        return $this->store->require($lease->job->id);
    }

    private function maxDeferrals(string $jobType): int
    {
        $descriptor = $this->registry->descriptor($jobType);

        return $descriptor instanceof DeferrableJobDescriptor
            ? $descriptor->maxDeferrals()
            : DeferrableJobDescriptor::DEFAULT_MAX_DEFERRALS;
    }

    /** From the moment the job became available (available_at, or created_at when later) until it was claimed. */
    private static function waitedMs(QueueJobSnapshot $job, DateTimeImmutable $now): float
    {
        $from = max($job->availableAt, $job->createdAt);

        return max(0.0, ((float) $now->format('U.u') - (float) $from->format('U.u')) * 1000);
    }

    /**
     * Runs the handler under the job's mark. A mark the owner cannot restore (malformed, or no owner of marks) is
     * refused before the handler runs: the job fails at once as `job_mark_unavailable`, not retried — a retry would
     * meet the same mark — and never runs without it.
     *
     * @template T
     * @param Closure(): T $handler
     * @return T
     */
    private function underMark(?string $mark, Closure $handler): mixed
    {
        $started = new \ArrayObject(['ran' => false]);
        try {
            return $this->marks->within($mark, static function () use ($handler, $started): mixed {
                $started['ran'] = true;

                return $handler();
            });
        } catch (QueueOperationFailed|QueueExecutionCancelled|QueueExecutionTimedOut $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            if ($started['ran'] === true) {
                throw $exception;
            }
            throw new QueueOperationFailed('job_mark_unavailable');
        }
    }
}
