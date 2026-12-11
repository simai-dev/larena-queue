<?php

declare(strict_types=1);

// A job keeps the mark of the process that queued it (QueueJobMark) and runs under it: the mark is taken from the
// dispatching process — never from the payload — kept in the job row, and given back around the handler. Without an
// owner of marks nothing is kept, and a job kept with a mark is refused rather than run without it.

use Illuminate\Database\Capsule\Manager as Capsule;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Facade;
use Larena\Queue\Contracts\QueueJobHandler;
use Larena\Queue\Contracts\QueueJobMark;
use Larena\Queue\Data\DispatchRequest;
use Larena\Queue\Data\QueueExecutionContext;
use Larena\Queue\Data\QueueJobResult;
use Larena\Queue\Enums\JobStatus;
use Larena\Queue\Enums\QueuePriority;
use Larena\Queue\Exceptions\QueueOperationFailed;
use Larena\Queue\Runtime\DurableQueueDispatcher;
use Larena\Queue\Runtime\DurableQueueWorker;
use Larena\Queue\Runtime\ImmutableJobDescriptor;
use Larena\Queue\Runtime\JobTypeRegistry;
use Larena\Queue\Runtime\UnmarkedQueueJobs;
use Larena\Queue\Storage\DatabaseQueueStore;
use Larena\Queue\Tests\Support\FrozenQueueClock;

require_once dirname(__DIR__, 2).'/vendor/autoload.php';

function queue_mark_assert(bool $condition, string $message): void
{
    if (!$condition) {
        throw new RuntimeException($message);
    }
}

/** A stand-in owner of marks: the "process" says what `$current` holds; a job runs with `$inside` set to its mark. */
final class RecordingQueueJobMark implements QueueJobMark
{
    public ?string $current = null;

    public ?string $inside = null;

    public function capture(): ?string
    {
        return $this->current;
    }

    public function within(?string $mark, Closure $run): mixed
    {
        $previous = $this->inside;
        $this->inside = $mark;
        try {
            return $run();
        } finally {
            $this->inside = $previous;
        }
    }
}

$databasePath = sys_get_temp_dir().'/larena-queue-mark-'.bin2hex(random_bytes(8)).'.sqlite';
touch($databasePath);
$capsule = new Capsule();
$capsule->addConnection(['driver' => 'sqlite', 'database' => $databasePath, 'foreign_key_constraints' => true]);
$capsule->setAsGlobal();
$container = new Application(dirname(__DIR__, 2));
$container->instance('db', $capsule->getDatabaseManager());
$container->instance('db.schema', $capsule->getConnection()->getSchemaBuilder());
Facade::setFacadeApplication($container);
(require dirname(__DIR__, 2).'/database/migrations/2026_07_26_000000_create_larena_queue_tables.php')->up();
(require dirname(__DIR__, 2).'/database/migrations/2026_10_22_000000_add_larena_queue_job_deferrals.php')->up();

try {
    $clock = new FrozenQueueClock(new DateTimeImmutable('2026-12-11T00:00:00Z'));
    $connection = $capsule->getConnection();
    $store = new DatabaseQueueStore($connection);
    $registry = new JobTypeRegistry();
    $marks = new RecordingQueueJobMark();
    $dispatcher = new DurableQueueDispatcher($registry, $store, $clock, $marks);
    $worker = new DurableQueueWorker($registry, $store, $clock, marks: $marks);
    /** @var ArrayObject<int, ?string> $seen */
    $seen = new ArrayObject();
    $registry->register(
        new ImmutableJobDescriptor('tests.marked', 'tests.marked', 'test:tests.marked', 60, 1, 0, 10, QueuePriority::Normal, 'consumer_owned', 'schema://tests/marked'),
        new class($marks, $seen) implements QueueJobHandler {
            /** @param ArrayObject<int, ?string> $seen */
            public function __construct(private RecordingQueueJobMark $marks, private ArrayObject $seen)
            {
            }

            public function handle(QueueExecutionContext $context, array $payload): QueueJobResult
            {
                $this->seen[(int) $payload['n']] = $this->marks->inside;

                return QueueJobResult::success();
            }
        },
    );

    // Before the column exists a marked job is not queued at all; an unmarked one is, as before.
    $marks->current = 'user:admin_identity:2|service:cabinet';
    try {
        $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 0], 'mark-0', 'corr-mark-0'));
        throw new RuntimeException('a mark that cannot be kept must refuse the dispatch');
    } catch (QueueOperationFailed $exception) {
        queue_mark_assert($exception->reasonCode === 'job_mark_unavailable', 'refused as job_mark_unavailable');
    }
    $marks->current = null;
    $plain = $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 1], 'mark-1', 'corr-mark-1'));
    queue_mark_assert($store->require($plain->jobId)->mark === null, 'no column, no mark');

    (require dirname(__DIR__, 2).'/database/migrations/2026_12_11_000000_add_larena_queue_job_marks.php')->up();

    // Queued under a mark: kept in the row, whatever the payload says, and given back around the handler.
    $marks->current = 'user:admin_identity:2|service:cabinet';
    $marked = $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 2, 'acting_mark' => null, 'mark' => 'forged'], 'mark-2', 'corr-mark-2'));
    queue_mark_assert($connection->table('larena_queue_jobs')->where('id', $marked->jobId)->value('acting_mark') === 'user:admin_identity:2|service:cabinet', 'the row keeps the dispatching process\'s mark');
    // Queued without one (a session): nothing kept, whatever the payload says.
    $marks->current = null;
    $session = $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 3, 'acting_mark' => 'user:admin_identity:2|service:cabinet'], 'mark-3', 'corr-mark-3'));
    queue_mark_assert($connection->table('larena_queue_jobs')->where('id', $session->jobId)->value('acting_mark') === null, 'the payload does not set a mark');

    // The worker runs with no mark of its own: each job under the one it was queued with.
    for ($i = 0; $i < 3; $i++) {
        $done = $worker->runNext('worker-1');
        queue_mark_assert($done !== null && $done->status === JobStatus::Completed, 'job ran, got '.($done === null ? 'none' : $done->status->value.' '.$done->failureReason));
    }
    $ran = $seen->getArrayCopy();
    ksort($ran);
    queue_mark_assert($ran === [1 => null, 2 => 'user:admin_identity:2|service:cabinet', 3 => null], 'each job runs under its own mark, got '.json_encode($ran));
    queue_mark_assert($marks->inside === null, 'nothing of a mark is left after the job');

    // Without an owner of marks: nothing is kept, and a marked job fails rather than run without its mark.
    $marks->current = 'user:admin_identity:2|service:cabinet';
    $kept = $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 4], 'mark-4', 'corr-mark-4'));
    $bare = new DurableQueueWorker($registry, $store, $clock);
    $failed = $bare->runNext('worker-2');
    queue_mark_assert($failed !== null && $failed->id === $kept->jobId && $failed->status === JobStatus::Failed && $failed->failureReason === 'job_mark_unavailable', 'an unrestorable mark fails the job, got '.($failed === null ? 'none' : (string) $failed->failureReason));
    queue_mark_assert($seen->count() === 3, 'the handler did not run without its mark');
    queue_mark_assert((new UnmarkedQueueJobs())->capture() === null, 'the default keeps nothing');
    queue_mark_assert((new DurableQueueDispatcher($registry, $store, $clock))->dispatch(new DispatchRequest('tests.marked', ['n' => 5], 'mark-5', 'corr-mark-5'))->duplicate === false, 'the default dispatcher queues as before');
    queue_mark_assert($connection->table('larena_queue_jobs')->where('idempotency_key', 'mark-5')->value('acting_mark') === null, 'the default dispatcher keeps no mark');

    // A mark its owner cannot restore (malformed): refused before the handler runs, failed at once as
    // job_mark_unavailable and not retried — never a handler exception spending attempts.
    $strict = new class implements QueueJobMark {
        public function capture(): ?string
        {
            return null;
        }

        public function within(?string $mark, Closure $run): mixed
        {
            if ($mark !== null && preg_match('/^user:[a-z_]+:[0-9]+\|service:[a-z]+$/', $mark) !== 1) {
                throw new InvalidArgumentException('mark_invalid');
            }

            return $run();
        }
    };
    // The unmarked job above is not this test's: out of the way, so the worker takes the spoiled one.
    $connection->table('larena_queue_jobs')->where('idempotency_key', 'mark-5')->delete();
    $spoiled = $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 6], 'mark-6', 'corr-mark-6'));
    $connection->table('larena_queue_jobs')->where('id', $spoiled->jobId)->update(['acting_mark' => 'not a mark']);
    $refused = (new DurableQueueWorker($registry, $store, $clock, marks: $strict))->runNext('worker-3');
    queue_mark_assert($refused !== null && $refused->id === $spoiled->jobId && $refused->status === JobStatus::Failed && $refused->failureReason === 'job_mark_unavailable',
        'a spoiled mark fails the job at once, got '.($refused === null ? 'none' : $refused->status->value.' '.$refused->failureReason));
    queue_mark_assert($seen->count() === 3, 'the handler did not run under a spoiled mark');

    // The schema is asked once per process for a connection that keeps marks.
    $connection->enableQueryLog();
    $connection->flushQueryLog();
    $dispatcher->dispatch(new DispatchRequest('tests.marked', ['n' => 7], 'mark-7', 'corr-mark-7'));
    $schemaQueries = array_filter($connection->getQueryLog(), static fn (array $query): bool => stripos((string) $query['query'], 'pragma') !== false || stripos((string) $query['query'], 'sqlite_master') !== false);
    queue_mark_assert($schemaQueries === [], 'a marked dispatch does not ask the schema again, got '.json_encode(array_column($schemaQueries, 'query')));
    $connection->disableQueryLog();

    echo "QueueJobMarkTest passed.\n";
} finally {
    @unlink($databasePath);
}
