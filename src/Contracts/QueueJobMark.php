<?php

declare(strict_types=1);

namespace Larena\Queue\Contracts;

use Closure;

/**
 * What the dispatching process says about who a job runs for, kept with the job and given back when it runs. The
 * queue neither reads nor changes it: the owner of the mark (larena/access, for a person acting through a short token
 * a machine was issued) takes it from the process at dispatch — never from the job's payload — and restores it around
 * the handler, so the job stays under the same limits as the request that queued it.
 */
interface QueueJobMark
{
    /** The mark of the dispatching process, at most 255 characters; null when there is none. */
    public function capture(): ?string;

    /**
     * Runs a job's handler under the mark kept at dispatch (null: none). A mark it cannot restore is not a reason to
     * run the job without it: it throws instead.
     *
     * @template T
     * @param Closure(): T $run
     * @return T
     */
    public function within(?string $mark, Closure $run): mixed;
}
