<?php

declare(strict_types=1);

namespace Larena\Queue\Runtime;

use Closure;
use Larena\Queue\Contracts\QueueJobMark;
use Larena\Queue\Exceptions\QueueOperationFailed;

/**
 * Without an owner of marks: nothing is kept at dispatch, and a job that was kept with a mark (by an installation that
 * had one) is refused rather than run without it.
 */
final class UnmarkedQueueJobs implements QueueJobMark
{
    public function capture(): ?string
    {
        return null;
    }

    public function within(?string $mark, Closure $run): mixed
    {
        if ($mark !== null) {
            throw new QueueOperationFailed('job_mark_unavailable');
        }

        return $run();
    }
}
