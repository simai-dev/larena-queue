<?php

declare(strict_types=1);

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

/**
 * The mark of the process that queued a job (QueueJobMark): for a job a person queued through a short token a machine
 * was issued, the person and the machine, so the job runs under the same ceiling as the request. Null for any other.
 */
return new class extends Migration
{
    public function up(): void
    {
        Schema::table('larena_queue_jobs', static function (Blueprint $table): void {
            $table->string('acting_mark', 255)->nullable()->after('correlation_id');
        });
    }

    public function down(): void
    {
        if (!Schema::hasTable('larena_queue_jobs') || !Schema::hasColumn('larena_queue_jobs', 'acting_mark')) {
            return;
        }

        // Without the column a marked job would run without its mark: such jobs end with it.
        Schema::getConnection()->table('larena_queue_jobs')
            ->whereNotNull('acting_mark')
            ->whereIn('status', ['queued', 'deferred', 'retrying', 'leased', 'running'])
            ->update(['status' => 'cancelled', 'failure_reason' => 'job_mark_unavailable']);

        Schema::table('larena_queue_jobs', static function (Blueprint $table): void {
            $table->dropColumn('acting_mark');
        });
    }
};
