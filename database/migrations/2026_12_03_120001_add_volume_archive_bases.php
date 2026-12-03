<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        if (Schema::hasColumn('scheduled_volume_backup_executions', 'archive_period')) {
            return;
        }

        Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
            $table->string('archive_period', 32)->nullable();
            $table->unsignedBigInteger('archive_base_id')->nullable()->index();
        });
    }

    public function down(): void
    {
        // Keep the relationship between existing deltas and their full archive after rollback.
    }
};
