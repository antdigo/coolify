<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::table('scheduled_volume_backups', function (Blueprint $table) {
            $table->string('full_backup_frequency')->default('once');
        });
        // Existing incremental schedules only wrote remote snapshots.
        DB::table('scheduled_volume_backups')->where('backup_mode', 'incremental')->where('save_s3', true)
            ->update([
                'disable_local_backup' => true,
                'full_backup_frequency' => env('RESTIC_BACKUP_WEEKLY', false) ? 'weekly' : 'once',
            ]);
        Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
            $table->boolean('local_repository')->default(false);
            $table->boolean('local_prune_pending')->default(false);
        });
    }

    public function down(): void
    {
        Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
            $table->dropColumn(['local_repository', 'local_prune_pending']);
        });
        Schema::table('scheduled_volume_backups', function (Blueprint $table) {
            $table->dropColumn('full_backup_frequency');
        });
    }
};
