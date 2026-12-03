<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::table('scheduled_volume_backups', function (Blueprint $table) {
            $table->string('backup_mode')->default('full');
        });
        Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
            $table->string('backup_mode')->default('full');
            $table->boolean('source_incomplete')->default(false);
            $table->string('repository_path')->nullable();
            $table->string('snapshot_id', 64)->nullable();
        });
        Schema::table('volume_backup_s3_replicas', function (Blueprint $table) {
            $table->string('snapshot_id', 64)->nullable();
            $table->boolean('prune_pending')->default(false);
        });
    }

    public function down(): void
    {
        Schema::table('volume_backup_s3_replicas', function (Blueprint $table) {
            $table->dropColumn(['snapshot_id', 'prune_pending']);
        });
        Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
            $table->dropColumn(['backup_mode', 'repository_path', 'snapshot_id', 'source_incomplete']);
        });
        Schema::table('scheduled_volume_backups', function (Blueprint $table) {
            $table->dropColumn('backup_mode');
        });
    }
};
