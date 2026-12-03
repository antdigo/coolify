<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        if (! Schema::hasColumn('scheduled_volume_backup_executions', 'archive_streamed')) {
            Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
                $table->boolean('archive_streamed')->nullable();
            });
        }
    }

    public function down(): void
    {
        // Keep the receipt type alongside the replica paths when rolling back.
    }
};
