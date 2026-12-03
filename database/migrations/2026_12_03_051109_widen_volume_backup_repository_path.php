<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::table('scheduled_volume_backup_executions', function (Blueprint $table) {
            $table->text('repository_path')->nullable()->change();
        });
    }

    public function down(): void
    {
        // Keep existing restore paths intact when rolling back to the earlier application.
    }
};
