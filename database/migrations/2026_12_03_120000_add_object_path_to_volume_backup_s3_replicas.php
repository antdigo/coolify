<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        if (Schema::hasColumn('volume_backup_s3_replicas', 'object_path')) {
            return;
        }

        Schema::table('volume_backup_s3_replicas', function (Blueprint $table) {
            $table->text('object_path')->nullable();
        });
    }

    public function down(): void
    {
        // Keep the paths of existing archive copies available after a rollback.
    }
};
