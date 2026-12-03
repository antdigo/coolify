<?php

namespace App\Support;

final class BackupArchiveStream
{
    /** @param array<int, string> $uploads Commands consuming the archive on stdin and reporting stored bytes on stdout. */
    public static function command(string $capture, array $uploads): string
    {
        $script = <<<'BASH'
            set -euo pipefail
            umask 077
            work=$(mktemp -d)
            trap 'rm -rf "$work"' EXIT
            capture=$1
            shift
            ids=()
            pipes=()
            workers=()

            while [ "$#" -gt 0 ]; do
                id=$1
                upload=$2
                shift 2
                pipe="$work/$id.fifo"
                mkfifo "$pipe"
                (
                    status=0
                    sh -c "$upload" >"$work/$id.bytes" || status=$?
                    # Keep the pipe open after a failed upload so the other uploads still receive all bytes.
                    cat >/dev/null
                    exit "$status"
                ) <"$pipe" &
                ids+=("$id")
                pipes+=("$pipe")
                workers+=("$!")
            done

            capture_status=0
            size=$(sh -c "$capture" | tee "${pipes[@]}" | wc -c) || capture_status=$?
            size=${size//[[:space:]]/}
            receipts=()
            for index in "${!workers[@]}"; do
                id=${ids[$index]}
                if wait "${workers[$index]}"; then
                    read -r stored <"$work/$id.bytes" || stored=
                    if [ "$stored" = "$size" ]; then
                        receipts+=("$id=$size")
                    fi
                fi
            done

            [ "$capture_status" -eq 0 ] || exit "$capture_status"
            printf 'size=%s\n' "$size"
            for receipt in "${receipts[@]}"; do
                printf '%s\n' "$receipt"
            done
            BASH;

        $arguments = [escapeshellarg($capture)];
        foreach ($uploads as $id => $command) {
            $arguments[] = (string) (int) $id;
            $arguments[] = escapeshellarg($command);
        }

        return 'bash -c '.escapeshellarg($script).' bash '.implode(' ', $arguments);
    }
}
