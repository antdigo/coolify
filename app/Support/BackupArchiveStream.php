<?php

namespace App\Support;

final class BackupArchiveStream
{
    /** @param array<int, string> $uploads Commands consuming the archive on stdin and reporting stored bytes on stdout. */
    public static function command(string $capture, array $uploads, ?string $state = null, int $writeTimeout = 30): string
    {
        $script = <<<'BASH'
            set -eo pipefail
            umask 077
            if [ -w /dev/shm ]; then
                work=$(mktemp -d /dev/shm/coolify-archive.XXXXXXXX)
            else
                work=$(mktemp -d)
            fi
            capture=$1
            state=$2
            write_timeout=$3
            shift 3
            ids=()
            pipes=()
            workers=()
            keepers=()
            cleanup() {
                # Kill the uploader before closing the gate, so it cannot complete a truncated object.
                for pid in "${workers[@]}" "${keepers[@]}"; do
                    kill -KILL -- "-$pid" 2>/dev/null || true
                    wait "$pid" 2>/dev/null || true
                done
                rm -rf "$work"
            }
            trap cleanup EXIT
            trap 'exit 143' HUP INT TERM
            mkfifo "$work/commit" "$work/ready"
            exec 3<>"$work/commit" 4<>"$work/ready"

            set -m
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
                workers+=("$!")
                (
                    printf '\n' >&4
                    IFS= read -r signal <&3
                ) >"$pipe" &
                keepers+=("$!")
                ids+=("$id")
                pipes+=("$pipe")
            done
            set +m

            # Each keeper holds its upload's stdin open until the producer has succeeded.
            for pipe in "${pipes[@]}"; do
                IFS= read -r signal <&4
            done
            relay_archive() {
                local total=0 chunk="$work/chunk" bytes index delivered dd_command timeout_command
                dd_command=$(command -v gdd || command -v dd) || return
                timeout_command=$(command -v gtimeout || command -v timeout) || return
                while :; do
                    "$dd_command" iflag=fullblock bs=8M count=1 of="$chunk" 2>/dev/null || return
                    bytes=$(wc -c <"$chunk")
                    [ "$bytes" -gt 0 ] || break

                    delivered=false
                    for index in "${!pipes[@]}"; do
                        [ ! -e "$work/${ids[$index]}.dropped" ] || continue
                        # Cancel a blocked write without closing the healthy recipients' pipes.
                        if "$timeout_command" -k 2 "${write_timeout}s" sh -c 'exec cat "$1" >"$2"' sh "$chunk" "${pipes[$index]}"; then
                            delivered=true
                        else
                            touch "$work/${ids[$index]}.dropped" || return
                            kill -KILL -- "-${workers[$index]}" 2>/dev/null || true
                        fi
                    done
                    "$delivered" || return 1
                    total=$((total + bytes))
                done

                printf '%s\n' "$total"
            }

            size=$(sh -c "$capture" | relay_archive)
            size=${size//[[:space:]]/}
            [ "$size" -gt 0 ]
            if [ -n "$state" ]; then
                printf 'size=%s\ncaptured_at=%s\n' "$size" "$(date +%s)" >"$state.pending"
                mv -f "$state.pending" "$state"
            fi
            for pid in "${keepers[@]}"; do
                printf '\n' >&3
            done
            for pid in "${keepers[@]}"; do
                wait "$pid"
            done
            keepers=()
            receipts=()
            for index in "${!workers[@]}"; do
                id=${ids[$index]}
                if wait "${workers[$index]}"; then
                    read -r stored <"$work/$id.bytes" || stored=
                    if [ "$stored" = "$size" ]; then
                        receipts+=("$id=$size")
                        if [ -n "$state" ]; then
                            printf '%s=%s\n' "$id" "$size" >>"$state"
                        fi
                    fi
                fi
            done
            workers=()
            if [ -n "$state" ]; then
                printf 'done=1\n' >>"$state"
            fi

            printf 'size=%s\n' "$size"
            for receipt in "${receipts[@]}"; do
                printf '%s\n' "$receipt"
            done
            BASH;

        $arguments = [escapeshellarg($capture), escapeshellarg($state ?? ''), (string) max(1, $writeTimeout)];
        foreach ($uploads as $id => $command) {
            $arguments[] = (string) (int) $id;
            $arguments[] = escapeshellarg($command);
        }

        return 'bash -c '.escapeshellarg($script).' bash '.implode(' ', $arguments);
    }

    /** @return array<int|string, int> */
    public static function results(string $output): array
    {
        preg_match_all('/^(size|captured_at|checked_at|done|[0-9]+)=([0-9]+)$/m', $output, $matches, PREG_SET_ORDER);
        $results = [];
        foreach ($matches as [, $key, $bytes]) {
            $results[$key] = (int) $bytes;
        }

        return $results;
    }
}
