#!/usr/bin/env bash
# Dedicated U1 pilot descendant lookup and /proc sample. No process ownership.

u1_find_descendant_exe() {
    local parent_pid="$1" expected_exe="$2" child actual
    while read -r child; do
        [[ -n "$child" ]] || continue
        actual="$(readlink -f -- "/proc/$child/exe" 2>/dev/null || true)"
        if [[ "$actual" == "$expected_exe" ]]; then
            printf '%s\n' "$child"
            return 0
        fi
        if u1_find_descendant_exe "$child" "$expected_exe"; then return 0; fi
    done < <(pgrep -P "$parent_pid" 2>/dev/null || true)
    return 1
}

u1_sample_proc_metrics() {
    local pid="$1" error_log="$2" rss read write
    if [[ -z "$pid" ]]; then
        printf 'NA\tNA\tNA\tmissing_pid\n'
        return 0
    fi
    if [[ ! -r "/proc/$pid/status" || ! -r "/proc/$pid/io" ]]; then
        printf 'NA\tNA\tNA\tproc_unreadable\n'
        return 0
    fi
    rss="$(awk '/^VmRSS:/ {print $2}' "/proc/$pid/status" 2>>"$error_log")"
    read="$(awk '/^read_bytes:/ {print $2}' "/proc/$pid/io" 2>>"$error_log")"
    write="$(awk '/^write_bytes:/ {print $2}' "/proc/$pid/io" 2>>"$error_log")"
    if [[ ! $rss =~ ^[1-9][0-9]*$ || ! $read =~ ^[0-9]+$ || ! $write =~ ^[0-9]+$ ]]; then
        printf 'NA\tNA\tNA\tproc_parse_failed\n'
        return 0
    fi
    # VmRSS is KiB; /proc/<pid>/io read_bytes/write_bytes are cumulative
    # physical I/O bytes for this process only, not its whole process tree.
    printf '%s\t%s\t%s\tok\n' "$rss" "$read" "$write"
}
