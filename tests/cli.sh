#!/bin/sh
# CLI sanity checks for ytran (runs offline in repo-local tmp/).
set -eu

bin="${1:-./src/ytran}"
base="${TMPDIR:-$(pwd)/tmp}"
mkdir -p "$base"
w=$(mktemp -d "$base/cli.XXXXXX")
cleanup() {
    rm -rf -- "$w"
}
trap cleanup EXIT

fail=0
ok() {
    if [ "$2" = "$3" ]; then
        echo "ok   $1"
    else
        echo "FAIL $1: want [$3] got [$2]"
        fail=1
    fi
}

ver=$("$bin" --version)
ok "--version prints ytran 1.2" "$ver" "ytran 1.2"

help_out=$("$bin" --help)
ok "--help documents --quiet and claude-sonnet-4-6" \
    "$(echo "$help_out" | grep -q -- '-q, --quiet' && echo "$help_out" | grep -q 'claude-sonnet-4-6' && echo yes || echo no)" yes

mkdir -p "$w/home" "$w/data" "$w/cfg"
printf 'fake-yt\n' > "$w/home/.youtubetotranscript_api_key"
printf 'fake-ant\n' > "$w/home/.anthropic_api_key"

export HOME="$w/home"
export XDG_DATA_HOME="$w/data"
export XDG_CONFIG_HOME="$w/cfg"

# -q, -qq, -qqq accepted; -qz rejected
bad_rc=0
"$bin" -qz --fix >/dev/null 2>&1 || bad_rc=$?
ok "-qz is rejected as unknown option" "$([ "$bad_rc" -ne 0 ] && echo yes || echo no)" yes

fix_out=$("$bin" --fix)
ok "--fix prints Nothing to fix and Database updated" \
    "$(echo "$fix_out" | grep -q 'Nothing to fix' && echo "$fix_out" | grep -q 'Database updated:' && echo yes || echo no)" yes

q1_out=$("$bin" -q --fix)
ok "-q --fix keeps status lines" \
    "$(echo "$q1_out" | grep -q 'Nothing to fix' && echo yes || echo no)" yes

q2_out=$("$bin" -qq --fix)
ok "-qq --fix prints empty stdout" "$q2_out" ""

q3_out=$("$bin" -qqq --fix)
ok "-qqq --fix prints empty stdout" "$q3_out" ""

# SQL injection attempt in --fix filter must not fail or drop videos table
inj_rc=0
"$bin" -qq --fix dQw4w9WgXcQ "'; DROP TABLE videos;--" >/dev/null 2>&1 || inj_rc=$?
ok "--fix with SQL metacharacters exits 0" "$inj_rc" 0
tbl=$(sqlite3 "$w/data/ytran/youtube-transcripts.db" "SELECT name FROM sqlite_master WHERE type='table' AND name='videos';")
ok "videos table intact after SQL metacharacters" "$tbl" "videos"

exit "$fail"
