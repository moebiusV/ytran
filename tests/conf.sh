#! /bin/sh
# conf.sh -- ytran.toml as tests/conf_test reads it (make check).
#   tests/conf/good-NAME.toml  is read, and what is taken from it is tests/conf/good-NAME.out
#   tests/conf/bad-NAME.toml   is refused, and the first line of the message is tests/conf/bad-NAME.err
#   examples/ytran.toml        is read, as tests/conf/example.out
cd "$(dirname "$0")/.." || exit 1
t=tests/conf_test fail=0 n=0
for f in tests/conf/good-*.toml examples/ytran.toml; do
	case $f in examples/*) want=tests/conf/example.out;; *) want=${f%.toml}.out;; esac
	n=$((n + 1))
	if ! $t "$f" > tests/conf/got 2>&1 || ! cmp -s tests/conf/got "$want"; then
		echo "FAIL: $f"; diff "$want" tests/conf/got | head -5; fail=$((fail + 1))
	fi
done
for f in tests/conf/bad-*.toml; do
	n=$((n + 1))
	if $t "$f" > /dev/null 2> tests/conf/got; then
		echo "FAIL: $f was accepted"; fail=$((fail + 1))
	elif ! head -1 tests/conf/got | cmp -s - "${f%.toml}.err"; then
		echo "FAIL: $f"; head -1 tests/conf/got; fail=$((fail + 1))
	fi
done
rm -f tests/conf/got
echo "ytran.toml: $((n - fail)) of $n passed"
[ $fail = 0 ]
