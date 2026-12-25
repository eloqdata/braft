#!/bin/sh
# Runs every test program in the current directory and lists the ones that
# failed. If a program leaves a core file named core.<pid> in this directory
# and gdb is installed, its backtraces are printed.
test_num=0
failed_num=0
failed_tests=""
for test_bin in test_*; do
    [ -f "$test_bin" ] && [ -x "$test_bin" ] || continue
    test_num=$((test_num + 1))
    >&2 echo "[runtest] $test_bin"
    start=$(date +%s)
    "./$test_bin"
    rc=$?
    >&2 echo "[runtest] $test_bin exited with $rc after $(($(date +%s) - start)) s"
    [ $rc -eq 0 ] && continue
    failed_num=$((failed_num + 1))
    failed_tests="$failed_tests $test_bin"
    for core in core.*; do
        [ -f "$core" ] || continue
        if command -v gdb > /dev/null; then
            gdb -batch -ex "thread apply all bt" "./$test_bin" "$core"
        fi
        rm -f "$core"
    done
done
if [ $test_num -eq 0 ]; then
    >&2 echo "[runtest] Cannot find any tests"
    exit 1
fi
if [ $failed_num -ne 0 ]; then
    >&2 echo "[runtest] $failed_num of $test_num failed:$failed_tests"
    exit 1
fi
>&2 echo "[runtest] $test_num succeeded"
