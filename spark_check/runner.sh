#!/bin/bash
cd "$(dirname "$0")" || exit 1

DATES=("$@")
[[ ${#DATES[@]} -eq 0 ]] && DATES=(2026-03-05 2026-03-06)

status=0
for d in "${DATES[@]}"; do
  bash run_check.sh --load-date "$d" --log-file checks.log || status=1
done
exit $status
