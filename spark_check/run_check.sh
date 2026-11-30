#!/bin/bash
set -uo pipefail

LOAD_DATE=""
LOG_FILE="checks.log"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --load-date) LOAD_DATE="$2"; shift 2 ;;
    --log-file) LOG_FILE="$2"; shift 2 ;;
    *) echo "неизвестный аргумент: $1"; exit 2 ;;
  esac
done
[[ -n "$LOAD_DATE" ]] || { echo "нужен --load-date"; exit 2; }

LOG_FILE="$(pwd)/$LOG_FILE"
RUN_ID="$(date +%Y%m%d%H%M%S)-$$"
ROOT=/home/student/study/store_hse/spark
SPARK_OPTS=(--master spark://spark-master:7077 --deploy-mode client
  --conf spark.executor.instances=1 --conf spark.executor.cores=1
  --conf spark.executor.memory=1g --conf spark.driver.memory=1g
  --conf spark.dynamicAllocation.enabled=false)

log() { echo "$(date '+%F %T') run_id=$RUN_ID load_date=$LOAD_DATE $*" | tee -a "$LOG_FILE"; }

run_step() {
  local out
  out="$(mktemp)"
  log "START $1/$2"
  if (cd "$ROOT/$1" && bash "$2" --load-date "$LOAD_DATE") > "$out" 2>&1; then
    log "OK $1/$2"
    rm -f "$out"
  else
    log "FAILED $1/$2"
    tee -a "$LOG_FILE" < "$out"
    rm -f "$out"
    exit 1
  fi
}

run_step raw/orders orders.sh
run_step raw/payments payments.sh
run_step staging/stg_orders stg_orders.sh
run_step staging/stg_payments stg_payments.sh
run_step intermediate/int_orders_with_payments int_orders_with_payments.sh
run_step marts/fct_orders fct_orders.sh

log "START check.py"
spark-submit "${SPARK_OPTS[@]}" check.py --load-date "$LOAD_DATE" --run-id "$RUN_ID" --log-file "$LOG_FILE"
rc=$?
if [[ $rc -eq 0 ]]; then log "CHECKS PASSED"; else log "CHECKS FAILED (rc=$rc)"; fi
exit $rc
