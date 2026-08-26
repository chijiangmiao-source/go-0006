#!/usr/bin/env bash
set -euo pipefail

tmpdir="$(mktemp -d)"
pid=""
cleanup() {
  if [[ -n "${pid}" ]] && kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  find "$tmpdir" -mindepth 1 -delete
  rmdir "$tmpdir"
}
trap cleanup EXIT

go build -o "$tmpdir/service" ./cmd/seed-lot-release-lineage
SEED_LOT_HTTP_ADDR=127.0.0.1:18080 SEED_LOT_DB="$tmpdir/smoke.db" "$tmpdir/service" &
pid="$!"

for _ in $(seq 1 50); do
  if curl -fsS "http://127.0.0.1:18080/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

health="$(curl -fsS "http://127.0.0.1:18080/healthz")"
[[ "$health" == *'"status":"ok"'* ]]

payload='{"source_lot_id":"lot-smoke","material_id":"mat-smoke","material_type":"corn","harvest_at":"2026-08-26T00:00:00Z","test_plan":[{"test_code":"purity","replicate_no":1,"attempt_no":1},{"test_code":"germination","replicate_no":1,"attempt_no":1},{"test_code":"moisture","replicate_no":1,"attempt_no":1}]}'
created="$(curl -fsS -H 'Idempotency-Key: smoke-submit' -H 'Content-Type: application/json' -d "$payload" "http://127.0.0.1:18080/v1/batches")"
[[ "$created" == *'"status":"SPLIT_PENDING"'* ]]

ready="$(curl -fsS "http://127.0.0.1:18080/readyz")"
[[ "$ready" == *'"status":"ready"'* ]]
