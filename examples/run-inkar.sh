#!/bin/sh
# Example: run from the project directory with the four MOSIDI_* paths set.
set -eu

: "${MOSIDI_WORK_DIR:?Set MOSIDI_WORK_DIR to the host work directory}"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"

# The config shown in examples/inkar_archive.run.example.json must first be
# adapted and placed in MOSIDI_CONFIG_DIR as inkar-archive.json.
docker compose run --rm --no-deps \
  --entrypoint /opt/mosidi-venv/bin/mosidi-inkar-bulk importer prepare-run \
  --config /data/config/inkar-archive.json --run-id "$run_id" \
  > "$MOSIDI_WORK_DIR/inkar-preparation-$run_id.json"

docker compose run --rm --no-deps \
  --entrypoint /opt/mosidi-venv/bin/mosidi-import importer run \
  --inkar-config "/data/work/inkar-combined-$run_id.json" \
  --report "/data/work/inkar-report-$run_id.json" --run-id "$run_id"
