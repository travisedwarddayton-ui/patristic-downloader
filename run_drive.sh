#!/usr/bin/env bash
# Detached launcher for the patristic ingest/embed orchestrator. Run via
#   setsid nohup ./run_drive.sh >> logs/drive.log 2>> logs/drive.err < /dev/null &
# so it survives the launching shell / harness background-task reaping.
cd /mnt/projects/dev/patristic-downloader || exit 1
exec env PATRISTIC_EMBED_ENABLED=1 PATRISTIC_OCR_ENABLED=0 \
  ./.venv/bin/python -u ingest.py drive
