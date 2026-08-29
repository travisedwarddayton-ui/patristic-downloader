#!/usr/bin/env bash
# Autonomous supervisor: keep the download pool saturated until 90% disk.
# - keeps `saturate` and `discover` alive (restarts if they die)
# - keeps the queue DEEP and DIVERSE: periodic crawl_hosts (new hosts' siblings)
#   and bulk_ia top-ups when pending runs low
# - hard stop when the project drive hits 90% used
set -u
cd /mnt/projects/dev/patristic-downloader
source .venv/bin/activate
DB=data/manifest/manifest.db
MOUNT=/mnt/projects
LOG=logs/supervisor.log

log(){ echo "$(date +%H:%M:%S) [super] $*" | tee -a "$LOG"; }

pending(){ .venv/bin/python -c "import sqlite3;print(sqlite3.connect('$DB').execute(\"SELECT COUNT(*) FROM urls WHERE status IN('pending','active')\").fetchone()[0])" 2>/dev/null || echo 0; }
diskpct(){ df --output=pcent "$MOUNT" | tail -1 | tr -dc '0-9'; }
alive(){ pgrep -f "run.py $1" >/dev/null 2>&1; }

log "supervisor start"
i=0
while true; do
  DP=$(diskpct)
  if [ "${DP:-0}" -ge 90 ]; then
    log "DISK ${DP}% >= 90% -- stopping feeders (fail-safe). Pool self-pauses via disk guard."
    break
  fi

  # keep core workers alive
  if ! alive saturate; then
    log "saturate down -> restart (512 workers)"
    WORKERS=512 HOST_LIMIT=48 TARGET_GBPS=0.125 nohup python run.py saturate >> logs/saturate.log 2>&1 &
  fi
  if ! alive discover; then
    log "discover down -> restart"
    nohup python run.py discover >> logs/discover.log 2>&1 &
  fi

  PEND=$(pending)
  log "tick $i disk=${DP}% pending=${PEND}"

  # keep queue deep: top up when it drops
  if [ "${PEND:-0}" -lt 4000 ]; then
    log "pending<4000 -> bulk_ia + crawl_hosts top-up"
    python -m src.bulk_ia "$DB" >> logs/bulk_ia.log 2>&1 &
    python -m src.crawl_hosts "$DB" >> logs/crawl_hosts.log 2>&1 &
  elif [ $((i % 5)) -eq 0 ]; then
    # every ~5 ticks, harvest siblings of any newly-discovered hosts
    python -m src.crawl_hosts "$DB" >> logs/crawl_hosts.log 2>&1 &
  fi

  i=$((i+1))
  sleep 120
done
log "supervisor exit"
