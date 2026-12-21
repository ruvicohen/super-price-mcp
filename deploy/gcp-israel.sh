#!/usr/bin/env bash
# One-time setup: a daily Cloud Run job in Tel Aviv (me-west1) that ingests the
# chains whose sites block GitHub's servers. Run it in Google Cloud Shell:
#   git clone https://github.com/ruvicohen/super-price-mcp && cd super-price-mcp
#   DATABASE_URL='<neon connection string>' bash deploy/gcp-israel.sh   (PROJECT=<id> optional)
set -euo pipefail
if [ -z "${DATABASE_URL:-}" ]; then
  echo "Paste the Neon connection string and press Enter:"
  read -r DATABASE_URL < /dev/tty
fi
: "${DATABASE_URL:?set DATABASE_URL}"
# Pick the project: PROJECT=<id> if given, the only project if there is one,
# otherwise ask which one (numbered list).
if [ -z "${PROJECT:-}" ]; then
  mapfile -t PROJECTS < <(gcloud projects list --format='value(projectId,name)' --sort-by=createTime)
  if [ "${#PROJECTS[@]}" -eq 1 ]; then
    PROJECT=$(echo "${PROJECTS[0]}" | cut -f1)
  elif [ "${#PROJECTS[@]}" -gt 1 ]; then
    echo "Your Google Cloud projects:"
    for i in "${!PROJECTS[@]}"; do echo "  $((i+1))) ${PROJECTS[$i]}"; done
    echo "Type the number of the project to use and press Enter:"
    read -r N < /dev/tty
    PROJECT=$(echo "${PROJECTS[$((N-1))]}" | cut -f1)
  fi
fi
: "${PROJECT:?no Google Cloud project found; set PROJECT=<project id>}"
echo "Using project: $PROJECT"
# Keep going when the browser tab disconnects (phones drop Cloud Shell often):
# rerun the rest detached, with output in ~/price-setup.log.
if [ -z "${DETACHED:-}" ]; then
  export DATABASE_URL PROJECT DETACHED=1
  setsid nohup bash "$0" > ~/price-setup.log 2>&1 < /dev/null &
  echo "Setup continues in the background, even if this tab disconnects."
  echo "To watch it again later: tail -f ~/price-setup.log"
  sleep 2
  exec tail -f ~/price-setup.log
fi
REGION=me-west1
JOB=price-ingest-israel
# Chains whose sites refuse GitHub's servers (checked 2026-12-20).
CHAINS="${CHAINS:-RAMI_LEVY OSHER_AD YOHANANOF VICTORY_NEW_SOURCE YAYNO_BITAN_AND_CARREFOUR \
TIV_TAAM KESHET DOR_ALON POLIZER SALACH_DABACH SUPER_YUDA FRESH_MARKET_AND_SUPER_DOSH \
MAHSANI_ASHUK_NEW_SOURCE HET_COHEN_NEW_SOURCE HAZI_HINAM NETIV_HASED SUPER_PHARM YELLOW STOP_MARKET}"

gcloud config set project "$PROJECT"
export CLOUDSDK_CORE_DISABLE_PROMPTS=1
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  cloudscheduler.googleapis.com secretmanager.googleapis.com artifactregistry.googleapis.com

printf %s "$DATABASE_URL" | gcloud secrets create database-url --data-file=- 2>/dev/null \
  || printf %s "$DATABASE_URL" | gcloud secrets versions add database-url --data-file=-
NUMBER=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
SA="${NUMBER}-compute@developer.gserviceaccount.com"
# New projects no longer give the default account these roles automatically.
for role in roles/cloudbuild.builds.builder roles/run.invoker roles/logging.logWriter; do
  gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" \
    --role="$role" --condition=None >/dev/null
done
gcloud secrets add-iam-policy-binding database-url \
  --member="serviceAccount:$SA" \
  --role=roles/secretmanager.secretAccessor >/dev/null

gcloud run jobs deploy "$JOB" --source . --region "$REGION" \
  --set-env-vars="^@^INGEST_CHAINS=$(echo $CHAINS)@CHAIN_TIMEOUT_MIN=20" --set-secrets=DATABASE_URL=database-url:latest \
  --memory 2Gi --cpu 1 --task-timeout 14400 --max-retries 0

# Cloud Scheduler may not be offered in every region; fall back to Europe.
SCHED_REGION=$REGION
gcloud scheduler locations list --format='value(locationId)' | grep -qx "$REGION" || SCHED_REGION=europe-west1
# 19:00: the publishedprices chains (Rami Levy, Osher Ad, ...) upload their
# files during the morning and noon, so an early run finds their folders empty.
SCHEDULE="${SCHEDULE:-0 19 * * *}"
gcloud scheduler jobs create http "$JOB-daily" --location "$SCHED_REGION" \
  --schedule "$SCHEDULE" --time-zone "Asia/Jerusalem" \
  --uri "https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/$JOB:run" \
  --http-method POST --oauth-service-account-email "$SA" 2>/dev/null \
|| gcloud scheduler jobs update http "$JOB-daily" --location "$SCHED_REGION" \
  --schedule "$SCHEDULE" --time-zone "Asia/Jerusalem"
echo "Daily run scheduled: $SCHEDULE (Israel time)"

echo "Running once now to check..."
gcloud run jobs execute "$JOB" --region "$REGION" --async
echo "=== DONE: the job is running in Google Cloud (Tel Aviv). You can close this tab. ==="
