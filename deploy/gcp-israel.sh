#!/usr/bin/env bash
# One-time setup: a daily Cloud Run job in Tel Aviv (me-west1) that ingests the
# chains whose sites block GitHub's servers. Run it in Google Cloud Shell:
#   git clone https://github.com/ruvicohen/super-price-mcp && cd super-price-mcp
#   PROJECT=<project id> DATABASE_URL='<neon connection string>' bash deploy/gcp-israel.sh
set -euo pipefail
: "${PROJECT:?set PROJECT}" "${DATABASE_URL:?set DATABASE_URL}"
REGION=me-west1
JOB=price-ingest-israel
CHAINS="${CHAINS:-HAZI_HINAM NETIV_HASED SUPER_PHARM YELLOW}"
ARGS=$(for c in $CHAINS; do printf -- "--chain,%s," "$c"; done | sed 's/,$//')

gcloud config set project "$PROJECT"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  cloudscheduler.googleapis.com secretmanager.googleapis.com artifactregistry.googleapis.com

printf %s "$DATABASE_URL" | gcloud secrets create database-url --data-file=- 2>/dev/null \
  || printf %s "$DATABASE_URL" | gcloud secrets versions add database-url --data-file=-
NUMBER=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
gcloud secrets add-iam-policy-binding database-url \
  --member="serviceAccount:${NUMBER}-compute@developer.gserviceaccount.com" \
  --role=roles/secretmanager.secretAccessor >/dev/null

gcloud run jobs deploy "$JOB" --source . --region "$REGION" \
  --args="$ARGS" --set-secrets=DATABASE_URL=database-url:latest \
  --memory 2Gi --cpu 1 --task-timeout 3600 --max-retries 1

gcloud scheduler jobs create http "$JOB-daily" --location "$REGION" \
  --schedule "30 5 * * *" --time-zone "Asia/Jerusalem" \
  --uri "https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/$JOB:run" \
  --http-method POST --oauth-service-account-email "${NUMBER}-compute@developer.gserviceaccount.com" \
  2>/dev/null || echo "scheduler job already exists"

echo "Running once now to check..."
gcloud run jobs execute "$JOB" --region "$REGION" --wait
