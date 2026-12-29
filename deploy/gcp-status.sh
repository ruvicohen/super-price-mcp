#!/usr/bin/env bash
# Why does the daily Israel job not update? Run in Google Cloud Shell (the
# account that owns the job):
#   curl -s https://raw.githubusercontent.com/ruvicohen/super-price-mcp/main/deploy/gcp-status.sh | bash
# It only reads; it changes nothing.
REGION=me-west1
JOB=price-ingest-israel
PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
if [ -z "$PROJECT" ]; then
  PROJECT=$(gcloud projects list --format='value(projectId)' --limit 1)
fi
echo "== account: $(gcloud config get-value account 2>/dev/null)   project: $PROJECT"
echo "== billing enabled:"
gcloud billing projects describe "$PROJECT" --format='value(billingEnabled)' 2>&1 | tail -1
echo "== job:"
gcloud run jobs describe "$JOB" --region "$REGION" --project "$PROJECT" \
  --format='value(metadata.name,metadata.creationTimestamp)' 2>&1 | tail -2
echo "== schedules:"
for loc in "$REGION" europe-west1; do
  gcloud scheduler jobs list --location "$loc" --project "$PROJECT" \
    --format='table(name.basename(),schedule,timeZone,state,lastAttemptTime,status.code)' 2>/dev/null
done
echo "== last runs:"
gcloud run jobs executions list --job "$JOB" --region "$REGION" --project "$PROJECT" --limit 6 \
  --format='table(name.basename(),createTime,completionTime,succeededCount,failedCount)' 2>&1 | tail -7
echo "== last errors:"
gcloud logging read "severity>=ERROR AND (resource.type=cloud_run_job OR resource.type=cloud_scheduler_job)" \
  --project "$PROJECT" --freshness 9d --limit 12 --format='value(timestamp,textPayload,jsonPayload.message,jsonPayload.status)' 2>&1 \
  | cut -c1-220 | grep -v -i "postgres\(ql\)\?://" | tail -12
