#!/usr/bin/env bash
# bootstrap_gcp.sh - provision client-owned GCP infrastructure for plate2lims:
#   1. Landing/archive/state GCS bucket (uniform access + versioning)
#   2. Scoped least-privilege service accounts (uploader vs. loader)
#   3. Cloud Run loader service (authenticated, Eventarc-invoked)
#   4. Eventarc trigger on google.cloud.storage.object.v1.finalized
#
# Usage:
#   PROJECT_ID=YOUR_GCP_PROJECT_ID REGION=us-central1 BUCKET_NAME=YOUR_GCS_BUCKET \
#     bash infra/bootstrap_gcp.sh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID}"
REGION="${REGION:-us-central1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-plate2lims-landing}"
SERVICE_NAME="${SERVICE_NAME:-plate2lims-loader}"
UPLOADER_SA_NAME="${UPLOADER_SA_NAME:-plate2lims-uploader}"
LOADER_SA_NAME="${LOADER_SA_NAME:-plate2lims-loader}"
TRIGGER_NAME="${TRIGGER_NAME:-plate2lims-gcs-finalized}"

UPLOADER_SA="${UPLOADER_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
LOADER_SA="${LOADER_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud config set project "$PROJECT_ID"

echo "=== 1. Enable required GCP APIs ==="
gcloud services enable \
  storage.googleapis.com \
  run.googleapis.com \
  eventarc.googleapis.com \
  cloudbuild.googleapis.com \
  secretmanager.googleapis.com

echo "=== 2. Create client-owned GCS bucket (uniform access + versioning) ==="
if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --location="$REGION" \
    --uniform-bucket-level-access
fi
gcloud storage buckets update "gs://${BUCKET_NAME}" --versioning

echo "=== 3. Create scoped least-privilege service accounts ==="
gcloud iam service-accounts describe "$UPLOADER_SA" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "$UPLOADER_SA_NAME" \
    --display-name="plate2lims instrument uploader (incoming write-only)"

gcloud iam service-accounts describe "$LOADER_SA" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "$LOADER_SA_NAME" \
    --display-name="plate2lims Cloud Run loader"

# Instrument PC uploader: write-only to incoming/ in this bucket (no delete/list/read).
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${UPLOADER_SA}" \
  --role="roles/storage.objectCreator" \
  --condition="expression=resource.name.startsWith('projects/_/buckets/${BUCKET_NAME}/objects/incoming/'),title=incoming-prefix-only,description=Allow instrument uploader to create objects only under incoming/"

# Cloud Run loader: manage objects in this bucket + receive Eventarc events + read secrets.
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${LOADER_SA}" \
  --role="roles/storage.objectUser"

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${LOADER_SA}" \
  --role="roles/eventarc.eventReceiver"

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${LOADER_SA}" \
  --role="roles/secretmanager.secretAccessor"

echo "=== 4. Deploy Cloud Run loader service ==="
gcloud run deploy "$SERVICE_NAME" \
  --source="." \
  --region="$REGION" \
  --service-account="$LOADER_SA" \
  --no-allow-unauthenticated \
  --set-env-vars="PLATE2LIMS_GCS_BUCKET=${BUCKET_NAME},PLATE2LIMS_CONFIG=/app/config/server.cloud.toml"
# Optional Secret Manager bindings for WebhookRestSink and WebhookNotifier:
#   --set-secrets="LIMS_API_TOKEN=plate2lims-api-token:latest,PLATE2LIMS_NOTIFY_WEBHOOK_URL=plate2lims-notify-url:latest"

echo "=== 5. Wire Eventarc trigger for GCS object.finalized ==="
GCS_SA="$(gcloud storage service-agent --project="$PROJECT_ID")"
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${GCS_SA}" \
  --role="roles/pubsub.publisher"

if gcloud eventarc triggers describe "$TRIGGER_NAME" --location="$REGION" >/dev/null 2>&1; then
  gcloud eventarc triggers delete "$TRIGGER_NAME" --location="$REGION" --quiet
fi

gcloud eventarc triggers create "$TRIGGER_NAME" \
  --location="$REGION" \
  --destination-run-service="$SERVICE_NAME" \
  --destination-run-region="$REGION" \
  --event-filters="type=google.cloud.storage.object.v1.finalized" \
  --event-filters="bucket=${BUCKET_NAME}" \
  --service-account="$LOADER_SA"

echo "=== Done ==="
echo "Upload plate maps anytime with:"
echo "  gcloud storage cp platemap_*.csv gs://${BUCKET_NAME}/platemaps/"
