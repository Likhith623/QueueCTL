#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# setup-gcp.sh — One-time GCP setup for QueueCTL Cloud Run deployment
#
# Run this ONCE from your local machine (not in CI) to:
#   1. Enable required GCP APIs
#   2. Create the Artifact Registry Docker repository
#   3. Grant the deployment service account the required IAM roles
#
# Prerequisites:
#   - gcloud CLI installed and authenticated as a project owner
#   - Run: gcloud auth login && gcloud config set project internships-api-keys
#
# Usage:
#   chmod +x setup-gcp.sh
#   ./setup-gcp.sh
# ──────────────────────────────────────────────────────────────────────────────

set -euo pipefail

PROJECT_ID="internships-api-keys"
REGION="us-central1"
AR_REPO="queuectl"
SA_EMAIL="flam-871@internships-api-keys.iam.gserviceaccount.com"

echo "🔧 Setting active project to ${PROJECT_ID}…"
gcloud config set project "${PROJECT_ID}"

# ── 1. Enable APIs ────────────────────────────────────────────────────────────
echo ""
echo "🚀 Enabling required GCP APIs (this may take 1–2 minutes)…"
gcloud services enable \
  run.googleapis.com \
  artifactregistry.googleapis.com \
  cloudbuild.googleapis.com \
  iam.googleapis.com \
  --project "${PROJECT_ID}"

echo "✅ APIs enabled."

# ── 2. Create Artifact Registry Docker repository ─────────────────────────────
echo ""
echo "📦 Creating Artifact Registry repository '${AR_REPO}' in ${REGION}…"
if gcloud artifacts repositories describe "${AR_REPO}" \
    --location="${REGION}" \
    --project="${PROJECT_ID}" > /dev/null 2>&1; then
  echo "   (already exists — skipping)"
else
  gcloud artifacts repositories create "${AR_REPO}" \
    --repository-format=docker \
    --location="${REGION}" \
    --description="QueueCTL container images" \
    --project="${PROJECT_ID}"
  echo "✅ Artifact Registry repo created."
fi

# ── 3. Grant IAM roles to the deployment service account ─────────────────────
echo ""
echo "🔑 Granting IAM roles to ${SA_EMAIL}…"

# Role 1: Deploy and manage Cloud Run services
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/run.admin" \
  --condition=None \
  --quiet
echo "   ✓ roles/run.admin"

# Role 2: Push Docker images to Artifact Registry
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/artifactregistry.admin" \
  --condition=None \
  --quiet
echo "   ✓ roles/artifactregistry.admin"

# Role 3: Allow Cloud Run to act as this service account during deployment
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/iam.serviceAccountUser" \
  --condition=None \
  --quiet
echo "   ✓ roles/iam.serviceAccountUser"

# Role 4: Read/write Cloud Storage (used internally by docker push staging)
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectAdmin" \
  --condition=None \
  --quiet
echo "   ✓ roles/storage.objectAdmin"

# Role 5: Describe/get Cloud Run services (needed by the deploy step to print URL)
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/run.viewer" \
  --condition=None \
  --quiet
echo "   ✓ roles/run.viewer"

echo ""
echo "────────────────────────────────────────────────────────────────"
echo "✅ GCP setup complete!"
echo ""
echo "Next steps:"
echo "  1. Add the service account key as a GitHub Secret:"
echo "     GitHub repo → Settings → Secrets and variables → Actions"
echo "     Name:  GCP_SA_KEY"
echo "     Value: (paste the full contents of your .json key file)"
echo ""
echo "  2. Push to the 'main' branch to trigger the CI/CD pipeline."
echo ""
echo "  3. After the first successful deploy, your dashboard will be at:"
echo "     https://queuectl-<hash>-uc.a.run.app"
echo "     (exact URL printed at end of GitHub Actions run)"
echo "────────────────────────────────────────────────────────────────"
