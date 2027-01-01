#!/usr/bin/env bash
set -euo pipefail
PROJECT=hailmoneymap
NUMBER=153623806900
SA_ID=hm-hosting-deploy
SA="$SA_ID@$PROJECT.iam.gserviceaccount.com"
POOL=hm-github-hosting
PROVIDER=github
REPO_ID=1123370678
OWNER_ID=245578280
REPO=samplunkett5583-sketch/hail-money-map
BRANCH=hm-hosting-deploy
PIN=9f2ec53a5f38ee1ba03b154344abeee59ae61b44
HASH=f89f26078f0cadb9321ba26b3773bc13107f16214c08999a04503e5f4c402b08
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# First, fix the existing production release. No checkout or stale source deploy.
curl -fsSL --retry 2 "https://raw.githubusercontent.com/$REPO/$PIN/scripts/hm-hosting-deploy.py" -o "$tmp/deploy.py"
printf '%s  %s\n' "$HASH" "$tmp/deploy.py" | sha256sum -c -
python3 "$tmp/deploy.py"

# Only after the public fix is verified, configure keyless, Hosting-only access.
trap 'echo "The tablet fix is verified live. Hosting connection setup did not complete; do not rerun IAM setup blindly."' ERR
actual=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
[[ "$actual" == "$NUMBER" ]]
if gcloud iam service-accounts describe "$SA" --project="$PROJECT" >/dev/null 2>&1; then
  echo "STOP: Deployment identity already exists; inspect its permissions before changing them."
  exit 1
fi
if gcloud iam workload-identity-pools describe "$POOL" --location=global --project="$PROJECT" >/dev/null 2>&1; then
  echo "STOP: Workload identity pool already exists; inspect it before changing permissions."
  exit 1
fi
gcloud services enable iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com --project="$PROJECT" --quiet
gcloud iam service-accounts create "$SA_ID" --project="$PROJECT" --display-name="Hail Money - Hosting deploy only" --quiet
gcloud iam workload-identity-pools create "$POOL" --project="$PROJECT" --location=global --display-name="Hail Money GitHub Hosting" --quiet
condition="assertion.repository_id == '$REPO_ID' && assertion.repository_owner_id == '$OWNER_ID' && assertion.ref == 'refs/heads/$BRANCH' && assertion.workflow_ref == '$REPO/.github/workflows/hm-hosting-deploy.yml@refs/heads/$BRANCH' && assertion.event_name == 'push'"
gcloud iam workload-identity-pools providers create-oidc "$PROVIDER" --project="$PROJECT" --location=global --workload-identity-pool="$POOL" --display-name="Hail Money GitHub deploy workflow" --issuer-uri="https://token.actions.githubusercontent.com" --attribute-mapping="google.subject=assertion.sub,attribute.repository_id=assertion.repository_id" --attribute-condition="$condition" --quiet
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" --role=roles/firebasehosting.admin --condition=None --quiet >/dev/null
gcloud iam service-accounts add-iam-policy-binding "$SA" --project="$PROJECT" --role=roles/iam.workloadIdentityUser --member="principalSet://iam.googleapis.com/projects/$NUMBER/locations/global/workloadIdentityPools/$POOL/attribute.repository_id/$REPO_ID" --condition=None --quiet >/dev/null
echo "HOSTING CONNECTION CONFIGURED: GitHub authentication test pending."
