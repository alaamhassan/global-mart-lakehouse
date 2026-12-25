# ------------------------------------------------------------------------------
# Script: bootstrap-datasets.sh
#
# Purpose:
#   - Apply datasetse
#   - Ensure correct resource ordering
#   - Run post-deployment smoke tests
#
# Usage:
#   ./datasets/scripts/datasets/bootstrap-datasets.sh
#
# Safe to re-run (idempotent)
# ------------------------------------------------------------------------------

#!/usr/bin/env bash

set -euo pipefail

source datasets/scripts/env/.datasets.env

apply(){

    local title="$1"

    local yaml_path="$2"

    shift 2

    # print clear sections headers for readability in logs/CI output
    echo "======================================================"
    echo " Updating $title"
    echo "======================================================"

    for yaml_file in "$@"; do
        kubectl -n "$NAMESPACE" apply -f "$yaml_path/$yaml_file"
    done  
}

directory="datasets/manifests"

# -------------------------- Applying NameSpace & Configmap ---------------------------
apply "NameSpace & Configmaps" \
    "$directory/base" \
    "dataset-namespace.yaml" \
    "datasets-env.yaml" 

# -------------------------- Applying Secrets ---------------------------
apply "MinIO & MySQL Secrets" \
    "$directory/secrets" \
    ".brazilian-mssql-secret.yaml" 


# ------------------------------ Applying Brazilian DataSet ---------------------------------
apply "Brazilian DataSet" \
    "$directory/storage/brazilian" \
    "mssql-service.yaml" \
    "datasets-mssql.yaml" 


# -------------------------- SUCCESS MESSAGE ---------------------------
echo "======================================================"
echo " ✅ All resources applied successfully"
echo "======================================================"


# -------------------------- Waiting for datasets components to be READY" ---------------------------
echo "======================================================"
echo "⏳ Waiting for storage components to be READY"
echo "======================================================"
kubectl -n $NAMESPACE wait \
    --for=condition=ready \
    pod\
    -l app="$MSSQL_APP"\
    --timeout=180s
 
# -------------------------------RUNNING SMOKE TESTS----------------------
echo "=================================================================="
echo " Running Storage Smoke Tests"
echo "=================================================================="

# Always delete the job first so it be re-run safely
kubectl -n $NAMESPACE delete job datasets-smoke-test --ignore-not-found

# Apply the smoke test job
kubectl -n $NAMESPACE apply -f datasets/manifests/tools/datasets-smoke-test.yaml
# Wait for the job to complete (success or failure)
# runs ONLY if exit code == 0 
if ! kubectl -n $NAMESPACE wait \
    --for=condition=complete \
    job/datasets-smoke-test \
    --timeout=120s; then

echo "❌ Smoke tests FAILED"
echo "Fetching job logs..."
kubectl -n $NAMESPACE logs job/datasets-smoke-test
exit 1
fi

# -------------------------- SUCCESS MESSAGE ---------------------------
echo "======================================================"
echo "✅ Smoke tests PASSED"
echo "======================================================"



