# ------------------------------------------------------------------------------
# Script: bootstrap-storage.sh
#
# Purpose:
#   - Apply core storage & metastore infrastructure
#   - Ensure correct resource ordering
#   - Run post-deployment smoke tests
#
# Usage:
#   bash infrastructure/scripts/storage/bootstrap_storage.sh
#
# Safe to re-run (idempotent)
# ------------------------------------------------------------------------------



#!/usr/bin/env bash

set -euo pipefail

source infrastructure/scripts/storage/env/.storage.env

NAMESPACE="storage"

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

# -------------------------- Applying Configmap ---------------------------
apply "Applying Global Mart Env" \
    "infrastructure/manifests/base" \
    "storage-env.yaml" 

# -------------------------- Applying Secrets ---------------------------
apply "Applying MinIO & MySQL Secrets" \
    "infrastructure/manifests/secrets" \
    ".minio-secret.yaml" \
    ".mysql-secret.yaml" 

# -------------------------- HIVE METASTORE ---------------------------
apply "Applying Hive Metastore" \
    "infrastructure/manifests/metastore/hive" \
    "hive-configmap.yaml" \
    "hive-metastore-service.yaml" \
    "hive-metastore-deployment.yaml"


# ------------------------------ MINIO ---------------------------------
apply "Applying MINIO" \
    "infrastructure/manifests/storage/minio" \
    "minio-headless.yaml" \
    "minio-service.yaml" \
    "minio-statefulset.yaml"


# ------------------------------- MYSQL --------------------------------
apply "Applying MYSQL" \
    "infrastructure/manifests/storage/mysql" \
    "mysql-service.yaml" \
    "mysql-statefulset.yaml"

# -------------------------- SUCCESS MESSAGE ---------------------------
echo "======================================================"
echo " ✅ All resources applied successfully"
echo "======================================================"


# -------------------------- Waiting for storage components to be READY" ---------------------------
echo "======================================================"
echo "⏳ Waiting for storage components to be READY"
echo "======================================================"
kubectl -n "$NAMESPACE" wait \
    --for=condition=ready \
    pod\
    -l app="$MYSQL_APP"\
    --timeout=180s

kubectl -n "$NAMESPACE" wait \
    --for=condition=ready \
    pod\
    -l app="$MINIO_APP"\
    --timeout=180s    
# -------------------------------RUNNING SMOKE TESTS----------------------
echo "=================================================================="
echo " Running Storage Smoke Tests"
echo "=================================================================="

# Always delete the job first so it be re-run safely
kubectl -n "$NAMESPACE" delete job storage-smoke-test --ignore-not-found

# Apply the smoke test job
kubectl -n "$NAMESPACE" apply -f infrastructure/manifests/tools/storage-smoke-test.yaml

# Wait for the job to complete (success or failure)
if ! kubectl -n "$NAMESPACE" wait \
    --for=condition=complete \
    job/storage-smoke-test \
    --timeout=120s; then

    echo "❌ Smoke tests FAILED"
    echo "Fetching job logs..."
    kubectl -n "$NAMESPACE" logs job/storage-smoke-test
    exit 1
fi

# Delete smoke test 
kubectl -n "$NAMESPACE" delete job/storage-smoke-test

# -------------------------- SUCCESS MESSAGE ---------------------------
echo "======================================================"
echo "✅ Smoke tests PASSED"
echo "======================================================"



