#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="datasets"

delete(){

    local title="$1"

    local resource_type="$2"

    shift 2

    # print clear sections headers for readability in logs/CI output
    echo "======================================================"
    echo " Deleting $title"
    echo "======================================================"

    for yaml_resource in "$@"; do
        kubectl -n "$NAMESPACE" delete "$resource_type" "$yaml_resource" --ignore-not-found
    done  
}


# -------------------------- DELETING BRAZILIAN MSSQL SECRET ---------------------------
delete "BRAZILIAN MSSQL SECRET" \
    "secret" \
    "brazilian-mssql-secret" 

# -------------------------- DELETING MSSQL SERVICE---------------------------
delete "MSSQL SERVICE" \
    "service" \
    "mssql-headless-service" 


# -------------------------- DELETING MSSQL-DATASETS STATEFULSET---------------------------
delete "DELETING MSSQL-DATASETS STATEFULSET"  \
    "statefulset" \
    "datasets-mssql" 

# -------------------------- DELETING PVC ---------------------------
delete "MinIO & MySQL PVCs"  \
    "pvc" \
    "brazilian-mssqldb-datasets-mssql-0" 

# -------------------------- DELETING CONFIGMAP & NAMESPACE ---------------------------
delete "DELETING CONFIGMAP" \
    "configmap" \
    "datasets-env" 

delete "DELETING NAMESPACE" \
"namespace" \
"dataset-namespace" 


# -------------------------- SUCCESS MESSAGE ---------------------------
echo "======================================================"
echo " ✅ All resources Deleted successfully"
echo "======================================================"




