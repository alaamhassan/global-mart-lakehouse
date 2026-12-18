#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="storage"

delete(){

    local title="$1"

    local resource_type="$2"

    shift 2

    # print clear sections headers for readability in logs/CI output
    echo "======================================================"
    echo " DELETING $title"
    echo "======================================================"

    for yaml_resource in "$@"; do
        kubectl -n "$NAMESPACE" delete "$resource_type" "$yaml_resource"
    done  
}


# -------------------------- DELETING MinIO & MySQL Secrets ---------------------------
delete "MinIO & MySQL Secrets" \
    "secret" \
    "minio-secret" \
    "mysql-secret" 

# -------------------------- HIVE METASTORE & MinIO & MySQL SERVICES---------------------------
delete "HIVE METASTORE & MinIO & MySQL SERVICES" \
    "service" \
    "hive-metastore-service" \
    "mysql-hms-headless" \
    "minio-headless" \
    "minio-service"

# -------------------------- DELETING HIVE METASTORE CONFIMAP---------------------------
delete "Hive Metastore Configmap"  \
    "configmap" \
    "hive-site-config" 


# -------------------------- DELETING HIVE METASTORE DEPLOYMENT---------------------------
delete "Hive Metastore Deployment" \
    "deploy" \
    "hive-metastore"

# -------------------------- DELETING MinIO & MySQL STATEFULSET---------------------------
delete "MinIO & MySQL StatefulSets"  \
    "statefulset" \
    "mysql-hms" \
    "minio"

# -------------------------- DELETING MinIO & MySQL STATEFULSET---------------------------
delete "MinIO & MySQL PVCs"  \
    "pvc" \
    "minio-storage-minio-0" \
    "mysql-storage-mysql-hms-0"

# -------------------------- Deleting Global Mart Env Configmap ---------------------------
delete "Global Mart Env" \
    "configmap" \
    "storage-env" 


# -------------------------- SUCCESS MESSAGE ---------------------------
echo "======================================================"
echo " ✅ All resources Deleted successfully"
echo "======================================================"




