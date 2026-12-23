#!/usr/bin/env bash

set -euo pipefail

ENV_FILE="${1:-.env}"

if [[ ! -f "$ENV_FILE" ]]; then
    echo "Environment file not found: $ENV_FILE" >&2
    exit 1
fi

set -a
source "$ENV_FILE"
set +a

: "${KAFKA_K8S_BOOTSTRAP:?KAFKA_K8S_BOOTSTRAP is required}"
: "${EVENT_TOPIC:?EVENT_TOPIC is required}"
: "${DLQ_TOPIC:?DLQ_TOPIC is required}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"
: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_DB:?POSTGRES_DB is required}"
: "${ANALYTICS_REPLICAS:?ANALYTICS_REPLICAS is required}"
: "${FRAUD_REPLICAS:?FRAUD_REPLICAS is required}"

ENCODED_PASSWORD=$(python3 -c 'import os, urllib.parse; print(urllib.parse.quote(os.environ["POSTGRES_PASSWORD"], safe=""))')
DATABASE_URL="postgresql://${POSTGRES_USER}:${ENCODED_PASSWORD}@postgres:5432/${POSTGRES_DB}"

kubectl create configmap finance-config \
    --from-literal="KAFKA_BOOTSTRAP=$KAFKA_K8S_BOOTSTRAP" \
    --from-literal="EVENT_TOPIC=$EVENT_TOPIC" \
    --from-literal="DLQ_TOPIC=$DLQ_TOPIC" \
    --dry-run=client \
    -o yaml |
    kubectl apply -f -

kubectl create secret generic finance-db \
    --from-literal="DATABASE_URL=$DATABASE_URL" \
    --from-literal="POSTGRES_PASSWORD=$POSTGRES_PASSWORD" \
    --dry-run=client \
    -o yaml |
    kubectl apply -f -

kubectl apply -f k8s/kafka.yaml -f k8s/postgres.yaml
kubectl rollout status statefulset/kafka --timeout=900s
kubectl rollout status statefulset/postgres --timeout=900s

kubectl delete job topics --ignore-not-found --wait=true
kubectl apply -f k8s/apps.yaml
kubectl wait --for=condition=complete job/topics --timeout=300s
kubectl rollout restart deployment/analytics deployment/fraud deployment/producer

kubectl scale deployment analytics \
    --replicas="$ANALYTICS_REPLICAS"

kubectl scale deployment fraud \
    --replicas="$FRAUD_REPLICAS"

for deployment in analytics fraud producer; do
    kubectl rollout status \
        "deployment/$deployment" \
        --timeout=300s
done

for _ in {1..60}; do
    if [[ "$(kubectl exec postgres-0 -- psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "SELECT to_regclass('public.results')" 2>/dev/null)" == results ]]; then
        exit 0
    fi
    sleep 2
done
echo "Database table 'results' was not created. Check analytics and fraud logs." >&2
exit 1
