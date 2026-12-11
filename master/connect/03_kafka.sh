#!/usr/bin/env bash
source "$(dirname -- "${BASH_SOURCE[0]}")/../setup/common.sh"
kubectl cluster-info >/dev/null
kubectl apply -f \
    "https://raw.githubusercontent.com/rancher/local-path-provisioner/$LOCAL_PATH_VERSION/deploy/local-path-storage.yaml"
kubectl rollout status deployment/local-path-provisioner -n local-path-storage --timeout=180s
# Substitute only this marker, preserving Kafka's shell variables inside the YAML.
sed "s/__MASTER_IP__/$MASTER_IP/g" "$ROOT/connect/kafka.yaml" | kubectl apply -f -
kubectl rollout status statefulset/kafka -n kafka --timeout=600s
for topic in "$CRAWL_TOPIC" "$DISCOVERED_TOPIC"; do
    kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --create --if-not-exists \
        --topic "$topic" --partitions 2 --replication-factor 2
done
kubectl get pods,pvc,svc -n kafka -o wide
echo "Kafka: $KAFKA_BOOTSTRAP"
