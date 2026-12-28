#!/usr/bin/env bash
# Measures how fast the consumers clear a backlog of the full test set.
# Usage: bash k8s/drain-test.sh <number of consumers>
set -euo pipefail
consumers=${1:?usage: bash k8s/drain-test.sh <number of consumers>}

# Messages waiting in "transactions", summed over its partitions.
lag() {
  kubectl exec deploy/kafka -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:19092 --describe --group scorer 2>/dev/null |
    awk '$2 == "transactions" && $6 ~ /^[0-9]+$/ { total += $6; rows++ } END { if (rows) print total }'
}

echo "Pausing the consumers..."
kubectl scale deploy/consumer --replicas=0
kubectl wait --for=delete pod -l app=consumer --timeout=90s || true

echo "Queueing the test set..."
kubectl delete job producer --ignore-not-found
kubectl apply -f k8s/producer.yaml
kubectl wait --for=condition=complete job/producer --timeout=10m
backlog=$(lag)
echo "Backlog: ${backlog:?could not read the lag} messages"

echo "Starting $consumers consumer(s)..."
kubectl scale deploy/consumer --replicas="$consumers"

# Time only the steady middle part, leaving out pod startup and the tail.
start_lag="" start_time=""
deadline=$(($(date +%s) + 900))
while [ "$(date +%s)" -lt "$deadline" ]; do
  current=$(lag || true)
  now=$(date +%s)
  if [ -n "$current" ] && [ "$current" -lt "$backlog" ]; then
    echo "  lag: $current"
    if [ -z "$start_lag" ]; then
      start_lag=$current start_time=$now
    elif [ "$current" -le $((backlog / 10)) ]; then
      awk -v n=$((start_lag - current)) -v s=$((now - start_time)) -v c="$consumers" \
        'BEGIN { printf "\n%s consumer(s): %d messages in %d s = %.0f per second\n", c, n, s, n / s }'
      exit 0
    fi
  fi
  sleep 2
done
echo "Gave up after 15 minutes" >&2
exit 1
