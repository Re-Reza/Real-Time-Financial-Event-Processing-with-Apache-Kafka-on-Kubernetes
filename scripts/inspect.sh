#!/usr/bin/env bash
set -euo pipefail
k=(kubectl -n finance)
"${k[@]}" get pods,svc,pvc
"${k[@]}" exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic financial.events.v1
for group in analytics-v1 fraud-v1; do
  for flag in --offsets --members; do
    "${k[@]}" exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$group" "$flag"
  done
done
"${k[@]}" exec -i postgres-0 -- psql -X -v ON_ERROR_STOP=1 -U finance -d finance <<'SQL'
SELECT service,worker,partition_id,count(*) AS events,max(kafka_offset) AS latest
FROM receipts GROUP BY 1,2,3 ORDER BY 1,2,3;
SELECT service,event_id,account_id,sequence,partition_id,kafka_offset FROM receipts ORDER BY apply_no DESC LIMIT 10;
SELECT *,deposits-withdrawals AS net FROM account_totals ORDER BY event_count DESC LIMIT 8;
SELECT * FROM fraud_results ORDER BY flagged DESC,event_id DESC LIMIT 8;
SELECT * FROM quarantine ORDER BY created_at DESC LIMIT 6;
SQL
