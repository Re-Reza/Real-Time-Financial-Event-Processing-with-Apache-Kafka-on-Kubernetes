CREATE TABLE IF NOT EXISTS receipts (
  apply_no bigserial UNIQUE,
  service text NOT NULL CHECK (service IN ('analytics','fraud')),
  event_id text NOT NULL,
  account_id text NOT NULL,
  sequence bigint NOT NULL,
  payload_hash text NOT NULL,
  amount bigint NOT NULL CHECK (amount > 0),
  kind text NOT NULL,
  occurred_at timestamptz NOT NULL,
  worker text NOT NULL,
  partition_id int NOT NULL,
  kafka_offset bigint NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (service,event_id)
);
CREATE INDEX IF NOT EXISTS by_account ON receipts(service,account_id,apply_no);
CREATE TABLE IF NOT EXISTS account_totals (
  account_id text PRIMARY KEY,
  deposits numeric(38,0) NOT NULL,
  withdrawals numeric(38,0) NOT NULL,
  event_count bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS fraud_results (
  event_id text PRIMARY KEY,
  account_id text NOT NULL,
  amount bigint NOT NULL,
  flagged boolean NOT NULL,
  reason text NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantine (
  service text NOT NULL,
  source_topic text NOT NULL,
  partition_id int NOT NULL,
  kafka_offset bigint NOT NULL,
  reason text NOT NULL,
  dlq_partition int NOT NULL,
  dlq_offset bigint NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (service,source_topic,partition_id,kafka_offset)
);
