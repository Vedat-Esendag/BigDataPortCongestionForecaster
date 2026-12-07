-- Keyspace and tables. Applied by the cassandra-init container (make up, storage profile) and by
-- the cassandra-init Job on Kubernetes. Every statement is safe to run again.
-- SimpleStrategy with factor 1 is for a single-machine demo. Use NetworkTopologyStrategy and a
-- higher factor on a real cluster. Here the data is derived: spark/jobs/load_cassandra.py
-- rebuilds it from /lake/curated/visits (#21), so losing the node loses nothing for good.

CREATE KEYSPACE IF NOT EXISTS portcongestion
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE portcongestion;

-- The visits of the port analysis (#20, #21), one row per visit of a ship to the harbour, with
-- every column of the visits contract (VISITS_SCHEMA in spark/common/visits.py), so a row reads
-- straight into the API's Visit model. Filled by spark/jobs/load_cassandra.py, read by the API
-- (services/api/src/api/stores/cassandra.py). Timestamps are UTC.

-- Visits in a time range: one partition per port and arrival month, oldest first.
-- A range across months reads one partition per month.
CREATE TABLE IF NOT EXISTS visits_by_port_month (
  port           text,
  month          text,      -- YYYY-MM of arrival
  arrival        timestamp,
  mmsi           bigint,
  visit_id       text,
  name           text,
  ship_type      text,
  length         double,
  large          boolean,
  departure      timestamp, -- null when the ship was never seen leaving
  stay_min       double,
  quality        text,      -- complete, incomplete or ambiguous
  quality_reason text,
  messages       int,
  max_gap_min    double,
  block          int,
  PRIMARY KEY ((port, month), arrival, mmsi)
) WITH CLUSTERING ORDER BY (arrival ASC, mmsi ASC);

-- The stays of one vessel, newest first.
CREATE TABLE IF NOT EXISTS stays_by_vessel (
  mmsi           bigint,
  arrival        timestamp,
  port           text,
  month          text,
  visit_id       text,
  name           text,
  ship_type      text,
  length         double,
  large          boolean,
  departure      timestamp,
  stay_min       double,
  quality        text,
  quality_reason text,
  messages       int,
  max_gap_min    double,
  block          int,
  PRIMARY KEY ((mmsi), arrival, port)
) WITH CLUSTERING ORDER BY (arrival DESC, port ASC);

-- The tables of the ETA prediction design, which is out of scope. Nothing writes or reads them.
DROP TABLE IF EXISTS ship_prediction_by_port_day;
DROP TABLE IF EXISTS port_outlook_by_port_day;
DROP TABLE IF EXISTS weather_delay_by_port;
DROP TABLE IF EXISTS eval_metrics_by_port_day;
