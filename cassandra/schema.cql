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

-- The live forecast, written every hour by spark/jobs/score_live.py and read by the API
-- (/forecast). Rows expire after two days: the newest hour is what the dashboard shows, and
-- the lake (/lake/curated/live_forecast, live_ships) keeps the history.
CREATE TABLE IF NOT EXISTS port_forecast_by_port (
  port               text,
  forecast_ts        timestamp, -- the whole hour t the forecast is made at
  horizon_h          int,       -- 6, 12 or 24: the window (t, t + h]
  arrivals           double,    -- expected arrivals in the window
  large_arrivals     double,
  in_port            double,    -- expected ships in port at t + h
  large_in_port      double,
  in_port_now        int,
  large_in_port_now  int,
  ships_in_view      bigint,
  level              double,    -- recent traffic against the training period
  eta_version        text,
  congestion_version text,
  PRIMARY KEY ((port), forecast_ts, horizon_h)
) WITH CLUSTERING ORDER BY (forecast_ts DESC, horizon_h ASC)
  AND default_time_to_live = 172800;

-- The weather outlook written with the forecast: the next 48 hours of the newest Open-Meteo
-- forecast issued by forecast_ts, and whether each hour reaches the limits in
-- config/thresholds.yaml (weather_limits), which are stored with the row.
CREATE TABLE IF NOT EXISTS weather_outlook_by_port (
  port           text,
  forecast_ts    timestamp, -- the hour t of the forecast run
  hour           timestamp, -- the hour the weather is for, from t on
  issued_at      timestamp, -- when Open-Meteo's forecast was fetched
  wind_speed_kn  double,
  wind_gust_kn   double,
  wind_dir_deg   double,
  wave_height_m  double,
  wave_period_s  double,
  gust_over      boolean,
  wave_over      boolean,
  gust_limit_kn  double,
  wave_limit_m   double,
  PRIMARY KEY ((port), forecast_ts, hour)
) WITH CLUSTERING ORDER BY (forecast_ts DESC, hour ASC)
  AND default_time_to_live = 172800;

CREATE TABLE IF NOT EXISTS ship_forecast_by_port (
  port          text,
  forecast_ts   timestamp,
  mmsi          bigint,
  name          text,
  ship_type     text,
  large         boolean,
  lat           double,
  lon           double,
  sog           double,
  distance_nm   double,
  destination   text,      -- esbjerg, offshore, elsewhere or none
  p_arrive_6h   double,
  p_arrive_12h  double,
  p_arrive_24h  double,
  eta           timestamp, -- if it comes: when, and the 70 % range
  eta_lower     timestamp,
  eta_upper     timestamp,
  PRIMARY KEY ((port), forecast_ts, mmsi)
) WITH CLUSTERING ORDER BY (forecast_ts DESC, mmsi ASC)
  AND default_time_to_live = 172800;
