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

-- The live ETA (#78): spark/jobs/score_eta.py scores the ships near the port from the live feed
-- and writes one run at a time, the ships first and the run row last; the API's /forecast (#79)
-- reads the newest run of a port, then that run's ships. Times are UTC.

-- One row per run, newest first: when it scored, how fresh the live data was, how many ships it
-- found per status, and which model (v=... folder and the commit it was built from) and which
-- scorer image and commit made it.
CREATE TABLE IF NOT EXISTS eta_runs_by_port (
  port             text,
  scored_at        timestamp, -- the moment scored (--at, default the start of the run)
  data_until       timestamp, -- the newest live position read
  ships            int,
  heading_in       int,
  waiting_off_port int,
  leaving          int,
  model_version    text,      -- the model folder, v=<UTC time>
  model_git_sha    text,      -- the commit the model was trained with
  scorer_git_sha   text,      -- the commit of the image that scored
  scorer_image     text,
  hybrid           text,      -- JSON: gate, cutoff_min, min_closing_kn
  PRIMARY KEY ((port), scored_at)
) WITH CLUSTERING ORDER BY (scored_at DESC);

-- The ships of one run: a ship near port is heading_in (with an ETA and its typical error), waiting_off_port
-- or leaving (common/eta_live.py). One partition per run, so a run is read whole.
CREATE TABLE IF NOT EXISTS eta_ships_by_run (
  port               text,
  scored_at          timestamp,
  mmsi               bigint,
  name               text,
  ship_type          text,
  large              boolean,
  destination        text,      -- esbjerg, offshore, elsewhere or none (common/destination.py)
  position_ts        timestamp, -- the ship's last position, which was scored
  lat                double,
  lon                double,
  sog                double,
  cog                double,
  distance_nm        double,
  closing_speed_kn   double,
  status             text,      -- heading_in, waiting_off_port or leaving
  eta                timestamp, -- heading_in only: position_ts + minutes_to_arrival
  typical_error_min  double,    -- the hybrid's median validation error for that lead, in minutes:
                                -- a typical error, not a confidence interval
  minutes_to_arrival double,
  method             text,      -- distance_speed or model: which part of the hybrid answered
  crew_eta           timestamp, -- the last ETA the crew sent, at most 3 days old
  PRIMARY KEY ((port, scored_at), mmsi)
);

-- Every ship seen in the port box (config/ports.yaml bbox) in the 30 minutes before a run: its
-- last live position, for the map (/live, #81). Written by spark/jobs/score_eta.py with the ships
-- above and before the run row, in one partition per run.
CREATE TABLE IF NOT EXISTS live_positions_by_run (
  port               text,
  scored_at          timestamp,
  mmsi               bigint,
  name               text,
  ship_type          text,
  lat                double,
  lon                double,
  sog                double,
  cog                double,
  position_ts        timestamp, -- the ship's last position up to scored_at
  status             text,      -- heading_in, waiting_off_port, leaving, or in_port (in the harbour)
  PRIMARY KEY ((port, scored_at), mmsi)
);

-- The dashboard (M2). Both tables are written once a day by Spark jobs and read by the API.

-- One profile per vessel seen in the port box, from the static data it sent: DMA's rows, and the
-- live feed's after the last DMA day (spark/jobs/build_vessel_profiles.py). One partition per
-- port, so GET /vessels reads one partition and GET /vessels/{mmsi} one row. vessel_group is the
-- dashboard's group (spark/common/vessel_groups.py); merchant is vessel_group = 'merchant'.
CREATE TABLE IF NOT EXISTS vessel_profiles (
  port          text,
  mmsi          bigint,
  name          text,
  imo           text,
  ship_type     text,      -- AIS type in DMA's text; null when only "Undefined" was sent
  length        double,    -- metres
  width         double,
  draught_min   double,
  draught_max   double,
  destinations  list<text>, -- the 3 sent most often, upper-cased
  flag          text,      -- country of the MMSI's MID (ITU), or "unknown"
  flag_mid      text,
  first_seen    timestamp,
  last_seen     timestamp,
  vessel_group  text,      -- merchant, offshore_service, wind_crew, tugs_pilots,
                           -- rescue_standby, dredging, fishing or passenger
  merchant      boolean,
  sources       text,      -- dma, live or dma,live
  updated_at    timestamp,
  PRIMARY KEY ((port), mmsi)
);

-- Figures for the "Data and accuracy" page, one JSON document per name: eta_test, eta_live,
-- crew_eta, pipeline, quality (spark/jobs/build_dashboard_stats.py). GET /stats/{name} serves one.
CREATE TABLE IF NOT EXISTS dashboard_stats (
  name        text,
  json        text,
  updated_at  timestamp,
  PRIMARY KEY ((name))
);
