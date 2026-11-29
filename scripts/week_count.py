"""Independent count of cleaned DMA days, without the repo's own code (a check on clean_dma.py).

Reads the standardized and quarantine zones with plain spark.read.parquet (no common.* helpers,
no explicit schema) and prints, per day:
    kept rows, distinct MMSI, exact duplicate kept rows, the kept lat/lon range,
    quarantined rows, and the quarantined rows per exact reject_reason string.
A quarantined row has one reject_reason: every reason that applies, joined by ";". The lines here
are per exact string, so they add up to the quarantined count; the load log's
quarantined_by_reason counts a row once under each of its reasons, so its sum can be larger.
Usage: week_count.py <lake root URI> <first day> <last day>   (days as YYYY-MM-DD, inclusive)
On the school cluster: make k8s-week-count FROM=... TO=... (infra/k8s/spark/README.md).
"""

import sys
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if len(sys.argv) != 4:
    sys.exit("usage: week_count.py <lake root URI> <first day> <last day>")
lake = sys.argv[1].rstrip("/")
first, last = date.fromisoformat(sys.argv[2]), date.fromisoformat(sys.argv[3])
days = [str(first + timedelta(n)) for n in range((last - first).days + 1)]
if not days:
    sys.exit(f"no days: {first} is after {last}")
spark = SparkSession.builder.appName("week-count").getOrCreate()
spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")

std = spark.read.parquet(f"{lake}/standardized/ais_positions/source=dma")
quar = spark.read.parquet(f"{lake}/quarantine/ais_positions/source=dma")
std = std.where(F.col("day").isin(days))
quar = quar.where(F.col("day").isin(days))
# line_no and chunk are the file position, unique per row; compare the values only
data_cols = [c for c in std.columns if c not in ("day", "line_no", "chunk")]

kept = {
    r["day"]: r
    for r in std.groupBy("day")
    .agg(
        F.count("*").alias("rows"),
        F.count_distinct("mmsi").alias("mmsi"),
        F.min("lat").alias("lat_min"),
        F.max("lat").alias("lat_max"),
        F.min("lon").alias("lon_min"),
        F.max("lon").alias("lon_max"),
    )
    .collect()
}
distinct_rows = {
    r["day"]: r["n"]
    for r in std.select(*data_cols, "day")
    .distinct()
    .groupBy("day")
    .agg(F.count("*").alias("n"))
    .collect()
}
bad = {r["day"]: r["n"] for r in quar.groupBy("day").agg(F.count("*").alias("n")).collect()}
combos = quar.groupBy("day", "reject_reason").count().orderBy("day", F.desc("count")).collect()

for d in days:
    k = kept.get(d)
    if k is None:
        print(f"[week-count] {d} kept 0 (no standardized rows)", flush=True)
        continue
    dup = k["rows"] - distinct_rows.get(d, 0)
    print(
        f"[week-count] {d} kept {k['rows']} mmsi {k['mmsi']} kept_exact_duplicates {dup} "
        f"lat {k['lat_min']}..{k['lat_max']} lon {k['lon_min']}..{k['lon_max']} "
        f"quarantined {bad.get(d, 0)}",
        flush=True,
    )
for r in combos:
    print(f"[week-count] {r['day']} reason {r['reject_reason']} rows {r['count']}", flush=True)

total_kept = sum(k["rows"] for k in kept.values())
total_bad = sum(bad.values())
total_mmsi = std.agg(F.count_distinct("mmsi")).first()[0]
print(
    f"[week-count] TOTAL kept {total_kept} quarantined {total_bad} distinct_mmsi_week {total_mmsi}",
    flush=True,
)
spark.stop()
