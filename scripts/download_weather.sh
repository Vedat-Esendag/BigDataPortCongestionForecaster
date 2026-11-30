#!/usr/bin/env bash
# Download hourly wind (archive API) and waves (marine API) from Open-Meteo for one port.
#   scripts/download_weather.sh [FROM] [TO] [PORT]
#   defaults: 2025-09-01, yesterday, dkebj
# Writes data/weather/<port>/wind.json and waves.json (git ignores data/). The point is the
# `weather.open_meteo` entry of config/ports.yaml. Times are GMT, like the AIS data.
# Then: infra/k8s/spark/school/put-weather.sh data/weather/<port>
# Weather data by Open-Meteo.com, CC BY 4.0; the free API is for non-commercial use.
set -euo pipefail
cd "$(dirname "$0")/.."

FROM="${1:-2025-09-01}"
TO="${2:-$(date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)}"
PORT="${3:-dkebj}"

read -r LAT LON < <(python3 - "$PORT" <<'PY'
import sys, yaml
port = next(p for p in yaml.safe_load(open("config/ports.yaml"))["ports"] if p["id"] == sys.argv[1])
print(port["weather"]["open_meteo"]["lat"], port["weather"]["open_meteo"]["lon"])
PY
)
OUT="data/weather/$PORT"
mkdir -p "$OUT"
common="latitude=$LAT&longitude=$LON&start_date=$FROM&end_date=$TO&timezone=GMT"
curl -fsS -o "$OUT/wind.json" \
  "https://archive-api.open-meteo.com/v1/archive?$common&hourly=wind_speed_10m,wind_direction_10m,wind_gusts_10m&wind_speed_unit=kn"
curl -fsS -o "$OUT/waves.json" \
  "https://marine-api.open-meteo.com/v1/marine?$common&hourly=wave_height,wave_direction,wave_period"
ls -l "$OUT"
