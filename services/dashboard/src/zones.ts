// The two zones the analysis uses. The map draws the harbour zone; the Nordby ferry zone is only
// kept here for spark/tests/test_dashboard_zones.py, which checks that both still are Spark's
// numbers (spark/common/esbjerg_r1.py: PORT_ZONE and NORDBY_ZONE, lat_min, lon_min, lat_max,
// lon_max). The /ports berth_area is a placeholder and is not drawn.

export const HARBOUR_ZONE = { latMin: 55.44, lonMin: 8.405, latMax: 55.49, lonMax: 8.49 };
export const NORDBY_ZONE = { latMin: 55.44, lonMin: 8.395, latMax: 55.462, lonMax: 8.418 };

type Box = typeof HARBOUR_ZONE;

export function ring(b: Box): [number, number][] {
  return [
    [b.lonMin, b.latMin],
    [b.lonMax, b.latMin],
    [b.lonMax, b.latMax],
    [b.lonMin, b.latMax],
    [b.lonMin, b.latMin],
  ];
}
