// The names and colours of the vessel groups and of the four states. Which group a vessel is in comes
// from the API (config/dashboard.yaml, served as `group`). Merchant has the strong depth blue, the
// other groups muted tones. The Now page colours its ships by state (STATUS_COLOR), not by group.

export const GROUP_ORDER = [
  "merchant",
  "offshore_service",
  "wind_crew",
  "tugs_pilots",
  "rescue_standby",
  "dredging",
  "fishing",
  "passenger",
] as const;

export const GROUP_LABEL: Record<string, string> = {
  merchant: "Merchant",
  offshore_service: "Offshore and service",
  wind_crew: "Wind crew boats",
  tugs_pilots: "Tugs and pilots",
  rescue_standby: "Rescue and standby",
  dredging: "Dredging",
  fishing: "Fishing",
  passenger: "Passenger",
};

// What the group means, for tooltips and the legend.
export const GROUP_NOTE: Record<string, string> = {
  merchant: "Cargo, tanker or passenger, 50 m or longer, apart from a few vessels set by hand",
  offshore_service: "Every other type, and cargo or tanker under 50 m",
  wind_crew: "AIS type HSC: crew boats of the wind farms",
  tugs_pilots: "Tug, pilot, towing and port tender",
  rescue_standby: "AIS type SAR",
  dredging: "AIS type dredging",
  fishing: "AIS type fishing",
  passenger: "Passenger under 50 m",
};

export const GROUP_COLOR: Record<string, string> = {
  merchant: "#2B6A93",
  offshore_service: "#7B8790",
  wind_crew: "#5F8579",
  tugs_pilots: "#8A7A63",
  rescue_standby: "#8D6A72",
  dredging: "#6F6A55",
  fishing: "#66758C",
  passenger: "#7E6F8E",
};

export const STATUS_LABEL: Record<string, string> = {
  heading_in: "Coming in",
  waiting_off_port: "Waiting off port",
  leaving: "Leaving",
  in_port: "In port",
};

export const STATUS_COLOR: Record<string, string> = {
  heading_in: "#E39B00",
  waiting_off_port: "#B4502A",
  leaving: "#75629E",
  in_port: "#2B6A93",
};

export const LATE_COLOR = "#B8322A";

export const AMBER = "#E39B00";

export const NO_TYPE = "Type not received";

// The AIS type in plain words. "Undefined" is AIS type 0: the crew set none.
export function typeName(shipType: string | null): string {
  if (shipType === null || shipType === "Undefined") return NO_TYPE;
  return { HSC: "Fast craft", SAR: "Rescue" }[shipType] ?? shipType;
}

// Boats based in the harbour: score-eta gives them no ETA (HARBOUR_CRAFT_TYPES in
// spark/common/eta_dataset.py).
export const NO_ETA_TYPES = ["Pilot", "Port tender", "Tug", "SAR"];

export function groupLabel(group: string): string {
  return GROUP_LABEL[group] ?? group;
}

// "Group, AIS type" for a vessel, as shown under its name. When the AIS type says the same as the
// group (a fishing vessel in Fishing), the group is shown once instead of "Fishing, Fishing".
export function kindText(group: string, shipType: string | null | undefined): string {
  const label = groupLabel(group);
  if (!shipType) return `${label}, type not sent`;
  return shipType.toLowerCase() === label.toLowerCase() ? label : `${label}, ${shipType}`;
}

export function groupColor(group: string): string {
  return GROUP_COLOR[group] ?? GROUP_COLOR.offshore_service;
}

// The order the page lists groups in; unknown ones last, by name.
export function byGroupOrder(a: string, b: string): number {
  const ia = GROUP_ORDER.indexOf(a as (typeof GROUP_ORDER)[number]);
  const ib = GROUP_ORDER.indexOf(b as (typeof GROUP_ORDER)[number]);
  return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib) || a.localeCompare(b);
}
