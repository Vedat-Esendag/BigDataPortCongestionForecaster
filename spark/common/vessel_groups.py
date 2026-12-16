"""The vessel group rule of the dashboard (M2): the one place it is defined.

A vessel's group comes from its AIS ship type (DMA's text, as in the standardized rows) and its
length in metres:

    merchant          Cargo, Tanker or Passenger, and 50 m long or more
    wind_crew         HSC (in Esbjerg: the crew transfer boats of the offshore wind farms)
    rescue_standby    SAR
    tugs_pilots       Tug, Pilot, Towing, Towing long/wide, Port tender
    dredging          Dredging
    fishing           Fishing
    passenger         Passenger under 50 m, or of unknown length
    offshore_service  everything else, including Cargo and Tanker under 50 m or of unknown length

A length that is unknown never makes a vessel merchant. The rule replaces, for the dashboard,
the older `large` flag (esbjerg_r1.large_ship: Cargo or Tanker, or 90 m or more), which the
visits and ETA tables keep for their own use.

jobs/build_vessel_profiles.py writes the group of every vessel to vessel_profiles, and the API
serves it from there. `group_of` (plain Python) and `group_column` (Spark) are the same rule; a
test checks that they agree on every type.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

MERCHANT_MIN_LENGTH_M = 50.0
MERCHANT_TYPES = ("Cargo", "Tanker", "Passenger")

MERCHANT = "merchant"
PASSENGER = "passenger"
OTHER = "offshore_service"
# AIS ship type -> group, for every type that is not decided by length
BY_TYPE = {
    "HSC": "wind_crew",
    "SAR": "rescue_standby",
    "Tug": "tugs_pilots",
    "Pilot": "tugs_pilots",
    "Towing": "tugs_pilots",
    "Towing long/wide": "tugs_pilots",
    "Port tender": "tugs_pilots",
    "Dredging": "dredging",
    "Fishing": "fishing",
    "Passenger": PASSENGER,
}
# Every group, in the order the dashboard lists them.
GROUPS = (
    MERCHANT,
    OTHER,
    "wind_crew",
    "tugs_pilots",
    "rescue_standby",
    "dredging",
    "fishing",
    PASSENGER,
)


def group_of(ship_type: str | None, length: float | None) -> str:
    """The group of one vessel (see the module docstring)."""
    if ship_type in MERCHANT_TYPES and length is not None and length >= MERCHANT_MIN_LENGTH_M:
        return MERCHANT
    return BY_TYPE.get(ship_type or "", OTHER)


def group_column(ship_type: Column, length: Column) -> Column:
    """group_of as a Spark column."""
    out = F.when(
        ship_type.isin(*MERCHANT_TYPES) & (length >= F.lit(MERCHANT_MIN_LENGTH_M)),
        F.lit(MERCHANT),
    )
    for type_name, group in BY_TYPE.items():
        out = out.when(ship_type == F.lit(type_name), F.lit(group))
    return out.otherwise(F.lit(OTHER))
