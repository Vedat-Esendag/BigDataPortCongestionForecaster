"""The destination the crew typed into AIS, as a feature: is the ship heading for Esbjerg?

AIS static messages carry free text such as "ESBJERG", "DK EBJ", "DKEBJ OWF HR3" or "NLRTM". On
the history box (August to November 2026, jobs/probe_destination.py):
  - 98 % of arriving cargo ships and tankers and 89 % of service boats named Esbjerg in the 48 h
    before arriving; fishing boats only 25 % (they name fishing grounds or nothing)
  - of the cargo ships and tankers in view that named Esbjerg, 80 % arrived within 24 h, against
    2.4 % of all cargo ships and tankers in view

The text is reduced to one of four classes, so the trees get a clean category and the live job
can compute the same one from the aisstream destination field:

  esbjerg    the port: ESBJERG, DKEBJ, DK EBJ, typos like ESBERG, and trips that start or end
             there ("ESBJERG-HR2-ESBJERG")
  offshore   a wind farm or field without the port in the text (HR3, DTSB, DANTYSK, ... OWF):
             crew boats that will come back to Esbjerg, but not straight away
  elsewhere  any other text (another port, "FISHING GROUND", "SURVEY")
  none       no destination sent yet (null, empty, or DMA's "Unknown", which cleaning makes null)
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

CLASSES = ("esbjerg", "offshore", "elsewhere", "none")

# Matched against the upper-cased text with everything but letters and digits removed.
ESBJERG_PATTERN = r"(ESBJ|ESBERG|ESJERG|ESBIERG|DKEBJ|DKEJB|DKESB|^EBJ|EBJ$)"
OFFSHORE_PATTERN = (
    r"(OWF|WINDFARM|VINDPARK|HORNSREV|HORNREV|^HR[123]|DTSB|SBOWF|DANTYSK|HELWIN|SANDBANK"
    r"|BUTENDIEK|GLOBALTECH|NORDSEEOST|AMRUMBANK|MEERWIND|GODEWIND|BORKUM|THOROWF|HR[123]$)"
)


def normalized(text: Column) -> Column:
    """Upper case, letters and digits only ("DK EBJ" -> "DKEBJ"); null and "" stay null."""
    out = F.regexp_replace(F.upper(text), r"[^A-Z0-9]", "")
    return F.when(out != "", out)


def destination_class(text: Column) -> Column:
    """One of CLASSES for a raw destination text."""
    n = normalized(text)
    return (
        F.when(n.isNull(), F.lit("none"))
        .when(n.rlike(ESBJERG_PATTERN), F.lit("esbjerg"))
        .when(n.rlike(OFFSHORE_PATTERN), F.lit("offshore"))
        .otherwise(F.lit("elsewhere"))
    )


def sent(text: Column) -> Column:
    """The text when it says something, else null (so F.last(..., ignorenulls) skips it)."""
    return F.when(normalized(text).isNotNull(), text)
