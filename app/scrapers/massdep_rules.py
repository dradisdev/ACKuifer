"""D-11: MassDEP rules shared by the scraper and the review scripts. Pure functions.

1. The PFAS6 total (the D-10 rule, operator 2026-11-30): the lab's printed total
   where there is one; otherwise only the six compounds at or above the lab's own
   reporting limit count (values it reports without a J flag), so a total made
   only of trace (J) values is a Non-detect, shown with the trace note. A "<x"
   entry is a non-detect at limit x, never a result.
   Soil (ng/g, not on the map) has much lower limits, so its total stays the sum
   of the values the lab reported.
2. Sample identity: the same sample (same PDF, location and sample date) is
   stored once. Locations are compared without the "(medium)" suffix,
   punctuation, spacing or case, which is how the earlier import and the
   scraper wrote the same sample twice.
"""

import re
from typing import Optional

from app.config import PFAS_COMPOUNDS
from app.scrapers.report_totals import reportable_sum

PFAS6_NAMES = tuple(name for name, _, in_pfas6 in PFAS_COMPOUNDS if in_pfas6)

_MEDIUM_SUFFIX = re.compile(r"\s*\((groundwater|drinking_water|soil)\)\s*$", re.I)


def parse_result(raw) -> Optional[float]:
    """A compound or total cell as a number: ND and "<x" are non-detects (0.0)."""
    if raw is None:
        return None
    s = str(raw).strip()
    if re.match(r"^[<>]?\s*ND$", s, re.I) or s.startswith("<"):
        return 0.0
    m = re.search(r">?\s*(\d+\.?\d*(?:E[+-]?\d+)?)", s, re.I)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            return None
    return None


def pfas6_total(compounds: dict, printed: Optional[float], medium: str,
                trace: Optional[set] = None) -> Optional[float]:
    """The PFAS6 total to store.

    The printed total wins. Otherwise, when the lab's qualifiers were read
    (trace = the compounds it flagged J), every value it reported without J
    counts: that is its own reporting limit (operator 2026-11-30). When they were
    not read (trace is None), only values at or above PFAS_REPORTING_LIMIT count.
    """
    if printed is not None:
        return printed
    present = {name: compounds[name] for name in PFAS6_NAMES if compounds.get(name) is not None}
    if not present:
        return None
    if medium == "soil":
        return round(sum(present.values()), 3)
    if trace is not None:
        return round(sum(v for name, v in present.items() if v > 0 and name not in trace), 2)
    return float(reportable_sum(present.values()))


def has_trace(total: Optional[float], compounds: dict) -> bool:
    """A Non-detect total beside a PFAS6 compound value: trace amounts below the limit."""
    return not total and any((compounds.get(name) or 0) > 0 for name in PFAS6_NAMES)


_SAMPLE_POINT = re.compile(r"[-_](?:FL|RL|[RFMC])$", re.I)


def strip_sample_point(location: str) -> str:
    """Drop a trailing sample-point code ("8 BAYBERRY-FL" -> "8 BAYBERRY"): F/FL
    filtered, R/RL raw, M/C (D-12: so the map never shows "Bayberry-Fl")."""
    return _SAMPLE_POINT.sub("", location or "").strip()


def sample_key(location: str) -> str:
    """A location compared without medium suffix, punctuation, spacing or case."""
    s = _MEDIUM_SUFFIX.sub("", location or "")
    return re.sub(r"[^A-Z0-9]", "", s.upper())


def doc_base(source_doc_url: Optional[str]) -> str:
    """The PDF a row came from (source_doc_url without the #fragment)."""
    return (source_doc_url or "").split("#")[0]


def same_sample(a_url, a_location, a_date, b_url, b_location, b_date) -> bool:
    return (doc_base(a_url) == doc_base(b_url) and bool(doc_base(a_url))
            and sample_key(a_location) == sample_key(b_location)
            and a_date == b_date)
