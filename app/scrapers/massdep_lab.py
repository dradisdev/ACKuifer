"""D-11: read the lab's own SAMPLE RESULTS pages in a MassDEP PDF. Pure functions.

Every MassDEP PDF checked on 2026-11-30 (11 of them, ~4,000 pages) carries the
laboratory's standard "SAMPLE RESULTS" pages: Lab ID, Client ID, Date Collected,
Matrix, then one line per compound with result, qualifier, units, reporting limit
(RL), MDL and dilution. This reader is used by the scraper whenever those pages are
present (the older layout parsers remain the fallback) and by the D-11 correction,
so stored values and new scrapes follow one rule.

Per lab sample, every SAMPLE RESULTS page that is not a QC page is one reading
(original run, re-extraction "RE", dilution). Per compound:
  - E (over the calibration range) counts only when no other reading reports the
    compound; the result is then a lab estimate (operator 2026-11-30);
  - otherwise the reading at the lowest dilution is the lab's value;
  - two different values at that dilution: the sample is held (not stored).
PFAS6 = the six compounds the lab reports without J and at or above their own RL
(the lab's own reporting limit, operator 2026-11-30); J values are kept as trace.
Field blanks, equipment blanks, duplicates and lab QC samples are not samples.
"""

import re
from datetime import datetime
from typing import Optional

PFAS6 = ("PFOS", "PFOA", "PFHxS", "PFNA", "PFHpA", "PFDA")
QC_HEADERS = ("Lab Duplicate Analysis", "Matrix Spike Analysis", "Lab Control Sample Analysis",
              "Method Blank Analysis")
NOT_A_SAMPLE = re.compile(r"^(FRB\b|FRB[-_ ]|FIELD BLANK|EQUIPMENT BLANK|TRIP BLANK|.*\bDUPLICATE\b|"
                          r"(MS|MSD|DUP|LCS|LCSD|MB)\b)", re.I)
MATRIX_MEDIUM = {"DW": "drinking_water", "GW": "groundwater", "WATER": "groundwater", "AQ": "groundwater",
                 "SO": "soil", "SOIL": "soil", "SOLID": "soil", "SEDIMENT": "soil"}
_LINE = re.compile(r"\((PFOS|PFOA|PFHxS|PFNA|PFHpA|PFDA)\)\s+(ND|\d+(?:\.\d+)?)\s*([A-Z]{1,2})?\s+"
                   r"(ng/l|ng/g)\s+(\d+(?:\.\d+)?)\s+(?:--|\d+(?:\.\d+)?)\s+(\d+(?:\.\d+)?)", re.I)


def has_lab_pages(pages_text: list) -> bool:
    return any(_is_results_page(t) for t in pages_text)


def _is_results_page(t: str) -> bool:
    return ("SAMPLE RESULTS" in t and "Client ID" in t and "Lab ID" in t
            and not any(h in t for h in QC_HEADERS))


def _iso_date(raw: str) -> Optional[str]:
    for fmt in ("%m/%d/%y", "%m/%d/%Y"):
        try:
            return datetime.strptime(raw, fmt).date().isoformat()
        except (ValueError, TypeError):
            pass
    return None


def read_samples(pages_text: list) -> dict:
    """{lab id: {client_id, date (ISO), matrix, pages, readings: [{compound: reading}]}}."""
    samples = {}
    for n, t in enumerate(pages_text, 1):
        if not _is_results_page(t):
            continue
        lab = re.search(r"Lab ID:\s*(L\d+-\d+)", t)
        cid = re.search(r"Client ID:\s*(.+?)\s+Date Received", t)
        if not lab or not cid:
            continue
        s = samples.setdefault(lab.group(1), {"client_id": cid.group(1).strip(), "date": None,
                                              "matrix": None, "pages": [], "readings": []})
        dc = re.search(r"Date Collected:\s*(\d{1,2}/\d{1,2}/\d{2,4})", t)
        if dc and not s["date"]:
            s["date"] = _iso_date(dc.group(1))
        mx = re.search(r"Matrix:\s*(\S+)", t)
        if mx and not s["matrix"]:
            s["matrix"] = mx.group(1).upper()
        found = {}
        for m in _LINE.finditer(t):
            found[m.group(1)] = {"value": 0.0 if m.group(2).upper() == "ND" else float(m.group(2)),
                                 "qual": (m.group(3) or "").upper(), "units": m.group(4).lower(),
                                 "rl": float(m.group(5)), "dil": float(m.group(6)), "page": n}
        if found:
            s["pages"].append(n)
            s["readings"].append(found)
    return samples


def resolve(sample: dict) -> dict:
    """The lab's values for one sample: compounds, total, trace, estimate, hold, notes."""
    out = {"compounds": {}, "trace": set(), "total": None, "estimate": False, "hold": None, "notes": []}
    total = 0.0
    for name in PFAS6:
        rs = [r[name] for r in sample["readings"] if name in r]
        if not rs:
            out["hold"] = f"{name} not reported"
            return out
        ok = [r for r in rs if "E" not in r["qual"]]
        if not ok:
            ok = rs
            out["estimate"] = True
            out["notes"].append(f"{name} lab estimate (E only)")
        low = min(r["dil"] for r in ok)
        best = {(r["value"], r["qual"]) for r in ok if r["dil"] == low}
        if len(best) > 1:
            out["hold"] = f"{name}: different values at dilution {low:g}"
            return out
        value, qual = best.pop()
        r = next(r for r in ok if r["dil"] == low and r["value"] == value)
        if len(rs) > 1:
            out["notes"].append(f"{name} {value:g}{qual} (dil {low:g}, p{r['page']}; {len(rs)} readings)")
        out["compounds"][name] = value
        if value > 0 and "J" not in qual and (value >= r["rl"] or "E" in qual):
            total += value
        elif value > 0:
            out["trace"].add(name)
    out["total"] = round(total, 2)
    return out


def medium_of(sample: dict) -> str:
    units = {r[n]["units"] for r in sample["readings"] for n in r}
    if sample.get("matrix") in MATRIX_MEDIUM:
        return MATRIX_MEDIUM[sample["matrix"]]
    return "soil" if "ng/g" in units else "groundwater"


def lab_locations(pages_text: list) -> tuple:
    """(locations in the scraper's format, held [(client id, reason)])."""
    locations, held = [], []
    for lab_id, s in read_samples(pages_text).items():
        if NOT_A_SAMPLE.match(s["client_id"]):
            continue
        r = resolve(s)
        if r["hold"]:
            held.append((s["client_id"], r["hold"]))
            continue
        locations.append({
            "well_id": s["client_id"], "medium": medium_of(s), "depth_ft": None,
            "sample_date": s["date"], "pfas6": r["total"], "compounds": r["compounds"],
            "trace": r["trace"], "lab_estimate": r["estimate"], "lab_id": lab_id,
            "lat": None, "lng": None, "address": None, "id_source": "lab_results_page",
        })
    return locations, held
