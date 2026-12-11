"""D-3: one standard spelling per street, for display and for new results.

Mechanical rules only, no guessing:
  - D-14: a leading well label and the house number after it are removed
    ("#3 32 Squam Road" -> "Squam Road"; house numbers are never shown). No Town
    street name starts with a digit or "#" (data/parcel_streets.json); ordinal
    streets ("5th Way") are untouched. A name that is nothing but a label ("#2")
    becomes None, so the caller falls back (parcel street or "Unknown location");
  - a leading fraction left over from a house number is removed
    ("1/2 Skyline Drive" -> "Skyline Drive"; house numbers are never shown);
  - a trailing parcel tag is removed ("Deer Run Rd M/P: 57-13.1" -> "Deer Run Road");
  - the town name and anything after it are removed, as the rest of the address
    ("Polpis Rd Nantucket" -> "Polpis Road"; "Millbrook Road Nantucket <name>"
    -> "Millbrook Road", so an owner's name is never shown), unless "Nantucket"
    is the first word;
  - an all-caps word becomes title case ("SESACHACHA" -> "Sesachacha");
  - a trailing abbreviated suffix is spelled out from STREET_SUFFIXES
    ("Polpis Rd" / "Polpis RD" / "Polpis Rd." -> "Polpis Road"), also before a
    trailing parenthetical ("Polpis Rd (A)" -> "Polpis Road (A)");
  - known corrections from STREET_NAME_CORRECTIONS ("5th Way" -> "Fifth Way"),
    also applied to search;
  - operator-decided D-8 corrections from STREET_NAME_DISPLAY_CORRECTIONS
    ("Quidnet" -> "Quidnet Road", "Lover's Lane" -> "Lovers Lane"), display only;
  - D-14: a misspelling of one of two real streets, settled by the result's
    neighborhood (STREET_NAME_BY_NEIGHBORHOOD; "Polchick Avenue" in Surfside ->
    "Pochick Avenue"); without a listed neighborhood it is left as it is;
  - D-14: a name with no street suffix that matches exactly one street in the Town's
    parcel street list once a suffix is added ("Oak Hollow" -> "Oak Hollow Lane").
    Two or more matches ("Miacomet": Avenue and Road) leave it as it is, so
    different real streets are never merged. A neighborhood name ("Nantucket",
    "Sconset", "Polpis") is never given a suffix: it may mean the place, not the
    street (those go through the operator, as in D-8).

Anything not listed is left as it is; new judgement cases go through the operator.
"""

import re
from typing import Optional

from app.config import (
    NEIGHBORHOODS,
    STREET_NAME_BY_NEIGHBORHOOD,
    STREET_NAME_CORRECTIONS,
    STREET_NAME_DISPLAY_CORRECTIONS,
    STREET_SUFFIXES,
)

_LEADING_FRACTION = re.compile(r"^\d+/\d+\s+")
_WELL_LABEL = re.compile(r"^(?:#\s*\d+[A-Za-z]?\b\s*)+")
_HOUSE_NUMBER = re.compile(r"^\d+[A-Za-z]?(?:\s+\d+/\d+)?\s+")
# Only labels, house numbers or fractions ("#2", "30R", "1/2"): nothing to show.
_ONLY_NUMBER = re.compile(r"^[#\d\s/]+[A-Za-z]?$")
_PARCEL_TAG = re.compile(r"\s+m\s*/\s*p\b.*$", re.I)
_TRAILING_TOWN = re.compile(r",?\s+nantucket\b.*$", re.I)
_TRAILING_PAREN = re.compile(r"(\s+\([^)]*\))$")
_SUFFIX_WORDS = frozenset(v.lower() for v in STREET_SUFFIXES.values())
_PLACE_NAMES = frozenset(n.lower() for n in NEIGHBORHOODS)
_BY_NEIGHBORHOOD = {k.lower(): v for k, v in STREET_NAME_BY_NEIGHBORHOOD.items()}
_CORRECTIONS = {k.lower(): v for k, v in
                {**STREET_NAME_CORRECTIONS, **STREET_NAME_DISPLAY_CORRECTIONS}.items()}


def _fix_case(word: str) -> str:
    if len(word) > 1 and word.isalpha() and word.isupper():
        return word.capitalize()
    return word


def _add_unique_suffix(core: str) -> str:
    """D-14: "Oak Hollow" -> "Oak Hollow Lane" when exactly one Town street fits."""
    words = core.split()
    if not words or words[-1].lower() in _SUFFIX_WORDS or core.lower() in _PLACE_NAMES:
        return core
    from app.geo.parcel_lookup import town_street_names  # lazy: loads the parcel data
    town = town_street_names()
    if core in town:
        return core
    prefix = core.lower() + " "
    fits = [t for t in town
            if t.lower().startswith(prefix) and len(t.split()) == len(words) + 1
            and t.split()[-1].lower() in _SUFFIX_WORDS]
    return fits[0] if len(fits) == 1 else core


def normalize_street_name(name: Optional[str], neighborhood: Optional[str] = None) -> Optional[str]:
    """Return the standard spelling of a street name (None/empty passes through).

    `neighborhood` (the result's) settles the few names in STREET_NAME_BY_NEIGHBORHOOD.
    """
    if not name:
        return name
    s = " ".join(name.split())
    s = _WELL_LABEL.sub("", s)
    s = _HOUSE_NUMBER.sub("", s)
    s = _LEADING_FRACTION.sub("", s)
    s = _PARCEL_TAG.sub("", s).strip()
    s = _TRAILING_TOWN.sub("", s).strip()
    if not s or _ONLY_NUMBER.match(s):
        # Nothing left but a label or a number: never show it (D-14).
        return None

    m = _TRAILING_PAREN.search(s)
    tail = m.group(1) if m else ""
    core = s[: m.start()] if m else s

    words = [_fix_case(w) for w in core.split()]
    if len(words) >= 2:
        full = STREET_SUFFIXES.get(words[-1].rstrip(".").lower())
        if full:
            words[-1] = full
    core = " ".join(words)
    core = _CORRECTIONS.get(core.lower(), core)
    core = _BY_NEIGHBORHOOD.get(core.lower(), {}).get(neighborhood or "", core)
    core = _add_unique_suffix(core)
    return core + tail


def street_from_address(address: Optional[str]) -> Optional[str]:
    """Street name only, in its standard spelling. House numbers are never shown."""
    if not address:
        return None
    # Take portion before first comma
    street_part = address.split(",")[0].strip()
    # Strip leading house number + optional letter suffix (e.g. "30R"), and a
    # fraction that belongs to it (e.g. "12 1/2").
    street_part = re.sub(r"^\d+[A-Za-z]?(?:\s+\d+/\d+)?\s+", "", street_part)
    return normalize_street_name(street_part) if street_part else None


def apply_search_corrections(query: str) -> str:
    """Spell out known street names inside a free-text search ("10 5th Way" -> "10 Fifth Way").

    A correction applies only when the name ends the street part of the query
    (followed by a comma or the end), so "10 Millbrook Rd" never becomes
    "10 Millbrook Road Rd".
    """
    for wrong, right in STREET_NAME_CORRECTIONS.items():
        query = re.sub(rf"(?<![\w/]){re.escape(wrong)}(?=\s*(?:,|$))", right, query, flags=re.I)
    return match_town_street(query)


_APOSTROPHES = re.compile(r"['‘’ʼ`]")


def _street_key(name: str) -> str:
    """Case, spacing and apostrophes (straight or curly) don't tell streets apart."""
    return " ".join(_APOSTROPHES.sub("", name).lower().split())


_town_keys: Optional[dict] = None


def _town_street_keys() -> dict:
    """{street key: Town spelling}; a key shared by two streets is left out (never merge)."""
    global _town_keys
    if _town_keys is None:
        from app.geo.parcel_lookup import town_street_names  # lazy: loads the parcel data
        keys: dict = {}
        for name in town_street_names():
            k = _street_key(name)
            keys[k] = None if k in keys else name
        _town_keys = {k: v for k, v in keys.items() if v}
    return _town_keys


def match_town_street(query: str) -> str:
    """Search only: use the Town list's spelling of a typed street, ignoring apostrophes.

    The geocoder matches only the spelling OpenStreetMap stores ("Toms Way",
    "Anne's Lane"), and the Town list (data/parcel_streets.json) comes from the same
    data. So "10 Tom's Way, Nantucket" -> "10 Toms Way, Nantucket" and "Annes Lane"
    -> "Anne's Lane". The house number and anything after the street are kept; a
    street not on the list is left as typed.
    """
    head, sep, rest = query.partition(",")
    town = _TRAILING_TOWN.search(head)
    tail = head[town.start():] if town else ""
    head = head[: town.start()] if town else head
    number = _HOUSE_NUMBER.match(head.strip())
    lead = number.group(0) if number else ""
    street = head.strip()[len(lead):]
    spelled = _town_street_keys().get(_street_key(street)) if street else None
    if not spelled or spelled == street:
        return query
    return f"{lead}{spelled}{tail}{sep}{rest}"


# F-7: the well (Board of Health) or sample point (MassDEP) a result came from, for
# telling apart several results on one spot and date. Taken from the report's own
# text; never a house number (an address-like label is dropped).
_LABEL_HASH = re.compile(r"^#\s*(\d+[A-Za-z]?)\b")
_LABEL_DASH = re.compile(r"\s+-\s+(.+?)\s*-?\s*$")
_LABEL_ADDRESSY = re.compile(r"\d+[A-Za-z]?\s+[A-Za-z]|\d{2,}|\d+/\d+")
_SD_MEDIUM = re.compile(r"\s*\((groundwater|drinking_water|soil)\)\s*$", re.I)
_SD_DEPTH = re.compile(r"\s*[\[\(][\d.\-']*[\]\)]?\s*$")
_SD_WELL_ID = re.compile(r"^(VDT|MW|SB|GW|EB|FRB)\b", re.I)
_SD_CODE = re.compile(r"^[^-_]*?[A-Za-z'][^-_]*[-_](.+)$")
SAMPLE_POINT_NAMES = {"INF": "Before treatment", "EFF": "After treatment"}


# A MassDEP code that is only a number ("Sample 2", likely a sampling round) says
# nothing, so it is hidden (operator 2026-12-03). A named well ("Well 1") stays.
_LABEL_ONLY_NUMBER = re.compile(r"^Sample\s+\d+$")


def _safe_label(label: Optional[str]) -> Optional[str]:
    label = " ".join((label or "").split()).strip(" -_")
    if not label or _LABEL_ADDRESSY.search(label) or _LABEL_ONLY_NUMBER.match(label):
        return None
    return label


def well_label(raw: Optional[str], source: str) -> Optional[str]:
    """F-7: "#3 32 Squam Road" -> "Well #3"; "Fulling Mill Road (Garage Well)" -> "Garage Well";
    MassDEP "4 TOMS WAY-C-3 (drinking_water)" -> "Sample C-3", "..._INF" -> "Before treatment".
    None when the report names no well or sample point."""
    if not raw:
        return None
    s = " ".join(raw.split())
    if source == "massdep":
        s = _SD_DEPTH.sub("", _SD_MEDIUM.sub("", s)).strip()
        if "," in s:
            return None  # a plain address
        if _SD_WELL_ID.match(s):
            return _safe_label(f"Sample {s.upper()}") if not _LABEL_ADDRESSY.search(s) else None
        s = _LEADING_FRACTION.sub("", _HOUSE_NUMBER.sub("", s))
        m = _SD_CODE.match(s)
        if not m:
            return None
        code = m.group(1).replace("_", "-").upper()
        if code in SAMPLE_POINT_NAMES:
            return SAMPLE_POINT_NAMES[code]
        return _safe_label(f"Sample {code}")
    m = _LABEL_HASH.match(s)
    if m:
        return f"Well #{m.group(1)}"
    m = _TRAILING_PAREN.search(s)
    if m:
        inner = m.group(1).strip()[1:-1].strip()
        if len(inner) <= 2:
            return _safe_label(f"Well {inner}")
        return _safe_label(inner[:1].upper() + inner[1:])
    m = _LABEL_DASH.search(s)
    if m:
        inner = m.group(1)
        return _safe_label(inner[:1].upper() + inner[1:])
    return None
