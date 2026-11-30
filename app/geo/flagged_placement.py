"""D-11: decide what to do with a MassDEP row flagged for geocode review.

Flagged rows (geocode_review_needed) sit at a stand-in point and are not public.
Rules, approved by the operator 2026-11-30:
  - A field reagent blank (FRB...) is a QC sample, not a well: hide it.
  - A drinking-water sample at a house address on a street in the parcel layer:
      * street entirely in one neighborhood -> street-level point: the parcel
        nearest the middle of that street's parcels;
      * street crossing a neighborhood line -> never the midpoint (it could
        alert the wrong neighborhood); use a house-level point from the address
        lookup or by hand, checked against the street, else list it.
  - Anything else (groundwater well IDs, unknown streets, no house number):
    list it for the operator; nothing is written.

Pure functions: the parcel data and the neighborhood lookup are passed in, so
the offline test needs no data files. The public street name is unchanged:
the map shows normalize_street_name(_clean_sd_street_name(sample_location)),
which drops the house number.
"""

import math
import re
from dataclasses import dataclass, field
from typing import Callable, Optional

from app.config import (
    GEOCODE_STAND_IN_POINT,
    GEOCODE_STAND_IN_RADIUS_M,
    HOUSE_POINT_MAX_DISTANCE_M,
    STREET_TYPE_WORDS,
)

PLACE_STREET = "place_street"
PLACE_HOUSE = "place_house"
HIDE = "hide"
LIST = "list"

_MEDIUM_SUFFIX = re.compile(r"\s*\((groundwater|drinking_water|soil)\)\s*$", re.I)
# "12 TOM'S WAY_C_2" -> ("12", "TOM'S WAY"); the street stops at the first - or _
_HOUSE_ADDRESS = re.compile(r"^(\d+[A-Z]?)\s+([A-Z][A-Z' .]*?)\s*(?:[-_].*)?$", re.I)


@dataclass
class Decision:
    action: str
    reason: str
    house: Optional[str] = None
    street: Optional[str] = None          # parcel-layer spelling, e.g. "Toms Way"
    lat: Optional[float] = None
    lng: Optional[float] = None
    neighborhood: Optional[str] = None
    street_hoods: list = field(default_factory=list)


def street_key(name: str) -> str:
    """Compare street names ignoring case, apostrophes and spacing."""
    return re.sub(r"\s+", " ", name.replace("'", "").replace("’", "")).strip().upper()


def find_street(written: str, streets: dict):
    """(entry, None) for the parcel-layer street a written name means, else (None, why).

    An exact match first; otherwise a bare name ("SEIKINNOW") matches "<name> <type
    word>" (Seikinnow Place) only when exactly one street fits (D-12).
    """
    key = street_key(written)
    if key in streets:
        return streets[key], None
    types = {w.upper() for w in STREET_TYPE_WORDS}
    fits = [k for k in streets if k.startswith(key + " ") and k[len(key) + 1:] in types]
    if len(fits) == 1:
        return streets[fits[0]], None
    if fits:
        return None, f"street {written!r} could be {' or '.join(sorted(streets[k][0] for k in fits))}"
    return None, f"street {written!r} is not in the parcel layer"


def is_field_blank(sample_location: str) -> bool:
    return bool(re.match(r"^FRB[\s_-]", _MEDIUM_SUFFIX.sub("", sample_location or "").strip(), re.I))


def parse_house_address(sample_location: str) -> Optional[tuple]:
    """(house number, street as written) for a house address, else None."""
    s = _MEDIUM_SUFFIX.sub("", sample_location or "").strip()
    m = _HOUSE_ADDRESS.match(s)
    if not m:
        return None
    return m.group(1).upper(), m.group(2).strip()


def distance_m(a: tuple, b: tuple) -> float:
    """Metres between two (lat, lng) points (equirectangular; fine at island scale)."""
    lat = math.radians((a[0] + b[0]) / 2)
    dx = math.radians(b[1] - a[1]) * math.cos(lat)
    dy = math.radians(b[0] - a[0])
    return 6371000.0 * math.hypot(dx, dy)


def at_stand_in(point: tuple) -> bool:
    return distance_m(point, GEOCODE_STAND_IN_POINT) <= GEOCODE_STAND_IN_RADIUS_M


def street_midpoint(points: list) -> tuple:
    """The parcel centroid nearest the mean of the street's parcel centroids."""
    mean = (sum(p[0] for p in points) / len(points), sum(p[1] for p in points) / len(points))
    return min(points, key=lambda p: distance_m(p, mean))


def check_house_point(point: tuple, street_points: list, street_hoods: set,
                      hood_fn: Callable) -> Optional[str]:
    """Why a house-level point is unsafe, or None when it is fine."""
    if at_stand_in(point):
        return "at the stand-in point"
    hood = hood_fn(*point)
    if hood not in street_hoods:
        return f"neighborhood {hood} is not one the street runs through ({', '.join(sorted(street_hoods))})"
    nearest = min(distance_m(point, p) for p in street_points)
    if nearest > HOUSE_POINT_MAX_DISTANCE_M:
        return f"{nearest:.0f} m from the nearest parcel on the street (limit {HOUSE_POINT_MAX_DISTANCE_M:.0f} m)"
    return None


def decide(sample_location: str, medium: str, streets: dict, hood_fn: Callable,
           house_points: Optional[dict] = None) -> Decision:
    """What to do with one flagged row.

    streets: {street_key: (display name, [(lat, lng), ...parcel centroids])}
    hood_fn: (lat, lng) -> neighborhood name
    house_points: {"<house> <display street>": (lat, lng)} from the address
        lookup or by hand; only used for streets that cross a neighborhood line.
    """
    if is_field_blank(sample_location):
        return Decision(HIDE, "field reagent blank (QC sample, not a well)")
    if medium != "drinking_water":
        return Decision(LIST, f"{medium} sample: not a house address rule; needs the PDF's site map")
    parsed = parse_house_address(sample_location)
    if not parsed:
        return Decision(LIST, "no house number and street in the location text")
    house, written = parsed
    entry, why = find_street(written, streets)
    if not entry:
        return Decision(LIST, why, house=house)
    display, points = entry
    if not points:
        return Decision(LIST, f"no parcels on {display}", house=house, street=display)
    hoods = {hood_fn(*p) for p in points}
    if len(hoods) == 1:
        lat, lng = street_midpoint(points)
        if at_stand_in((lat, lng)):
            return Decision(LIST, "street midpoint is at the stand-in point", house=house, street=display)
        return Decision(PLACE_STREET, f"{display} lies entirely in {next(iter(hoods))}",
                        house=house, street=display, lat=lat, lng=lng,
                        neighborhood=next(iter(hoods)), street_hoods=sorted(hoods))
    key = f"{house} {display}"
    point = (house_points or {}).get(key)
    if point is None:
        return Decision(LIST, f"{display} crosses a neighborhood line; no house-level point for {key!r}",
                        house=house, street=display, street_hoods=sorted(hoods))
    problem = check_house_point(tuple(point), points, hoods, hood_fn)
    if problem:
        return Decision(LIST, f"house-level point refused: {problem}",
                        house=house, street=display, street_hoods=sorted(hoods))
    return Decision(PLACE_HOUSE, f"{display} crosses a neighborhood line; house-level point checked",
                    house=house, street=display, lat=float(point[0]), lng=float(point[1]),
                    neighborhood=hood_fn(*point), street_hoods=sorted(hoods))
