"""D-11: one test for "is this point on Nantucket?".

The box is GEOCODE_LAT_RANGE / GEOCODE_LNG_RANGE (app/config.py): Nantucket,
Tuckernuck and Muskeget with a margin, from Madaket and the western islands to
Siasconset at the east end and Great Point to the north. Used by the MassDEP
address lookup and the map search; the /admin geocode form uses the same ranges.
"""

from app.config import GEOCODE_LAT_RANGE, GEOCODE_LNG_RANGE


def on_nantucket(lat: float, lng: float) -> bool:
    return (GEOCODE_LAT_RANGE[0] <= lat <= GEOCODE_LAT_RANGE[1]
            and GEOCODE_LNG_RANGE[0] <= lng <= GEOCODE_LNG_RANGE[1])


def nominatim_viewbox() -> str:
    """The same box as Nominatim's viewbox: "west,south,east,north"."""
    return f"{GEOCODE_LNG_RANGE[0]},{GEOCODE_LAT_RANGE[0]},{GEOCODE_LNG_RANGE[1]},{GEOCODE_LAT_RANGE[1]}"
