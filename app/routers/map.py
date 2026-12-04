"""Map and landing page routes."""

import logging
import time
import urllib.parse

import httpx
from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from app import analytics, environment
from app.config import (
    ABOVE_LIMIT_LABEL,
    FEEDBACK_BANNER_LEAD,
    FEEDBACK_BANNER_LINK,
    FEEDBACK_PATH,
    HOME_MAP_BOUNDS,
    HOME_MAP_CLUSTER_RADIUS_PX,
    HOME_MAP_PADDING_PX,
    NEIGHBORHOOD_VIEW_ZOOM,
    PRIVACY_PATH,
    REPORT_LINK_NOTE,
    SEARCH_HANDOFF_KEY,
    SEARCH_HANDOFF_MAX_AGE_MS,
    STATUS_COLORS,
    PFAS_INFO_PATH,
    TERMS_PATH,
    settings,
)
from app.geo.island import nominatim_viewbox
from app.geo.neighborhood import lookup_neighborhood, neighborhood_view
from app.geo.street_names import apply_search_corrections
from app.routers.admin import _is_authenticated

logger = logging.getLogger(__name__)

router = APIRouter(tags=["pages"])
templates = Jinja2Templates(directory="app/templates")
templates.env.globals["above_limit_label"] = ABOVE_LIMIT_LABEL
templates.env.globals["privacy_path"] = PRIVACY_PATH
templates.env.globals["terms_path"] = TERMS_PATH
templates.env.globals["pfas_info_path"] = PFAS_INFO_PATH
templates.env.globals["feedback_path"] = FEEDBACK_PATH
templates.env.globals["feedback_banner_lead"] = FEEDBACK_BANNER_LEAD
templates.env.globals["feedback_banner_link"] = FEEDBACK_BANNER_LINK
analytics.register(templates)
environment.register(templates)
templates.env.globals["search_handoff_key"] = SEARCH_HANDOFF_KEY
templates.env.globals["search_handoff_max_age_ms"] = SEARCH_HANDOFF_MAX_AGE_MS
templates.env.globals["report_link_note"] = REPORT_LINK_NOTE

# Search only inside the island box (D-11: the old box stopped at 41.34 and
# left out Wauwinet and Great Point).
_NANTUCKET_VIEWBOX = nominatim_viewbox()


def _nominatim_search(address: str) -> list:
    """Call Nominatim search API with retry on 429."""
    resp = httpx.get(
        "https://nominatim.openstreetmap.org/search",
        params={
            "q": address,
            "format": "json",
            "limit": 1,
            "viewbox": _NANTUCKET_VIEWBOX,
            "bounded": 1,
        },
        headers={"User-Agent": "ACKuifer/1.0 (ackuifer.org)"},
        timeout=10.0,
    )
    if resp.status_code == 429:
        logger.warning("Nominatim rate limited (429), retrying in 60s")
        time.sleep(60)
        resp = httpx.get(
            "https://nominatim.openstreetmap.org/search",
            params={
                "q": address,
                "format": "json",
                "limit": 1,
                "viewbox": _NANTUCKET_VIEWBOX,
                "bounded": 1,
            },
            headers={"User-Agent": "ACKuifer/1.0 (ackuifer.org)"},
            timeout=10.0,
        )
    resp.raise_for_status()
    return resp.json()


@router.get("/", response_class=HTMLResponse)
def index(request: Request):
    return templates.TemplateResponse("index.html", {
        "request": request,
        "mapbox_token": settings.mapbox_public_token,
        "home_map": {
            "bounds": HOME_MAP_BOUNDS,
            "padding": HOME_MAP_PADDING_PX,
            "cluster_radius": HOME_MAP_CLUSTER_RADIUS_PX,
            "colors": list(STATUS_COLORS.values()),
            "statuses": list(STATUS_COLORS.keys()),
        },
    })


def _map_url(neighborhood: str = "") -> str:
    """The shareable URL for a map view: the neighborhood only, never an address."""
    if neighborhood and neighborhood_view(neighborhood):
        return "/map?" + urllib.parse.urlencode({"neighborhood": neighborhood})
    return "/map"


def _render_map(request: Request, neighborhood: str = "", debug: int = 0):
    is_admin = _is_authenticated(request)
    return templates.TemplateResponse("map.html", {
        "request": request,
        "mapbox_token": settings.mapbox_public_token,
        "hood_view": neighborhood_view(neighborhood) if neighborhood else None,
        "hood_zoom": NEIGHBORHOOD_VIEW_ZOOM,
        "debug_mode": (debug == 1) and is_admin,
        "is_admin": is_admin,
    })


def _handoff(request: Request, address: str, search=None, error: str = ""):
    """Hand a search result to the map without putting it in a URL (F-3).

    The response is a tiny page that stores the result in this tab's sessionStorage
    (never sent to the server) and replaces itself with GET /map?neighborhood=<name>.
    So no history entry is a form post: reload/Back never re-send the form (Safari
    re-posts even after history.replaceState), and the address never enters a URL.
    """
    resp = templates.TemplateResponse("search_handoff.html", {
        "request": request,
        "handoff": {"search": search, "address": address, "error": error},
        "map_url": _map_url(search["neighborhood"] if search else ""),
    })
    resp.headers["Cache-Control"] = "no-store"
    return resp


@router.post("/search", response_class=HTMLResponse)
def search(request: Request, address: str = Form(...)):
    """Geocode address via Nominatim, resolve neighborhood, hand it to the map.

    F-3 privacy: the typed address and its coordinates never go into a URL (so not
    into the address bar, browser history or request logs) and are never logged.
    """
    address = address.strip()
    if not address:
        return RedirectResponse(url="/map", status_code=303)

    # D-3: spell out streets the geocoder only knows by their full name ("5th Way").
    address = apply_search_corrections(address)

    # Append "Nantucket, MA" if not already present
    addr_lower = address.lower()
    if "nantucket" not in addr_lower:
        address = f"{address}, Nantucket, MA"

    try:
        results = _nominatim_search(address)
    except Exception as e:
        # Type only: httpx error messages contain the request URL, which holds the address.
        logger.error("Nominatim geocode failed (%s)", type(e).__name__)
        return _handoff(request, address, error=(
            "Address search is temporarily unavailable — please try again in a few minutes."))

    if not results:
        logger.info("No geocode results for a map search")
        return _handoff(request, address, error=(
            f"No results found for \"{address}\". Try a street address like \"10 Surfside Road\"."))

    lat = float(results[0]["lat"])
    lng = float(results[0]["lon"])
    neighborhood = lookup_neighborhood(lat, lng)
    return _handoff(request, address, search={"lat": lat, "lng": lng, "neighborhood": neighborhood})


@router.get("/search")
def search_get():
    """A bookmarked /search has no address: go to the plain map."""
    return RedirectResponse(url="/map", status_code=303)


@router.post("/map")
def map_post(request: Request):
    """A browser re-sending an old form to /map gets the map, not a 405 error."""
    url = "/map" + (f"?{request.url.query}" if request.url.query else "")
    return RedirectResponse(url=url, status_code=303)


@router.get("/map", response_class=HTMLResponse)
def map_page(request: Request, neighborhood: str = "", debug: int = 0):
    # F-3: a shared link carries only the neighborhood; unknown names show the plain map.
    return _render_map(request, neighborhood=neighborhood, debug=debug)
