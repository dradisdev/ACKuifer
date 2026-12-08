"""Application configuration — all named constants and env var loading."""

import logging
from datetime import date
from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database
    database_url: str

    # Security. No usable default (S-1): on Railway, a service that needs one of
    # these refuses to start when it's unset or a placeholder (app/secret_guard.py).
    admin_password: str = ""
    secret_key: str = ""

    # Email (Resend)
    resend_api_key: str = ""
    email_from: str = "alerts@ackuifer.org"

    # SMS (Twilio)
    twilio_account_sid: str = ""
    twilio_auth_token: str = ""
    twilio_from_number: str = ""

    # Base URL for links in emails (no trailing slash)
    base_url: str = "http://localhost:8080"

    # F-9: search engines are told not to index the site (X-Robots-Tag) until this is
    # set to true on production web at launch. Default off: a forgotten variable keeps
    # the site hidden. Staging ignores it and is never indexed.
    allow_search_indexing: bool = False

    # Mapbox
    mapbox_public_token: str = ""

    # Operator
    operator_email: str = ""
    deadmans_window_days: int = 20
    # Master switch for dead man's switch alerting. Default True (fail-safe: a
    # forgotten env var still alerts). Set DEADMANS_ALERTING_ENABLED=false per
    # environment (e.g. staging, whose scrape cron is off) to silence alerts
    # there without a code change.
    deadmans_alerting_enabled: bool = True
    # Coverage guard (D-2). A full run is suspect if it took under this share
    # of the median duration of the successful runs before it.
    deadmans_short_run_ratio: float = 0.5
    deadmans_duration_baseline_runs: int = 5
    # Sources whose run time is steady enough for the duration check.
    deadmans_duration_check_sources: tuple[str, ...] = ("laserfiche",)

    # Scraper schedules (UTC). laserfiche_cron_schedule must match the
    # production laserfiche-cron schedule in the Railway dashboard: the N-11
    # start guard only lets a crawl run within the window after these times.
    laserfiche_cron_schedule: str = "0 8 1,15 * *"
    laserfiche_schedule_window_minutes: int = 60
    # N-11: LASERFICHE_FORCE_RUN=1 runs a full crawl on start, whatever the time
    # (e.g. a staging crawl). Remove it afterwards, or every deploy will crawl.
    laserfiche_force_run: bool = False
    # D-5 (operator 2026-11-18): MassDEP runs DAILY by design. A run takes
    # ~10s, and daily picks up new DEP filings sooner. Railway reads the
    # schedule from cronSchedule in railway.massdep.toml; keep the two equal.
    # Unlike Laserfiche there is no start guard: a deploy start also runs it.
    massdep_cron_schedule: str = "0 9 * * *"
    # D-5: the EEA document list is paged (50 per page; 40 items on
    # 2026-11-18). The scraper clicks "Next" until it is disabled. A run that
    # can't finish paging is recorded "degraded" so the dead man's switch alerts.
    massdep_max_pages: int = 20
    # Longest wait for the list to change after clicking "Next".
    massdep_page_change_timeout_ms: int = 10000
    massdep_page_poll_ms: int = 250

    # Laserfiche portal constants
    laserfiche_base_url: str = "https://portal.laserfiche.com"
    laserfiche_repo_id: str = "r-ec7bdbfe"
    laserfiche_root_folder_id: str = "145009"

    # Laserfiche crawler behaviour (D-1). The folder list is a virtual scroller
    # that only renders rows on screen, so the crawler scrolls it to the bottom.
    # The tall viewport is a second line of defence: more rows render per screen.
    laserfiche_viewport_width: int = 1280
    laserfiche_viewport_height: int = 4000
    # Hard cap on scroll passes per folder. Map 66 (477 entries) needs ~40 at 720px.
    laserfiche_max_scroll_passes: int = 600
    # Stop once at the bottom and this many passes in a row found no new links.
    laserfiche_stale_scroll_passes: int = 2
    laserfiche_scroll_settle_ms: int = 300
    # Longest wait for the list to redraw after a scroll (normally two frames).
    laserfiche_scroll_redraw_timeout_ms: int = 500
    # Extra attempts after a folder load fails or times out.
    laserfiche_nav_retries: int = 2
    # Pause before every folder load, to stay under the portal's rate limit
    # (Cloudflare bot check, first hit 2026-11-10). Each 1000 ms adds roughly
    # 7 hours to a full run (~26k folder loads), so keep it small.
    laserfiche_folder_delay_ms: int = 500
    # Wait after a bot-check page before retrying the same folder.
    laserfiche_block_backoff_seconds: int = 120
    # Stop the run (status "error") after this many folders in a row stay blocked.
    laserfiche_max_consecutive_blocks: int = 3
    # Folder names listed in a degraded run's error message (the rest are counted).
    laserfiche_degraded_folder_names_max: int = 50
    # D-10: report reading. Every page the viewer shows is read; a longer report,
    # or one whose pages can't all be read, is held for hand entry.
    laserfiche_report_max_pages: int = 60
    laserfiche_report_page_wait_ms: int = 1500
    # D-13 backstop: a report that takes longer is held for hand entry.
    # Browser steps: the longest normal read is ~60 pages x 1.5 s plus loads.
    laserfiche_report_time_limit_s: int = 300
    # Pure-Python text parsing normally takes milliseconds.
    laserfiche_report_parse_time_limit_s: int = 30
    # D-13: how reports are found. "search" (default) asks the portal's own search
    # service for every document under Property Files whose name contains "PFAS",
    # whatever folder it is filed in. "folders" is the old walk
    # (Map / parcel / Well / Reports / year), kept as a fallback.
    laserfiche_discovery: str = "search"
    # Results per search-service request, and the pause before each service call.
    laserfiche_search_page_size: int = 100
    laserfiche_search_delay_ms: int = 1000
    # Reports already in seen_documents that may drop out of the search (removed
    # from the portal, e.g. 303114) before the run is marked degraded.
    laserfiche_search_known_missing_max: int = 5
    # CATCHUP_RUN=1 starts a full crawl on deploy, outside the schedule (N-11), and
    # records the run as a catch-up. It does not label results (see
    # OLDER_REPORT_MIN_AGE_DAYS).
    catchup_run: bool = False


# --- DB identity guard (--expect-env) ---
# Public host of each environment's Postgres (Railway TCP proxy), the host the
# connection actually used. Guarded scripts (app/db_identity.py) refuse to run
# unless it matches the environment named with --expect-env. Unlike the server
# address, the host survives a Postgres restart (S-3b). It changes only if the
# TCP proxy is removed or regenerated in Railway; update here if it does.
# Connections over Railway's private network use another host, so they refuse.
DB_ENV_FINGERPRINTS: dict = {
    "staging": "zephyr.proxy.rlwy.net",
    "prod": "caboose.proxy.rlwy.net",
}
DB_IDENTITY_NAME: str = "railway"
# Sanity range for pfas_results, not the identity check: it only catches an empty
# or freshly restored database. Kept wide so catch-up growth never trips it.
DB_ENV_ROW_RANGES: dict = {
    "staging": (300, 10000),
    "prod": (300, 10000),
}

# --- S-1: fail closed on missing secrets ---
# Values that count as unset for ADMIN_PASSWORD / SECRET_KEY (compared after
# stripping whitespace, case-insensitive): empty, the old default, and the
# .env.example placeholders.
PLACEHOLDER_SECRET_VALUES: tuple = (
    "",
    "changeme",
    "your_admin_password_here",
    "your_secret_key_here",
)
# Railway sets this on every service; when present the guard enforces (refuses
# to start), otherwise (local development) it only warns.
SECRET_GUARD_ENFORCE_ENV_VAR: str = "RAILWAY_ENVIRONMENT_NAME"
# Settings each service must have. web checks admin logins and link tokens; the
# scraper crons sign digest manage/unsubscribe links; healthcheck-cron reads neither.
SECRET_GUARD_REQUIRED: dict = {
    "web": ("admin_password", "secret_key"),
    "laserfiche-cron": ("secret_key",),
    "massdep-cron": ("secret_key",),
    "healthcheck-cron": (),
}

# D-8: two PFAS values (ppt) count as equal in the seeded-row re-parse check when
# they differ by no more than this (stored Numeric vs parsed float rounding).
REPARSE_MATCH_TOLERANCE_PPT: float = 0.005

# --- Named constants (regulatory / business logic) ---

# Scrape run statuses whose parsed results are valid to notify subscribers about.
# "degraded" missed some folders and "partial" covered one map, but what they
# parsed is real.
NOTIFIABLE_RUN_STATUSES: tuple = ("success", "degraded", "partial")

# D-13: search-based discovery of Laserfiche reports.
# Names searched for (Laserfiche wildcard syntax), under the Property Files folder.
LASERFICHE_SEARCH_NAMES: tuple = ("*PFAS*",)
# Portal path of the Property Files folder (settings.laserfiche_root_folder_id).
LASERFICHE_PROPERTY_FILES_PATH: str = r"\Department Archive\Health\Property Files"
# A PFAS-named document is read unless its name holds one of these words
# (letters, enforcement notices, chain-of-custody forms: not results).
# Checked 2026-12-02 on all 653 portal names: excludes 3 letters and 2 custody forms.
LASERFICHE_EXCLUDED_NAME_WORDS: tuple = ("LETTER", "ENFORCEMENT", "CUSTODY")
# The folder walk (fallback) only reads documents named like this.
LASERFICHE_FOLDER_WALK_PREFIXES: tuple = ("PFAS_SAMPLING", "PFAS_AND_WELL_SAMPLING")

# Massachusetts PFAS6 maximum contaminant level (ppt)
MCL: float = 20.0

# Plain-language label for a result above the MCL (map popups, results table, emails).
ABOVE_LIMIT_LABEL: str = "Above state limit"

# A sample date outside these bounds is a typo (a report named ..._30360714 for
# 2026-07-14): the crawler holds the report for hand entry instead of publishing it.
# Nantucket well testing predates the 2020 PFAS6 MCL, so the cutoff is 2010
# (operator 2026-12-03); the earliest stored sample is 2023-08-15.
EARLIEST_PLAUSIBLE_SAMPLE_DATE: date = date(2010, 1, 1)


def sample_date_problem(sampled: Optional[date], today: Optional[date] = None) -> Optional[str]:
    """Why a sample date can't be right, or None. A missing date is not a problem here."""
    if sampled is None:
        return None
    today = today or date.today()
    if sampled > today:
        return f"sample date {sampled.isoformat()} is in the future"
    if sampled < EARLIEST_PLAUSIBLE_SAMPLE_DATE:
        return f"sample date {sampled.isoformat()} is implausibly old"
    return None


# 80% of MCL; triggers standalone SMS alert
SMS_THRESHOLD: float = 16.0

# --- All 18 PFAS compounds (from prototype) ---
# (short_name, long_name, in_pfas6)
PFAS_COMPOUNDS = [
    ("PFOS", "PERFLUOROOCTANESULFONIC ACID", True),
    ("PFOA", "PERFLUOROOCTANOIC ACID", True),
    ("PFHxS", "PERFLUOROHEXANESULFONIC ACID", True),
    ("PFNA", "PERFLUORONONANOIC ACID", True),
    ("PFHpA", "PERFLUOROHEPTANOIC ACID", True),
    ("PFDA", "PERFLUORODECANOIC ACID", True),
    ("PFBS", "PERFLUOROBUTANESULFONIC ACID", False),
    ("PFDoA", "PERFLUORODODECANOIC ACID", False),
    ("PFHxA", "PERFLUOROHEXANOIC ACID", False),
    ("PFTA", "PERFLUOROTETRADECANOIC ACID", False),
    ("PFTrDA", "PERFLUOROTRIDECANOIC ACID", False),
    ("PFUnA", "PERFLUOROUNDECANOIC ACID", False),
    ("NEtFOSAA", "N-ETHYL PERFLUOROOCTANESULFONAMIDOACETIC ACID", False),
    ("NMeFOSAA", "N-METHYL PERFLUOROOCTANESULFONAMIDOACETIC ACID", False),
    ("11Cl-PF3OUdS", "11-CHLOROEICOSAFLUORO-3-OXAUNDECANE-1-SULFONIC ACID", False),
    ("9Cl-PF3ONS", "9-CHLOROHEXADECAFLUORO-3-OXANONE-1-SULFONIC ACID", False),
    ("ADONA", "4,8-DIOXA-3H-PERFLUORONONANOIC ACID", False),
    ("HFPO-DA", "HEXAFLUOROPROPYLENE OXIDE DIMER ACID", False),
]

# Lab minimum reporting limit (ppt). Smaller results are J-flagged estimates.
PFAS_REPORTING_LIMIT: float = 2.0

# D-11: placing MassDEP rows flagged for geocode review (app/geo/flagged_placement.py).
# The stand-in point every unplaced row sits at (centroid_fallback); a placement
# within GEOCODE_STAND_IN_RADIUS_M of it is refused.
GEOCODE_STAND_IN_POINT: tuple = (41.2675, -70.0878)
GEOCODE_STAND_IN_RADIUS_M: float = 25.0
# A house-level point (address lookup or by hand) must lie within this distance of
# a parcel on its own street, and in a neighborhood that street runs through.
HOUSE_POINT_MAX_DISTANCE_M: float = 150.0
# D-12: a lab writes a bare street name ("18 SEIKINNOW"); it matches a parcel-layer
# street only as "<name> <one of these words>" and only when exactly one street fits
# ("Bayberry" could be Bayberry Court or Bayberry Lane: listed, never guessed).
STREET_TYPE_WORDS: tuple = ("Road", "Avenue", "Lane", "Drive", "Street", "Court", "Circle", "Place",
                            "Terrace", "Boulevard", "Highway", "Way", "Path", "Trail")

# D-10: seen_documents.parse_status for a report held for hand entry in /admin,
# and for one the operator dismissed as having nothing to publish.
PARSE_STATUS_HELD: str = "held"
PARSE_STATUS_DISMISSED: str = "dismissed"

# MassDEP Imminent Hazard threshold; triggers HAZARD status
IH_THRESHOLD: float = 90.0

# Months of inactivity before re-confirmation email
INACTIVITY_MONTHS: int = 12

# Days to retain record after unsubscribe before deletion
RETENTION_DAYS_AFTER_UNSUBSCRIBE: int = 30

# F-3: privacy page. Linked from every public page footer and every email footer.
PRIVACY_PATH: str = "/privacy"
# The public contact route is the feedback form (F-1): the hello@ address is no longer
# shown on any page, so bots can't harvest it. Its Squarespace forwarding stays as is.
# Shown on the privacy page; change it whenever the page text changes.
PRIVACY_LAST_UPDATED: str = "December 4, 2026"

# F-2: Terms of Use page. Linked next to Privacy on every public page and email footer.
TERMS_PATH: str = "/terms"
# F-8: the About PFAS page (linked from the homepage legend and the map top bar).
PFAS_INFO_PATH: str = "/pfas-info"
# Shown on the terms page; change it whenever the page text changes.
TERMS_LAST_UPDATED: str = "December 4, 2026"
# Anchor of the terms page's "About the data on ACKuifer" section.
TERMS_ABOUT_DATA_ID: str = "about-the-data"
# F-2: shown under report links (map popups and the results table).
REPORT_LINK_NOTE: str = "Public record. Please respect owners' privacy."
# F-2: /api/results drops these: they identify a property, and the map doesn't use them.
FEED_PRIVATE_FIELDS: tuple = ("map_number", "parcel_number")

# F-8: "Helpful resources" on the About PFAS page (/pfas-info), operator-approved
# 2026-12-03. Each opens in a new tab. Links checked live 2026-12-03.
ABOUT_PFAS_RESOURCES: tuple = (
    {"label": "Town of Nantucket PFAS page",
     "note": "Updates, testing guidelines and Town project reports",
     "url": "https://www.nantucket-ma.gov/1574/PFAS"},
    {"label": "PFAS in Drinking Water: Home Filtration Information",
     "note": "Town of Nantucket",
     "url": "https://www.nantucket-ma.gov/3827/PFAS-in-Drinking-Water-Home-Filtration"},
    {"label": "Well Testing & Sampling",
     "note": "Town of Nantucket: requirements, including testing before a property sale",
     "url": "https://www.nantucket-ma.gov/3079/Well-Testing-Sampling"},
    {"label": "ACK-PFAS.com",
     "note": "Nantucket Memorial Airport",
     "url": "https://www.ack-pfas.com/"},
    {"label": "PFAS in Private Well Drinking Water FAQ",
     "note": "MassDEP",
     "url": "https://www.mass.gov/info-details/pfas-in-private-well-drinking-water-supplies-faq"},
)

# F-2: homepage mini-map. Frames the whole island, Smith Point to Great Point and Sconset.
HOME_MAP_BOUNDS: list = [[-70.245, 41.235], [-69.955, 41.392]]
HOME_MAP_PADDING_PX: int = 10
# Results closer than this (screen pixels) join one donut cluster at island scale.
HOME_MAP_CLUSTER_RADIUS_PX: int = 36
# Status colours, in the order donut rings draw them (same colours as the map).
STATUS_COLORS: dict = {
    "NON-DETECT": "#38a169",
    "DETECT": "#ECC94B",
    "HIGH-DETECT": "#dd6b20",
    "HAZARD": "#e53e3e",
}

# F-3: /map?neighborhood=X zoom for neighborhoods stored as a single point
# (outline neighborhoods fit their outline instead). Matches the map's
# "searched spot with no nearby results" zoom.
NEIGHBORHOOD_VIEW_ZOOM: int = 13
# F-3: sessionStorage key that carries a map search from POST /search to the map
# page (this tab only; read and removed on the next map load). A handoff older
# than SEARCH_HANDOFF_MAX_AGE_MS is ignored.
SEARCH_HANDOFF_KEY: str = "ackuifer_search_handoff"
SEARCH_HANDOFF_MAX_AGE_MS: int = 30000

# A-1: Plausible analytics (no cookies, no personal data). The script URL is
# public (it is in every page) and fixes the site it reports to: ackuifer.org,
# whatever hostname serves the page (so www counts too).
PLAUSIBLE_SCRIPT_URL: str = "https://plausible.io/js/pa-eTJy6j8zusgKo_KEKoIxn.js"
# Pages load analytics only in this Railway environment (never staging or local).
RAILWAY_ENVIRONMENT_ENV_VAR: str = "RAILWAY_ENVIRONMENT_NAME"
PLAUSIBLE_ENVIRONMENT_NAME: str = "production"
# Every page title gets this suffix only in the staging Railway environment.
STAGING_ENVIRONMENT_NAME: str = "staging"
STAGING_TITLE_SUFFIX: str = "-staging"
# F-9: sent as X-Robots-Tag on every response unless search indexing is allowed
# (settings.allow_search_indexing, never on staging).
NOINDEX_HEADER_VALUE: str = "noindex, nofollow"
# F-9: robots.txt allows crawling, so crawlers can fetch pages and see the noindex
# header (a Disallow would hide it and keep already-indexed pages in results).
ROBOTS_TXT_PATH: str = "/robots.txt"
ROBOTS_TXT: str = "User-agent: *\nAllow: /\n"
# Custom event names. Each must match a goal in the Plausible dashboard exactly.
ANALYTICS_EVENTS: dict = {
    "signup_submit": "Signup Submit",
    "signup_confirmed": "Signup Confirmed",
    "unsubscribe": "Unsubscribe",
    "not_found": "404",
    "report_laserfiche": "Report Click: Board of Health",
    "report_massdep": "Report Click: MassDEP",
    "feedback_submit": "Feedback Submit",
}
# Virtual page views (/search/<neighborhood>, /report/<neighborhood>): they show
# in Top Pages on the Starter plan. Never an address or a street.
ANALYTICS_SEARCH_PREFIX: str = "/search/"
ANALYTICS_REPORT_PREFIX: str = "/report/"
# Query parameters left on URLs sent to Plausible; everything else (tokens,
# neighborhood) is removed first.
ANALYTICS_KEPT_QUERY_PARAMS: tuple = (
    "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "ref", "source",
)
# First path segments whose next segment is a subscriber's token: cut off.
ANALYTICS_TOKEN_PATHS: tuple = ("confirm", "manage", "unsubscribe")
# Any other path segment this long is treated as a token too (mistyped links).
ANALYTICS_MAX_PATH_SEGMENT: int = 32
# Tags on digest email links to our own site (never on report links).
DIGEST_UTM_PARAMS: dict = {"utm_source": "digest", "utm_medium": "email"}

# A-1: "page not found" stays plain JSON under these paths (no page, no analytics).
NOT_FOUND_PLAIN_PREFIXES: tuple = ("/api", "/static", "/admin")

# Days within which same-street results are treated as retests in digest
RETEST_WINDOW_DAYS: int = 60

# Admin PFAS6 discrepancy review: flag records where
# abs(stored pfas6_sum - raw sum of the six components) exceeds this (ppt).
# 0.05 suppresses floating-point dust and trivial rounding; certified-total
# vs raw-sum gaps above this are listed for review against the source PDF.
DISCREPANCY_TOLERANCE_PPT: float = 0.05

# F-6: a discrepancy the operator checked against the PDF and accepted as is.
# Stored in site_config as <prefix><record id> = "<stored total>|<component sum>",
# so the record comes back to the queue if either value changes. Not editable
# through the content form (see monitoring.health.is_reserved_config_key).
DISCREPANCY_ACCEPTED_KEY_PREFIX: str = "discrepancy_accepted_"

# F-6: a coordinate typed in the geocode review queue must fall in this box
# (Nantucket, Tuckernuck and Muskeget with a margin), which also catches a
# swapped latitude and longitude.
GEOCODE_LAT_RANGE: tuple = (41.2, 41.45)
GEOCODE_LNG_RANGE: tuple = (-70.35, -69.9)

# D-3b: a Laserfiche result is labelled "older report, newly added" in digest
# emails and SMS (never on the map) when its sample date is more than this many
# days before ACKuifer found it, whichever run found it. Production 2026-05..11:
# 3 of 37 normally-found reports were over 90 days (median 24-63 days).
OLDER_REPORT_MIN_AGE_DAYS: int = 90
# "{date}" is the sample date, e.g. "May 26, 2026".
OLDER_REPORT_LABEL: str = (
    "Older report, newly added: sampled {date}. This report was filed earlier "
    "but only recently added to ACKuifer."
)
OLDER_REPORT_SHORT: str = "Older report, newly added"

# D-10: map popup note on a Non-detect (lab total ND) whose report lists one of
# the six PFAS6 compounds as a trace (J) amount below the reporting limit.
TRACE_NOTE: str = "Trace amounts below the reporting limit."

# D-11: map popup note on a result whose PFAS6 total includes a value the lab
# flagged E (over the calibration range) and could not re-run (lab_estimate).
LAB_ESTIMATE_NOTE: str = "Lab estimate. The actual value may be higher."

# D-3 street names: a trailing abbreviated suffix is spelled out for display and
# on new results (key: lower case, no trailing dot). Only the last word changes,
# so a leading "St" (Saint) is never touched.
STREET_SUFFIXES: dict = {
    "rd": "Road", "ave": "Avenue", "av": "Avenue", "ln": "Lane", "dr": "Drive",
    "st": "Street", "ct": "Court", "cir": "Circle", "pl": "Place", "ter": "Terrace",
    "blvd": "Boulevard", "hwy": "Highway",
}
# Known corrections (whole street name, case-insensitive), applied after the
# suffix map. The map search only finds the spelled-out ordinal streets, so
# they are also applied to search queries.
# NEVER merge different real streets here. Known pairs that must stay separate:
#   Pochick Avenue (Surfside) and Pochick Street (Siasconset).
#   Miacomet Avenue and Miacomet Road; West Miacomet Avenue and West Miacomet Road;
#   Somerset Road and Somerset Lane (operator 2026-11-17: all six exist).
STREET_NAME_CORRECTIONS: dict = {
    "2nd Way": "Second Way",
    "3rd Way": "Third Way",
    "4th Way": "Fourth Way",
    "5th Way": "Fifth Way",
    # Operator-confirmed on the map 2026-11-16: every "Millbrook" result is on Millbrook Road.
    "Millbrook": "Millbrook Road",
}
# D-8 known corrections, decided by the operator 2026-11-17 from the staging
# street-name report (whole street name after the rules above, case-insensitive).
# Display only, NOT applied to search: several keys are also village or place
# names ("Madaket", "Quidnet", "Tom Nevers"), and a search for those must still
# find the place. Same never-merge rule as above.
STREET_NAME_DISPLAY_CORRECTIONS: dict = {
    # Missing suffix
    "Dukes": "Dukes Road",
    "Madaket": "Madaket Road",
    "Okorwaw": "Okorwaw Avenue",
    "Quidnet": "Quidnet Road",
    "Sesapana": "Sesapana Road",
    "Tennessee": "Tennessee Avenue",
    "Vestal": "Vestal Street",
    "Chuck Hollow": "Chuck Hollow Road",
    "Wood Hollow": "Wood Hollow Road",
    "Hummock Pond": "Hummock Pond Road",
    "Tom Nevers": "Tom Nevers Road",
    "Eel Point": "Eel Point Road",  # operator checked the map: all on Eel Point Road
    # Apostrophes
    "Helen's Drive": "Helens Drive",
    "Lover's Lane": "Lovers Lane",
    "Pippen's Way": "Pippens Way",
    # Wrong suffix (the other street does not exist)
    "Long Pond Road": "Long Pond Drive",
    "Shawkemo Hills Road": "Shawkemo Hills Lane",
    # Typo. The Town assessor (MassGIS) spells it BRIER PATCH RD, as D-8 had it.
    # D-14 had reversed this to OpenStreetMap's "Briar" (undone 2026-12-08, operator).
    "Briar Patch Road": "Brier Patch Road",
    # Free text after the street
    "Camp Richard - well 1": "Camp Richard",
    "Rugged Road - Main House -": "Rugged Road",
    # D-14 (operator 2026-12-03), checked against the Town's parcel street list.
    # Letter prefixes spelled out (same street; W Miacomet Road stays a Road):
    "N Swift Rock Road": "North Swift Rock Road",
    "N. Pasture Lane": "North Pasture Lane",
    "S. Valley Road": "South Valley Road",
    "W Miacomet Road": "West Miacomet Road",
    # Apostrophes
    "Scott's Way": "Scotts Way",
    "Rainbow's End": "Rainbows End",
    # Typos and leftovers
    "R. South Shore Road": "South Shore Road",
    "Fairfield Steet": "Fairfield Street",
    "Old Habor Road": "Old Harbor Road",
    "Poplis Road": "Polpis Road",
    "Orkorwaw Avenue": "Okorwaw Avenue",
    "Claredon Street": "Clarendon Street",
    "Goldstar Drive": "Gold Star Drive",
    # No Masaquet correction: the Town assessor spells it MASAQUET AV; "Massaquet"
    # is OpenStreetMap's spelling (removed 2026-12-08, operator).
    "Pondview Drive": "Pond View Drive",
    "Quaise Pasture Road": "Quaise Pastures Road",
    "Swayze Drive": "Swayzes Drive",
    # Operator's calls
    "B Correia Lane": "Correia Lane",
    "Barret Farm Road": "Barrett Farm Road",
    # No Berkley correction: the Town assessor spells it BERKLEY ST; "Berkeley" is
    # OpenStreetMap's spelling (removed 2026-12-08, operator).
    "Flintrock Road": "Flintlock Road",
    "Golf View Drive": "Golfview Drive",
    "Eel Pond Road": "Eel Point Road",
}
# D-14 (operator 2026-12-03): a misspelling that could be either of two real streets,
# settled by the result's neighborhood. Any other neighborhood is left as it is
# (and flagged to the operator). Display only, like the list above.
STREET_NAME_BY_NEIGHBORHOOD: dict = {
    "Polchick Avenue": {"Surfside": "Pochick Avenue", "Sconset": "Pochick Street"},
    "Polchick Street": {"Surfside": "Pochick Avenue", "Sconset": "Pochick Street"},
    "Polchick": {"Surfside": "Pochick Avenue", "Sconset": "Pochick Street"},
}

# Fallback neighborhood for unresolved parcels
FALLBACK_NEIGHBORHOOD: str = "Nantucket (Island-wide)"

# Expected neighborhoods from OSM
NEIGHBORHOODS: list[str] = [
    "Nantucket",
    "Madaket",
    "Cisco",
    "Surfside",
    "Tom Nevers",
    "Sconset",
    "Quidnet",
    "Wauwinet",
    "Polpis",
]


def classify_result_status(pfas6_sum: Optional[float]) -> str:
    """Four-tier result status classification applied at parse time."""
    if pfas6_sum is None or pfas6_sum == 0:
        return "NON-DETECT"
    if pfas6_sum <= MCL:
        return "DETECT"
    if pfas6_sum < IH_THRESHOLD:
        return "HIGH-DETECT"
    return "HAZARD"


def check_municipal_water(lat: float, lng: float) -> bool:
    """Check if coordinates fall within municipal water service area.

    STUBBED: Always returns False. Needs a real service area polygon
    from Nantucket Water Works or Town GIS before this can work.
    """
    logger.warning(
        "Municipal water check is stubbed — no service area polygon available. "
        "All addresses will be treated as private well. "
        "Obtain Nantucket Water Works service area GeoJSON to enable this feature."
    )
    return False


# Singleton settings instance — import this
settings = Settings()


# --- F-1: soft-launch banner and feedback form ---
FEEDBACK_PATH: str = "/feedback"
# Banner on the homepage and the map (not dismissible during the soft launch).
FEEDBACK_BANNER_LEAD: str = "ACKuifer is new."
FEEDBACK_BANNER_LINK: str = "Tell us what you think."
# "What's this about?": stored key -> label. The label goes in the email subject for triage.
FEEDBACK_TOPICS: dict = {
    "general": "General feedback",
    "result": "A result looks wrong",
    "request": "Question or request",
}
FEEDBACK_DEFAULT_TOPIC: str = "general"
FEEDBACK_MAX_MESSAGE_CHARS: int = 2000
FEEDBACK_MAX_PAGE_CHARS: int = 200
# Spam protection: a honeypot field plus rate limits counted in memory only (never the
# IP: a keyed hash of it, dropped after the window). The site-wide cap bounds the
# operator's inbox even if a sender fakes its address. Post-launch option if spam
# gets through: Cloudflare Turnstile (FINISH_PLAN post-launch list).
FEEDBACK_HONEYPOT_FIELD: str = "website"
FEEDBACK_RATE_WINDOW_SECONDS: int = 3600
FEEDBACK_MAX_PER_VISITOR: int = 5
FEEDBACK_MAX_SITE_WIDE: int = 60

# D-16: emails sent from the sign-up form to an address (confirmation, or a manage
# link for an address that is already confirmed), counted in memory per address
# (a keyed hash of it, never the address) and site-wide. Anyone can type any
# address, so this bounds how often one inbox can be emailed from the form.
SIGNUP_EMAIL_WINDOW_SECONDS: int = 3600
SIGNUP_EMAIL_MAX_PER_ADDRESS: int = 1
SIGNUP_EMAIL_MAX_SITE_WIDE: int = 100
