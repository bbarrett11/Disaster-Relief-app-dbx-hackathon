"""
Disaster Response Platform — API Server (Databricks version)
Reads facility data from Delta tables instead of local CSVs.
Deploy via Databricks Apps — no other changes required.
"""

import os
import math
import logging
import time
import traceback
from flask import Flask, jsonify, send_from_directory
from flask_cors import CORS
from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient

logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s [%(levelname)s] %(message)s',
    force=True,
)
log = logging.getLogger(__name__)

app = Flask(__name__, static_folder=".")
CORS(app)

SQL_WAREHOUSE_ID = "648b6c8900959ad9"

# ── Authentication via Databricks SDK ──
# In Databricks Apps the SDK auto-detects the app's service principal credentials.
# Locally it uses ~/.databrickscfg or env vars.
try:
    w = WorkspaceClient()
    _SDK_HOST = w.config.host
    log.info("=== ENV DIAGNOSTICS ===")
    log.info(f"  SDK host          = {_SDK_HOST}")
    log.info(f"  SDK auth_type     = {w.config.auth_type}")
    log.info(f"  SQL_WAREHOUSE_ID  = {SQL_WAREHOUSE_ID}")
    log.info(f"  All env keys: {sorted(os.environ.keys())}")
except Exception as _sdk_err:
    log.error(f"WorkspaceClient init FAILED: {_sdk_err}")
    log.error(traceback.format_exc())
    w = None
    _SDK_HOST = os.environ.get("DATABRICKS_HOST", "")


def _get_connection():
    """Connect to SQL warehouse using SDK-managed credentials."""
    if w is None:
        raise RuntimeError(
            "Databricks SDK could not initialise. "
            "Check that the app has a service principal with CAN_USE on the warehouse."
        )

    hostname = _SDK_HOST.replace("https://", "").replace("http://", "")
    http_path = f"/sql/1.0/warehouses/{SQL_WAREHOUSE_ID}"
    log.info(f"[CONN] Connecting to hostname={hostname}, http_path={http_path}, auth_type={w.config.auth_type}")
    t0 = time.time()
    try:
        # Get a fresh token from the SDK's credential provider
        headers = w.config.authenticate()
        token = headers.get("Authorization", "").replace("Bearer ", "")
        if not token:
            raise RuntimeError(f"SDK authenticate() returned no Bearer token. Headers keys: {list(headers.keys())}")
        log.info(f"[CONN] Got token from SDK (len={len(token)}, first8={token[:8]}...)")

        conn = dbsql.connect(
            server_hostname=hostname,
            http_path=http_path,
            access_token=token,
        )
        log.info(f"[CONN] Connected OK in {time.time()-t0:.2f}s")
        return conn
    except Exception as e:
        log.error(f"[CONN] FAILED after {time.time()-t0:.2f}s: {type(e).__name__}: {e}")
        log.error(traceback.format_exc())
        raise

# ─────────────────────────────────────────────────────────
#  SPECIALTY MAPPING  (workspace.default.facilities → display names)
# ─────────────────────────────────────────────────────────
SPEC_MAP = {
    "emergencyMedicine":          "emergency medicine",
    "pediatricEmergencyMedicine": "emergency medicine",
    "gynecologyAndObstetrics":    "obstetrics & gynecology",
    "gynecologicalOncology":      "obstetrics & gynecology",
    "cardiology":                 "cardiology",
    "medicalOncology":            "oncology",
    "surgicalOncology":           "oncology",
    "psychiatry":                 "psychiatry",
}

STATE_CONFIG = {
    "west_bengal": {
        "label": "West Bengal",
        "disaster_type": "Cyclone",
        "disaster_sub": "Amphan-class event · Bay of Bengal landfall",
        "score": 2.57,
        "bounds": (20.0, 27.5, 85.5, 89.5),
        "impact_bounds": (21.5, 23.0, 87.6, 89.2),
        "exposure_pts": [(88.3, 22.1), (88.1, 21.6), (87.8, 20.5), (87.2, 18.8)],
        "csv_state": "West Bengal",
        "home_fly":  {"center": [83.0, 22.5],  "zoom": 4.2},
        "phase2_fly": {"center": [88.2, 23.5], "zoom": 7.0},
        "phase3_fly": {"center": [88.5, 25.2], "zoom": 7.5},
        "cyclone_track": [
            [87.5,10.5],[87.3,12.0],[87.0,13.8],[86.8,15.5],
            [86.9,17.2],[87.2,18.8],[87.8,20.5],[88.1,21.6],
            [88.3,22.1],[88.35,22.5],[88.37,22.85]
        ],
        "desert_radius_mi": 15,
    },
    "maharashtra": {
        "label": "Maharashtra",
        "disaster_type": "Drought & Flood",
        "disaster_sub": "Marathwada & Vidarbha compound event",
        "score": 2.79,
        "bounds": (15.5, 22.5, 72.5, 80.5),
        "exposure_pts": [(76.5, 19.2), (77.5, 20.0), (79.0, 20.5)],
        "csv_state": "Maharashtra",
        "home_fly":  {"center": [76.5, 19.5],  "zoom": 5.8},
        "phase2_fly": {"center": [76.5, 19.5], "zoom": 5.8},
        "phase3_fly": {"center": [76.8, 19.5], "zoom": 5.4},
        "cyclone_track": None,
        "desert_radius_mi": 15,
    },
}

# ─────────────────────────────────────────────────────────
#  CANDIDATE SETTLEMENTS
# ─────────────────────────────────────────────────────────
CANDIDATE_POINTS = {
    "west_bengal": [
        (21.653, 88.063, "Sagar Island"),
        (21.718, 88.201, "Kachuberia"),
        (21.631, 88.258, "Chemaguri"),
        (22.157, 88.741, "Gosaba"),
        (22.068, 88.903, "Basanti"),
        (22.259, 88.852, "Sandeshkhali"),
        (21.748, 88.384, "Namkhana"),
        (21.841, 88.530, "Patharpratima"),
        (21.869, 88.628, "Raidighi"),
        (21.574, 88.219, "Frasergunj"),
        (21.584, 88.289, "Bakkhali"),
        (22.651, 88.832, "Hingalganj"),
        (22.578, 88.954, "Hasnabad"),
        (22.736, 88.924, "Sandeshkhali North"),
        (22.043, 88.531, "Kultali"),
        (22.176, 88.426, "Joynagar"),
        (22.286, 88.637, "Canning"),
    ],
    "maharashtra": [
        (18.353, 76.580, "Latur"),
        (17.908, 76.563, "Osmanabad"),
        (18.670, 76.298, "Nanded Rural"),
        (19.028, 76.094, "Hingoli"),
        (19.839, 75.334, "Jalna"),
        (20.008, 75.561, "Aurangabad Rural"),
        (18.405, 76.038, "Bidar Fringe"),
        (20.933, 77.757, "Amravati Rural"),
        (20.465, 78.135, "Wardha"),
        (20.002, 79.001, "Chandrapur"),
        (21.146, 79.088, "Nagpur Rural"),
        (20.751, 78.602, "Yavatmal"),
        (20.537, 77.308, "Washim"),
        (21.461, 80.001, "Gondia"),
        (21.370, 74.237, "Nandurbar"),
        (21.659, 74.502, "Shahada"),
        (21.156, 74.027, "Taloda"),
    ],
}

# ─────────────────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────────────────
def haversine_mi(lat1, lon1, lat2, lon2):
    R = 6371
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat/2)**2 +
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon/2)**2)
    return R * 2 * math.asin(math.sqrt(a)) * 0.621371


def load_facilities(state_key):
    cfg = STATE_CONFIG[state_key]
    lat_min, lat_max, lon_min, lon_max = cfg["bounds"]
    state_name = cfg["csv_state"]

    query = f"""
        SELECT latitude, longitude, name, specialties_cleansed, capacity
        FROM workspace.default.facilities
        WHERE address_stateOrRegion_cleansed LIKE '%{state_name}%'
          AND latitude  BETWEEN {lat_min} AND {lat_max}
          AND longitude BETWEEN {lon_min} AND {lon_max}
    """

    log.info(f"[QUERY] load_facilities({state_key}) — executing SQL...")
    log.debug(f"[QUERY] SQL: {query.strip()}")
    t0 = time.time()

    try:
        conn = _get_connection()
    except Exception as e:
        log.error(f"[QUERY] Connection failed for {state_key}: {e}")
        raise

    try:
        log.info(f"[QUERY] Got connection, opening cursor...")
        cursor = conn.cursor()
        log.info(f"[QUERY] Cursor opened, executing query...")
        cursor.execute(query)
        log.info(f"[QUERY] Query executed in {time.time()-t0:.2f}s, fetching results...")
        cols = [d[0] for d in cursor.description]
        rows = [dict(zip(cols, row)) for row in cursor.fetchall()]
        log.info(f"[QUERY] Fetched {len(rows)} rows in {time.time()-t0:.2f}s total")
        cursor.close()
        conn.close()
    except Exception as e:
        log.error(f"[QUERY] FAILED after {time.time()-t0:.2f}s: {type(e).__name__}: {e}")
        log.error(traceback.format_exc())
        try:
            conn.close()
        except:
            pass
        raise

    facilities = []
    seen = set()
    for row in rows:
        try:
            lat, lon = float(row["latitude"]), float(row["longitude"])
        except (TypeError, ValueError):
            continue
        raw_specs = row["specialties_cleansed"]
        # Handle array column (Delta ARRAY<STRING>) or plain string
        if raw_specs is None:
            specs = ""
        elif isinstance(raw_specs, (list, tuple)):
            specs = " ".join(str(s) for s in raw_specs)
        else:
            specs = str(raw_specs)
        primary = next((v for k, v in SPEC_MAP.items() if k in specs), "general")
        if primary == "general":
            continue
        key = (round(lat, 3), round(lon, 3))
        if key in seen:
            continue
        seen.add(key)
        try:
            cap = int(row["capacity"])
        except (TypeError, ValueError):
            cap = None
        facilities.append({
            "lat": round(lat, 6), "lon": round(lon, 6),
            "name": str(row["name"]).strip().replace('"', "'"),
            "specialty": primary, "capacity": cap,
        })
    return facilities


def make_grid(state_key):
    return [(lat, lon) for lat, lon, _ in CANDIDATE_POINTS[state_key]]


def compute_deserts(state_key, facilities):
    cfg = STATE_CONFIG[state_key]
    radius = cfg["desert_radius_mi"]
    key_specs = ["emergency medicine", "obstetrics & gynecology", "cardiology", "oncology"]

    deserts = {s: [] for s in key_specs}
    for lat, lon in make_grid(state_key):
        for spec in key_specs:
            nearby = [f for f in facilities
                      if f["specialty"] == spec
                      and haversine_mi(lat, lon, f["lat"], f["lon"]) <= radius]
            if not nearby:
                deserts[spec].append({"lat": lat, "lon": lon})
    return deserts


def compute_optimal_sites(state_key, facilities, deserts):
    """
    Score = desert_severity × isolation_weight × exposure_weight
      - desert_severity : missing key specialties (1–3)
      - isolation_weight: miles to nearest any facility
      - exposure_weight : inverse distance to nearest disaster epicentre
    """
    key_specs = ["emergency medicine", "obstetrics & gynecology", "cardiology"]
    radius = STATE_CONFIG[state_key]["desert_radius_mi"]
    exposure_pts = STATE_CONFIG[state_key].get("exposure_pts", [])
    impact = STATE_CONFIG[state_key].get("impact_bounds")
    name_lookup = {(lat, lon): name for lat, lon, name in CANDIDATE_POINTS.get(state_key, [])}

    candidates = []
    for lat, lon in make_grid(state_key):
        if impact:
            ilat_min, ilat_max, ilon_min, ilon_max = impact
            if not (ilat_min <= lat <= ilat_max and ilon_min <= lon <= ilon_max):
                continue

        missing = [spec for spec in key_specs
                   if not any(f["specialty"] == spec and
                              haversine_mi(lat, lon, f["lat"], f["lon"]) <= radius
                              for f in facilities)]
        if len(missing) < 2:
            continue

        all_dists = [haversine_mi(lat, lon, f["lat"], f["lon"]) for f in facilities]
        nearest_mi = round(min(all_dists), 1) if all_dists else 999

        if exposure_pts:
            min_exp_dist = min(haversine_mi(lat, lon, ep[1], ep[0]) for ep in exposure_pts)
            exposure_weight = max(1.0, 200.0 / (min_exp_dist + 1.0))
        else:
            exposure_weight = 1.0

        candidates.append({
            "lat": lat, "lon": lon,
            "name": name_lookup.get((lat, lon), f"{lat},{lon}"),
            "missing_specialties": missing,
            "nearest_mi": nearest_mi,
            "exposure_weight": exposure_weight,
            "min_exp_dist": min_exp_dist if exposure_pts else None,
            "score": len(missing) * nearest_mi * exposure_weight,
        })

    candidates.sort(key=lambda x: x["score"], reverse=True)
    selected = []
    for c in candidates:
        if not any(haversine_mi(c["lat"], c["lon"], s["lat"], s["lon"]) < 15 for s in selected):
            selected.append(c)
        if len(selected) == 6:
            break

    result = []
    for c in selected:
        specs = c["missing_specialties"]
        dist_str = (f"Complete desert — 0 facilities within {radius}mi"
                    if c["nearest_mi"] > radius
                    else f"{c['nearest_mi']}mi to nearest facility")
        reason = _build_site_reason(state_key, c, radius)
        result.append({
            "lat": c["lat"], "lon": c["lon"],
            "name": c["name"],
            "specialties": specs,
            "dist": dist_str,
            "reason": reason,
        })
    return result


# ─────────────────────────────────────────────────────────
#  SITE-SPECIFIC CONTEXT FOR EXPLANATIONS
# ─────────────────────────────────────────────────────────
_SITE_CONTEXT = {
    "west_bengal": {
        "Sagar Island": "Ferry-only island at cyclone first-landfall point; routes sever within hours of storm onset.",
        "Kachuberia": "Sole ferry link for ~200k islanders — storm surge floods the jetty, cutting evacuation access.",
        "Chemaguri": "No paved roads; tidal flooding isolates this fishing settlement even in moderate storms.",
        "Gosaba": "Boat-only access deep in the Sundarbans — waterways impassable for 48–72 hrs during cyclones.",
        "Basanti": "Embankment breaches inundate villages for weeks; fully dependent on distant Kolkata hospitals.",
        "Sandeshkhali": "Cut off by tidal surge — 3+ hr boat-and-road journey to nearest emergency department.",
        "Namkhana": "Barrier island on cyclone track; 3–5m surge submerges settlement and all road infrastructure.",
        "Patharpratima": "300k population, single-lane embankment road, no specialist hospital. Road washes out in storms.",
        "Raidighi": "River-enclosed — reaching cardiac or obstetric care requires multiple waterway crossings.",
        "Frasergunj": "Directly in landfall zone with full storm-surge exposure and no elevated evacuation ground.",
        "Bakkhali": "Single road floods at 2m surge, stranding ~50k residents at peak cyclone wind speeds.",
        "Hingalganj": "Northern Sundarbans border settlement — specialist hospitals 60+ km away in Kolkata.",
        "Hasnabad": "Frequent river flooding isolates villages for days; zero emergency or maternity services.",
        "Sandeshkhali North": "Compound flooding — cyclone surge from south meets river backflow from north.",
        "Kultali": "250k population; single road to Kolkata crosses 3 river bridges that close in storms.",
        "Joynagar": "Delta-fringe community where embankment failures during cyclones trigger delayed health crises.",
        "Canning": "Gateway to Sundarbans — absorbs mass displacement, overwhelming its limited clinics.",
    },
    "maharashtra": {
        "Latur": "Chronic drought belt and 1993 earthquake epicentre — heat illness and malnutrition spike annually.",
        "Osmanabad": "Rain-shadow district; drought-then-flood cycles collapse rural infrastructure repeatedly.",
        "Nanded Rural": "River crossings become impassable in monsoon, cutting off villages from city hospitals.",
        "Hingoli": "Zero tertiary hospitals — patients travel 100+ km for cardiac or oncology care normally.",
        "Jalna": "Perennial drought district; flash floods cut NH-211 to the nearest specialist hospital (60 km).",
        "Aurangabad Rural": "Outside city hospital catchment with no ambulance access during drought-flood events.",
        "Bidar Fringe": "Border district, minimal health investment — no ICU within 50 km.",
        "Amravati Rural": "Vidarbha cotton belt; seasonal flooding isolates villages from city emergency department (30+ km).",
        "Wardha": "Heat mortality + monsoon flooding; specialist care in Nagpur (75 km) unreachable in floods.",
        "Chandrapur": "Extreme heat (47°C+) and pollution compound crises; nearest cardiac facility 150 km away.",
        "Nagpur Rural": "Rapid growth outpacing healthcare; monsoon flooding isolates new settlements annually.",
        "Yavatmal": "Drought interspersed with violent monsoon flooding — no specialist care for weeks.",
        "Washim": "No tertiary hospital — emergencies require 2+ hr transport to Akola or Amravati.",
        "Gondia": "Remote tribal district; compounding flood exposure and near-zero specialist access.",
        "Nandurbar": "Tribal hill district where monsoon landslides cut road access to limited facilities.",
        "Shahada": "Single-road connectivity washes out annually; nearest obstetric care 45+ km away.",
        "Taloda": "Seasonal roads only — drought migration then monsoon flooding traps vulnerable populations.",
    },
}


def _build_site_reason(state_key, candidate, radius):
    """Generate a concise explanation for why this site was selected."""
    name = candidate["name"]
    specs = candidate["missing_specialties"]
    nearest_mi = candidate["nearest_mi"]

    site_context = _SITE_CONTEXT.get(state_key, {}).get(name, "")

    spec_labels = {
        "emergency medicine": "emergency",
        "obstetrics & gynecology": "obstetric",
        "cardiology": "cardiac",
        "oncology": "oncology",
    }
    missing_short = [spec_labels.get(s, s) for s in specs]
    gap_str = ", ".join(missing_short)

    if nearest_mi > radius:
        dist_part = f"Nearest facility: {nearest_mi}mi — complete desert."
    else:
        dist_part = f"Nearest facility: {nearest_mi}mi (lacks needed specialties)."

    parts = []
    if site_context:
        parts.append(site_context)
    parts.append(f"No {gap_str} care within {radius}mi.")
    parts.append(dist_part)

    return " ".join(parts)


# ─────────────────────────────────────────────────────────
#  ROUTES
# ─────────────────────────────────────────────────────────
@app.route("/")
def index():
    return send_from_directory(".", "index.html")

@app.route("/api/scenario/<state_key>")
def scenario(state_key):
    log.info(f"[ROUTE] /api/scenario/{state_key} — request received")
    if state_key not in STATE_CONFIG:
        log.warning(f"[ROUTE] Unknown state: {state_key}")
        return jsonify({"error": "Unknown state"}), 404

    cfg = STATE_CONFIG[state_key]
    try:
        t0 = time.time()
        log.info(f"[ROUTE] Loading facilities for {state_key}...")
        facilities = load_facilities(state_key)
        log.info(f"[ROUTE] Facilities loaded: {len(facilities)} in {time.time()-t0:.2f}s")
        log.info(f"[ROUTE] Computing deserts...")
        deserts = compute_deserts(state_key, facilities)
        log.info(f"[ROUTE] Computing optimal sites...")
        optimal = compute_optimal_sites(state_key, facilities, deserts)
        log.info(f"[ROUTE] Done. Total time: {time.time()-t0:.2f}s")
    except Exception as e:
        log.error(f"[ROUTE] ERROR in /api/scenario/{state_key}: {type(e).__name__}: {e}")
        log.error(traceback.format_exc())
        return jsonify({"error": str(e), "type": type(e).__name__}), 500

    return jsonify({
        "state": state_key,
        "label": cfg["label"],
        "disaster_type": cfg["disaster_type"],
        "disaster_sub": cfg["disaster_sub"],
        "score": cfg["score"],
        "cyclone_track": cfg["cyclone_track"],
        "home_fly": cfg["home_fly"],
        "phase2_fly": cfg["phase2_fly"],
        "phase3_fly": cfg["phase3_fly"],
        "facilities": facilities,
        "facility_count": len(facilities),
        "desert_counts": {s: len(pts) for s, pts in deserts.items()},
        "optimal_sites": optimal,
    })

@app.route("/api/debug")
def debug():
    """Diagnostic endpoint — test warehouse connectivity without running full scenario."""
    info = {
        "host": _SDK_HOST,
        "sdk_init": w is not None,
        "auth_type": w.config.auth_type if w else "N/A",
        "warehouse_id": SQL_WAREHOUSE_ID,
        "env_keys": sorted([k for k in os.environ.keys() if 'DATABRICKS' in k.upper() or 'TOKEN' in k.upper() or 'HOST' in k.upper() or 'CLIENT' in k.upper()]),
    }
    log.info(f"[DEBUG] /api/debug called, info={info}")

    # Test SDK token acquisition
    try:
        headers = w.config.authenticate()
        token = headers.get("Authorization", "").replace("Bearer ", "")
        info["token_acquired"] = bool(token)
        info["token_len"] = len(token)
        info["token_first8"] = token[:8] + "..." if token else "EMPTY"
    except Exception as e:
        info["token_acquired"] = False
        info["token_error"] = f"{type(e).__name__}: {e}"

    # Test SQL connection
    try:
        t0 = time.time()
        conn = _get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT 1 AS ping")
        result = cursor.fetchone()
        cursor.close()
        conn.close()
        info["connection"] = "OK"
        info["ping_result"] = result[0] if result else None
        info["elapsed_s"] = round(time.time() - t0, 2)
    except Exception as e:
        info["connection"] = "FAILED"
        info["error"] = f"{type(e).__name__}: {e}"
        info["traceback"] = traceback.format_exc()
    return jsonify(info)

@app.route("/api/states")
def states():
    return jsonify([
        {"key": k, "label": v["label"], "disaster_type": v["disaster_type"],
         "disaster_sub": v["disaster_sub"], "score": v["score"]}
        for k, v in STATE_CONFIG.items()
    ])

if __name__ == "__main__":
    print("\n  Disaster Response Platform API (Databricks)")
    print("  --------------------------------------------")
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False)
