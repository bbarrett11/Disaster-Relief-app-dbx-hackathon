"""
Disaster Response Platform — API Server
Simulates a Databricks lakehouse pipeline serving live scenario data.
"""

import csv, math, json, os
from flask import Flask, jsonify, send_from_directory
from flask_cors import CORS

app = Flask(__name__, static_folder=".")
CORS(app)

BASE = os.path.dirname(os.path.abspath(__file__))

# ─────────────────────────────────────────────────────────
#  SPECIALTY MAPPING  (facilities.csv → display names)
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
        "impact_bounds": (21.5, 23.0, 87.6, 89.2),  # cyclone corridor — excludes open ocean
        # Exposure reference: points along the cyclone track to score proximity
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
        # Exposure reference: drought/flood epicentres (Marathwada + Vidarbha)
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

    facilities = []
    seen = set()
    with open(os.path.join(BASE, "facilities.csv"), encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if state_name not in row.get("address_stateOrRegion_cleansed", ""):
                continue
            try:
                lat, lon = float(row["latitude"]), float(row["longitude"])
            except (ValueError, KeyError):
                continue
            if not (lat_min < lat < lat_max and lon_min < lon < lon_max):
                continue
            specs = row.get("specialties_cleansed", "")
            primary = next((v for k, v in SPEC_MAP.items() if k in specs), "general")
            if primary == "general":
                continue
            key = (round(lat, 3), round(lon, 3))
            if key in seen:
                continue
            seen.add(key)
            cap = row.get("capacity", "").strip()
            try:
                cap = int(cap)
            except ValueError:
                cap = None
            facilities.append({
                "lat": round(lat, 6), "lon": round(lon, 6),
                "name": row["name"].strip().replace('"', "'"),
                "specialty": primary, "capacity": cap,
            })
    return facilities


# ─────────────────────────────────────────────────────────
#  CANDIDATE SETTLEMENTS
#  Real named locations with known poverty, isolation, and road-access constraints.
#  Algorithm scores these; LLM enrichment planned for Databricks pipeline.
# ─────────────────────────────────────────────────────────
CANDIDATE_POINTS = {
    "west_bengal": [
        # Sagar Island & coastal belt — no bridge, boat-only access
        (21.653, 88.063, "Sagar Island"),
        (21.718, 88.201, "Kachuberia"),
        (21.631, 88.258, "Chemaguri"),
        # Sundarbans delta — tidal creeks, no road continuity
        (22.157, 88.741, "Gosaba"),
        (22.068, 88.903, "Basanti"),
        (22.259, 88.852, "Sandeshkhali"),
        # Namkhana & Patharpratima — deep delta peninsula
        (21.748, 88.384, "Namkhana"),
        (21.841, 88.530, "Patharpratima"),
        (21.869, 88.628, "Raidighi"),
        # Frasergunj & Bakkhali — cyclone-exposed coast, sparse facilities
        (21.574, 88.219, "Frasergunj"),
        (21.584, 88.289, "Bakkhali"),
        # Hingalganj & Hasnabad — northern delta, flood-prone
        (22.651, 88.832, "Hingalganj"),
        (22.578, 88.954, "Hasnabad"),
        (22.736, 88.924, "Sandeshkhali North"),
        # Kultali & Joynagar — interior delta, low road density
        (22.043, 88.531, "Kultali"),
        (22.176, 88.426, "Joynagar"),
        (22.286, 88.637, "Canning"),
    ],
    "maharashtra": [
        # Marathwada — chronic drought belt, low institutional delivery
        (18.353, 76.580, "Latur"),
        (17.908, 76.563, "Osmanabad"),
        (18.670, 76.298, "Nanded Rural"),
        (19.028, 76.094, "Hingoli"),
        (19.839, 75.334, "Jalna"),
        (20.008, 75.561, "Aurangabad Rural"),
        (18.405, 76.038, "Bidar Fringe"),
        # Vidarbha — flood corridor + NCD burden
        (20.933, 77.757, "Amravati Rural"),
        (20.465, 78.135, "Wardha"),
        (20.002, 79.001, "Chandrapur"),
        (21.146, 79.088, "Nagpur Rural"),
        (20.751, 78.602, "Yavatmal"),
        (20.537, 77.308, "Washim"),
        (21.461, 80.001, "Gondia"),
        # Nandurbar — tribal belt, lowest facility density in state
        (21.370, 74.237, "Nandurbar"),
        (21.659, 74.502, "Shahada"),
        (21.156, 74.027, "Taloda"),
    ],
}


def make_grid(state_key):
    """Return (lat, lon) candidate points for the given state."""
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
    Score each candidate origin on three axes, pick top 6 with 10mi spacing.

    Score = desert_severity × isolation_weight × exposure_weight
      - desert_severity : missing key specialties out of 3 (1–3)
      - isolation_weight: miles to nearest any facility (farther = more urgent)
      - exposure_weight : inverse distance to nearest disaster epicentre
                          (closer to track/drought centre = higher priority)
    """
    key_specs = ["emergency medicine", "obstetrics & gynecology", "cardiology"]
    radius = STATE_CONFIG[state_key]["desert_radius_mi"]
    exposure_pts = STATE_CONFIG[state_key].get("exposure_pts", [])
    impact = STATE_CONFIG[state_key].get("impact_bounds")

    # Build name lookup from candidate list
    name_lookup = {(lat, lon): name for lat, lon, name in CANDIDATE_POINTS.get(state_key, [])}

    candidates = []
    for lat, lon in make_grid(state_key):
        if impact:
            ilat_min, ilat_max, ilon_min, ilon_max = impact
            if not (ilat_min <= lat <= ilat_max and ilon_min <= lon <= ilon_max):
                continue

        # Desert severity — count missing key specialties
        missing = []
        for spec in key_specs:
            nearby = [f for f in facilities
                      if f["specialty"] == spec
                      and haversine_mi(lat, lon, f["lat"], f["lon"]) <= radius]
            if not nearby:
                missing.append(spec)
        if len(missing) < 2:
            continue

        # Isolation — distance to nearest any facility
        all_dists = [haversine_mi(lat, lon, f["lat"], f["lon"]) for f in facilities]
        nearest_mi = round(min(all_dists), 1) if all_dists else 999

        # Exposure — proximity to disaster epicentre(s)
        if exposure_pts:
            min_exp_dist = min(
                haversine_mi(lat, lon, ep[1], ep[0]) for ep in exposure_pts
            )
            exposure_weight = max(1.0, 200.0 / (min_exp_dist + 1.0))
        else:
            exposure_weight = 1.0

        score = len(missing) * nearest_mi * exposure_weight

        candidates.append({
            "lat": lat, "lon": lon,
            "name": name_lookup.get((lat, lon), f"{lat},{lon}"),
            "missing_specialties": missing,
            "nearest_mi": nearest_mi,
            "score": score,
        })

    # Sort by composite score, deduplicate with 15mi minimum spacing
    candidates.sort(key=lambda x: x["score"], reverse=True)
    selected = []
    for c in candidates:
        too_close = any(haversine_mi(c["lat"], c["lon"], s["lat"], s["lon"]) < 15
                        for s in selected)
        if not too_close:
            selected.append(c)
        if len(selected) == 6:
            break

    result = []
    for i, c in enumerate(selected):
        specs = c["missing_specialties"]
        dist_str = (f"Complete desert — 0 facilities within {STATE_CONFIG[state_key]['desert_radius_mi']}mi"
                    if c["nearest_mi"] > radius
                    else f"{c['nearest_mi']}mi to nearest facility")
        result.append({
            "lat": c["lat"], "lon": c["lon"],
            "name": c["name"],
            "specialties": specs,
            "dist": dist_str,
            "reason": (f"Algorithm-selected field hospital site — {len(specs)} critical specialties absent within "
                       f"{STATE_CONFIG[state_key]['desert_radius_mi']}mi. Nearest any facility: "
                       f"{c['nearest_mi']}mi. Scored on desert severity, population isolation, and disaster exposure."),
        })
    return result


# ─────────────────────────────────────────────────────────
#  ROUTES
# ─────────────────────────────────────────────────────────
@app.route("/")
def index():
    return send_from_directory(".", "index.html")

@app.route("/api/scenario/<state_key>")
def scenario(state_key):
    if state_key not in STATE_CONFIG:
        return jsonify({"error": "Unknown state"}), 404

    cfg = STATE_CONFIG[state_key]
    facilities = load_facilities(state_key)
    deserts = compute_deserts(state_key, facilities)
    optimal = compute_optimal_sites(state_key, facilities, deserts)

    desert_counts = {s: len(pts) for s, pts in deserts.items()}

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
        "desert_counts": desert_counts,
        "optimal_sites": optimal,
    })

@app.route("/api/states")
def states():
    return jsonify([
        {
            "key": k,
            "label": v["label"],
            "disaster_type": v["disaster_type"],
            "disaster_sub": v["disaster_sub"],
            "score": v["score"],
        }
        for k, v in STATE_CONFIG.items()
    ])

if __name__ == "__main__":
    print("\n  Disaster Response Platform API")
    print("  --------------------------------")
    print("  http://localhost:5000\n")
    app.run(debug=False, port=5000)
