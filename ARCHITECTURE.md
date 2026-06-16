# India Disaster Response Platform — Architecture

## Overview

A mission-control visualization that demonstrates how a Databricks lakehouse pipeline can identify healthcare coverage gaps during active disasters. Upstream, PySpark notebooks on Databricks compute compound vulnerability scores by joining disaster history with NFHS-5 health indicators. Downstream, a local Flask API serves scenario data computed live from exported CSVs; a MapLibre GL JS frontend renders the results as an interactive map.

---

## End-to-End Data Flow

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│  DATABRICKS LAKEHOUSE  (compound_vulnerability.py)                              │
│                                                                                  │
│  Natural_events_India.csv ──► PySpark explode/pivot                             │
│       (state × event type)         │                                            │
│                                    ▼                                            │
│                         composite_disaster_score per state                      │
│                         (percentile rank × weighted average)                    │
│                                    │                                            │
│  nfhs5_district_health_indicators  │                                            │
│       (Databricks Delta table) ────►  healthcare_deficit_score per district     │
│                                         4 domains:                              │
│                                         maternal / child / NCD / infrastructure │
│                                    │                                            │
│                                    ▼                                            │
│                         JOIN on state name (district → state)                   │
│                                    │                                            │
│                                    ▼                                            │
│                         compound_flag = top-quartile on BOTH axes               │
│                         compound_score = deficit×0.6 + disaster×0.4            │
│                                    │                                            │
│  india_post_pincode_directory ──── ► centroid lat/lon per district              │
│                                         (avg of all post office coords)         │
│                                    │                                            │
│                                    ▼                                            │
│                    Delta tables:                                                 │
│                    compound_vulnerability_districts  ← priority districts        │
│                    compound_vulnerability_map        ← with lat/lon             │
│                    compound_vulnerability_narratives ← LLM briefings            │
└──────────────────────────────────┬──────────────────────────────────────────────┘
                                   │ export CSVs
                                   ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│  LOCAL ENVIRONMENT                                                               │
│                                                                                  │
│  facilities.csv          ← hospital/clinic registry (lat, lon, specialties)     │
│  [grid generated live]   ← 0.25° uniform grid from STATE_CONFIG bounds          │
│  Natural_events_India.csv ← disaster event history (used locally by             │
│                              compound_vulnerability_local.py as Pandas mirror)   │
│                                                                                  │
│  run.bat                                                                         │
│    ├─ checks Python ≥ 3.8                                                       │
│    ├─ pip install flask flask-cors (if absent)                                  │
│    ├─ start http://localhost:5000  (background, 2s delay)                       │
│    └─ python server.py  (blocking — keeps window as server console)             │
│                                    │                                            │
│                                    ▼                                            │
│  server.py  (Flask API, port 5000)                                              │
│    ├─ GET /api/states       → scenario index (label, disaster type, score)      │
│    └─ GET /api/scenario/<state_key>                                             │
│              │                                                                  │
│              ├─ load_facilities(state_key)                                      │
│              │     reads facilities.csv                                         │
│              │     filters by state name + bounding box                         │
│              │     maps specialties → display names (SPEC_MAP)                  │
│              │     deduplicates by rounded lat/lon                              │
│              │     → list of {lat, lon, name, specialty, capacity}              │
│              │                                                                  │
│              ├─ compute_deserts(state_key, facilities)                          │
│              │     make_grid() → 0.25° uniform grid from state bounds           │
│              │     for each grid point: check 15mi radius per key specialty     │
│              │     → {specialty: [desert_points]}                               │
│              │                                                                  │
│              └─ compute_optimal_sites(state_key, facilities, deserts)           │
│                    make_grid() → same grid, filtered to impact_bounds (WB)      │
│                    (see Optimal Site Scoring Algorithm below)                   │
│                    → top 6 {lat, lon, name, specialties, dist, reason}         │
│                                                                                 │
└──────────────────────────────────┬──────────────────────────────────────────────┘
                                   │ HTTP JSON
                                   ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│  index.html  (MapLibre GL JS 4.7.1 + Protomaps v4 vector tiles)                 │
│                                                                                  │
│  fetch('/api/scenario/<state_key>')                                             │
│    ├─ success → applyScenarioData()                                             │
│    │             draws facilities, deserts, optimal sites on map                │
│    │             showApiStatus('live')                                          │
│    └─ timeout/error → offline fallback (embedded inline arrays)                 │
│                        showApiStatus('offline')                                 │
│                                                                                 │
│  Phase progression:                                                             │
│    Phase 0 — disaster animation                                                 │
│      WB: animated cyclone track (polyline + cone + eye)                         │
│      MH: heatwave grid (0.5° cells, yellow-orange fill, temperature badge)     │
│    Phase 1 — facility coverage (hospital dots by specialty)                     │
│    Phase 2 — medical deserts (haversine 15mi radius gaps)                      │
│    Phase 3 — optimal deployment sites (scored field hospital pins)              │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## Coordinate & Geometry Flow

### Facilities (`facilities.csv`)

Each row carries raw `latitude` / `longitude` columns (decimal degrees, WGS-84). The server:

1. Parses them as `float`
2. Filters to the state bounding box (lat_min/lat_max, lon_min/lon_max in `STATE_CONFIG["bounds"]`)
3. Rounds to 3 d.p. for deduplication, retains 6 d.p. for rendering
4. Passes `{lat, lon}` directly to the frontend — MapLibre GL consumes them as GeoJSON `[lon, lat]` (note GeoJSON is **lon first**)

### Candidate Settlements (`CANDIDATE_POINTS`)

Rather than a blind geographic grid, candidate locations are a curated list of **real named settlements** with known isolation and access constraints — boat-only Sundarbans delta communities for West Bengal; chronic drought-belt towns across Marathwada and Vidarbha for Maharashtra. The scoring algorithm then selects the top 6 from these candidates.

This reflects the intended production flow: a Databricks LLM step would generate and enrich this candidate list using poverty indices, road network data, and population density — the algorithm-assisted selection layer then applies the composite score to rank them objectively.

`make_grid(state_key)` returns the `(lat, lon)` pairs from `CANDIDATE_POINTS[state_key]`. No file read required.

### District Centroids (Databricks pipeline)

NFHS-5 has no native coordinates. The Databricks notebook derives them from the `india_post_pincode_directory` Delta table by averaging all post office `latitude`/`longitude` values within each district. This produces `district_lat` / `district_lon` (decimal degrees) stored in the `compound_vulnerability_map` Delta table.

### Cyclone Track (`STATE_CONFIG["cyclone_track"]`)

Hardcoded as a list of `[lon, lat]` pairs (GeoJSON order) tracing the storm path from Bay of Bengal to landfall. Rendered by MapLibre as a GeoJSON `LineString` with animated dashes.

### Heatwave Grid (Maharashtra, generated in-browser)

A 0.5° × 0.5° grid is computed in JavaScript at runtime (not from the API) covering Marathwada (`lon 74.5–78.5`, `lat 17.5–20.5`) and Vidarbha (`lon 78.5–80.5`, `lat 19.0–21.5`). Each cell is a GeoJSON `Polygon` with four corner coordinates. Intensity is determined by Euclidean distance from the hottest centre point `(76.5, 19.2)`.

---

## Compound Vulnerability Pipeline (Databricks)

The upstream Databricks notebook (`compound_vulnerability.py`) runs two parallel scoring tracks and joins them:

### Track 1 — Disaster Exposure Score (state level)

```
Natural_events_India.csv
  → explode 6 state columns → long format (one row per state per event)
  → group by state + event_type → count
  → pivot: one column per event type (Cyclone, Flood, Drought, Earthquake, Tsunami, Landslide)
  → score each type 0–5 via percentile rank
  → weighted composite:

composite_disaster_score =
    (cyclone×1.5 + flood×1.5 + earthquake×1.5 + drought×1.0 + landslide×1.0 + tsunami×0.5) / 7.0
```

Weights reflect healthcare disruption severity: infrastructure-destroying events (cyclone, flood, earthquake) weighted 1.5×; slow-onset or localised events lower.

### Track 2 — Healthcare Deficit Score (district level)

```
nfhs5_district_health_indicators  (Delta table)
  → clean state/district names (strip, title-case)
  → replace asterisk-suppressed values (*) with null
  → compute 4 deficit domains (each 0.0–1.0, higher = worse):

  maternal_deficit    = mean(1 - ANC4+/100, 1 - institutional_delivery/100,
                              1 - skilled_attendance/100, 1 - postnatal_care/100)

  child_deficit       = mean(1 - full_vaccination/100, 1 - BCG/100,
                              1 - DPT3/100, stunting_pct/100)  ← stunting NOT inverted

  ncd_deficit         = mean(1 - BP_screening_women/100,
                              1 - BP_screening_men/100, 1 - blood_sugar_tested/100)

  infra_deficit       = mean(1 - health_insurance/100,
                              1 - improved_sanitation/100, 1 - clean_fuel/100)

  healthcare_deficit_score = mean(maternal, child, ncd, infra)
  dominant_deficit_type    = argmax of the four domain scores
```

### Join & Flag

```
JOIN on state name (district NFHS row → state disaster score)
  → compound_flag = (healthcare_deficit_score ≥ 75th pct) AND (composite_disaster_score ≥ 50th pct)
  → compound_score = healthcare_deficit_score × 0.6 + (composite_disaster_score / 5.0) × 0.4
```

Districts in the top quartile of healthcare deficit AND above median disaster exposure are flagged. The `compound_score` is the primary sort key for prioritisation.

### LLM Narrative (Databricks Foundation Models)

The top 5 flagged districts are passed to `databricks-meta-llama-3-1-70b-instruct` via `mlflow.deployments`. The prompt includes all four deficit sub-scores and requests a 4-sentence briefing: gap severity, disaster risk + season, intervention type, and a concrete funding ask. Output saved to `compound_vulnerability_narratives` Delta table.

---

## Local Pandas Mirror (`compound_vulnerability_local.py`)

An identical pipeline implemented in Pandas/NumPy that runs without a Databricks cluster. Used for local development and demo fallback. Key differences:

- Reads CSVs from disk instead of Delta tables
- Uses `pd.DataFrame.rank(pct=True)` instead of `Window.percent_rank()`
- Column name matching uses fuzzy keyword search (`find_col()`) to handle schema variations
- Outputs `compound_vulnerability_summary.csv` locally instead of writing Delta tables
- No LLM narrative step (requires Databricks endpoint)

---

## Optimal Site Scoring Algorithm

When a disaster scenario is loaded, the server identifies the six highest-priority locations for emergency field hospital deployment. Candidates are drawn from the origin point grid for the affected state.

### Composite Score Formula

```
score = desert_severity × isolation_weight × exposure_weight
```

Each candidate point is evaluated on three independent axes:

#### 1. Desert Severity — `desert_severity`

Counts how many of the three critical specialties are **absent** within the 15-mile service radius:

- Emergency Medicine
- Obstetrics & Gynecology
- Cardiology

```python
missing = [spec for spec in key_specs
           if no facility of that specialty exists within radius_mi]
desert_severity = len(missing)   # range: 1–3
```

Points with fewer than 2 missing specialties are excluded — partial gaps don't warrant a deployment site.

#### 2. Isolation Weight — `isolation_weight` (= `nearest_mi`)

Straight-line distance in miles to the **nearest facility of any specialty**. Farther = population more physically cut off from any care.

```python
nearest_mi = min(haversine_mi(lat, lon, f.lat, f.lon) for f in all_facilities)
```

#### 3. Exposure Weight — `exposure_weight`

Prioritises candidates near the **disaster epicentre** — cyclone track waypoints (WB) or drought/flood hotspots (MH). Caps at 200 mi effective range; floor of 1.0 prevents zero-weighting distant but still-affected areas.

```python
min_dist = min(haversine_mi(lat, lon, ep_lat, ep_lon) for ep in exposure_pts)
exposure_weight = max(1.0, 200.0 / (min_dist + 1.0))
# at epicentre (0 mi): weight ≈ 200
# at 10 mi:            weight ≈ 18
# at 200 mi:           weight = 1.0  (floor)
```

### Deduplication

Candidates sorted by score descending; selected greedily with **10-mile minimum spacing** so the six sites are geographically distributed.

### Impact Corridor Filter (West Bengal only)

Pre-filters candidates to the cyclone landfall corridor (`lat 21.0–23.5, lon 87.5–89.5`) before scoring, preventing the algorithm from recommending sites in northern West Bengal that are outside the storm's path.

---

## Distance Function

All distance calculations use the Haversine formula (great-circle, WGS-84):

```python
def haversine_mi(lat1, lon1, lat2, lon2):
    R = 6371          # Earth radius km
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat/2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon/2)**2
    return R * 2 * asin(sqrt(a)) * 0.621371   # → miles
```

Used in three places: desert detection (15mi radius check), isolation scoring (nearest facility), exposure scoring (nearest epicentre).

---

## Scenario Configuration (`STATE_CONFIG`)

Each scenario defines the geometry and behaviour for one state:

| Field | Purpose |
|---|---|
| `bounds` | Bounding box `(lat_min, lat_max, lon_min, lon_max)` for filtering `facilities.csv` |
| `impact_bounds` | Tighter corridor applied before optimal site scoring (WB only) |
| `exposure_pts` | List of `(lon, lat)` disaster epicentre coordinates for exposure scoring |
| `impact_bounds` | Tighter corridor applied before optimal site scoring (WB only) |
| `desert_radius_mi` | Service radius for specialty desert detection (15 mi) |
| `cyclone_track` | `[lon, lat]` waypoints for the animated storm track (WB) / `None` (MH) |
| `home_fly` | MapLibre `flyTo` params for the scenario intro view |
| `phase2_fly` | Fly target when entering the desert phase |
| `phase3_fly` | Fly target for optimal sites — **overridden at runtime** by centroid of actual computed sites |

---

## Databricks Migration Path

The local Flask server is a direct stand-in for a Databricks-hosted API. Three CSV/local dependencies map directly to existing Databricks tables — the swap is a one-line change per function.

### Table mapping

| Local file | Databricks table | Used by |
|---|---|---|
| `facilities.csv` | `workspace.default.facilities` | `load_facilities()` in `server.py` |
| `Natural_events_India.csv` | `workspace.default.natural_events_india_summary` | `compound_vulnerability.py` (upstream pipeline) |
| *(computed locally)* | `workspace.default.compound_vulnerability_districts` | Pre-computed composite scores — can be read directly instead of recomputing |

### 1. Swap `facilities.csv` → `workspace.default.facilities`

`load_facilities()` currently reads from disk:

```python
# LOCAL (current)
with open(os.path.join(BASE, "facilities.csv"), encoding="utf-8") as f:
    for row in csv.DictReader(f):
        ...
```

On Databricks, replace with a Spark query:

```python
# DATABRICKS
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

def load_facilities(state_key):
    cfg = STATE_CONFIG[state_key]
    lat_min, lat_max, lon_min, lon_max = cfg["bounds"]
    state_name = cfg["csv_state"]

    rows = spark.table("workspace.default.facilities") \
        .filter(f"address_stateOrRegion_cleansed LIKE '%{state_name}%'") \
        .filter(f"latitude BETWEEN {lat_min} AND {lat_max}") \
        .filter(f"longitude BETWEEN {lon_min} AND {lon_max}") \
        .select("latitude", "longitude", "name", "specialties_cleansed",
                "capacity", "address_stateOrRegion_cleansed") \
        .collect()

    # remainder of dedup + SPEC_MAP logic unchanged — rows behave like csv.DictReader rows
```

### 2. Swap `Natural_events_India.csv` → `workspace.default.natural_events_india`

Used in `compound_vulnerability.py` (the upstream scoring pipeline):

```python
# LOCAL (current)
df_raw = pd.read_csv("Natural_events_India.csv")

# DATABRICKS
df_raw = spark.table("workspace.default.natural_events_india_summary")
```

### 3. Read pre-computed composite scores from `compound_vulnerability_districts`

Rather than recomputing disaster + healthcare scores on every API call, the `/api/scenario` endpoint can read the already-materialised summary table directly:

```python
# DATABRICKS — read pre-computed scores instead of recomputing
df_scores = spark.table("workspace.default.compound_vulnerability_districts") \
    .filter("state_ut_clean = 'West Bengal'") \
    .select("district_clean", "compound_score", "dominant_deficit_type",
            "healthcare_deficit_score", "composite_disaster_score") \
    .orderBy("compound_score", ascending=False)
```

This makes the API response near-instant — all heavy computation already done by the upstream pipeline job.

### 4. Deploy via Databricks Apps

The Flask app deploys to Databricks Apps with no code changes. `index.html` points to the same `/api/scenario/<state>` URL structure. The only addition needed is a `app.yaml` manifest:

```yaml
command: ["python", "server.py"]
```

### Schema contracts

**`workspace.default.facilities`**

| Column | Type | Notes |
|---|---|---|
| `latitude` | `DOUBLE` | WGS-84 decimal degrees |
| `longitude` | `DOUBLE` | WGS-84 decimal degrees |
| `name` | `STRING` | Facility display name |
| `specialties_cleansed` | `STRING` | Specialty keys matching `SPEC_MAP` |
| `capacity` | `INT` | Nullable |
| `address_stateOrRegion_cleansed` | `STRING` | Must contain state name (e.g. `"West Bengal"`) |

**`workspace.default.natural_events_india_summary`**

| Column | Type | Notes |
|---|---|---|
| `event_name` | `STRING` | |
| `event_type` | `STRING` | Cyclone / Flood / Drought / Earthquake / Tsunami / Landslide |
| `primary_state1`, `primary_state2` | `STRING` | |
| `additional_states_affected1..4` | `STRING` | Wide format — exploded in pipeline |

Everything else — `CANDIDATE_POINTS`, the scoring algorithm, and all map rendering — is independent of the data source and requires no changes.

---

## Data Sources

| File / Table | Origin | Key Fields |
|---|---|---|
| `facilities.csv` | External hospital registry | `latitude`, `longitude`, `name`, `specialties_cleansed`, `capacity`, `address_stateOrRegion_cleansed` |
| `CANDIDATE_POINTS` (in-memory) | Curated real settlements | Named locations with known poverty/isolation constraints — WB: Sundarbans delta; MH: Marathwada + Vidarbha |
| `Natural_events_India.csv` | Curated disaster history | `event_type`, `primary_state1..2`, `additional_states_affected1..4` |
| `nfhs5_district_health_indicators` | NFHS-5 survey (Databricks Delta) | health indicator percentages by district |
| `india_post_pincode_directory` | India Post (Databricks Delta) | `latitude`, `longitude`, `district`, `statename` |
| Protomaps v4 | Self-hosted vector tiles | Base map layers: `earth`, `landcover`, `water`, `roads`, `boundaries`, `places` |
