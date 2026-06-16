# About — Devpost Submission

---

## Inspiration

Every major disaster triggers the same delayed response: NGOs, volunteer coordinators, and government agencies spend the first 48 to 72 hours manually piecing together which communities were hit hardest and where to direct medical teams, pop-up clinics, and mobile units. By the time that picture is assembled, the critical first-response window has already closed.

The harder problem isn't locating hospitals — it's identifying communities that had almost no specialist capacity before the disaster and now face a surge in demand with disrupted supply routes. A cyclone doesn't create a cardiology desert in the Sundarbans. It makes an existing one catastrophic. Those communities were already underserved. The disaster just made them invisible to the response effort.

The data to answer that question already exists. India's NFHS-5 survey covers healthcare indicators for every district in the country. Historical disaster records and weather feeds provide exposure data in near real time. Facility registries with coordinates are publicly available. The problem isn't missing data — it's that no one has joined it into an operational tool that works at disaster speed and puts actionable output in the hands of the people who need it most.

We built this platform because compound vulnerability — the overlap of chronic healthcare underservice and acute disaster exposure — is predictable and pre-computable. Cyclones follow known tracks. Marathwada has been in drought for years. The Sundarbans delta communities are always isolated. A lakehouse is exactly the right tool to precompute that picture, update it in real time as a disaster unfolds, and serve it in seconds to the NGO coordinator or government planner who has to decide where to send help next.

---

## What It Does

The platform is a mission-control tool for NGOs, volunteer coordinators, and government agencies to identify healthcare capacity constraints inside forecasted or active disaster zones — and direct field hospitals, pop-up clinics, and volunteer medical teams to where they will have the greatest impact.

For each state scenario — West Bengal (Amphan-class cyclone) and Maharashtra (compound drought and flood event) — it:

- Displays an animated disaster visualization: cyclone track with impact cone, or heatwave intensity grid
- Maps every hospital and clinic by specialty across the impact region, making existing capacity constraints immediately visible
- Identifies medical deserts: communities where a 15-mile service radius contains zero specialists in emergency medicine, obstetrics and gynecology, cardiology, or oncology — gaps that existed before the disaster and are now critical
- Scores every candidate deployment location on three simultaneous factors — how many critical specialties are missing, how isolated the population is from any care, and how close they are to the disaster epicenter — and returns a ranked list of top-priority deployment sites with plain-language justifications a coordinator can act on immediately

The compound vulnerability score for each scenario is computed by a Databricks PySpark pipeline joining India's NFHS-5 district health indicators with disaster exposure data drawn from historical records, news feeds, third-party sources, and weather feeds — identifying places that are at risk and impacted by events in real time.

---

## How We Built It

**Data pipeline (Databricks + PySpark)**
The upstream notebook reads disaster history from Delta tables, pivots and weights event types (cyclone and flood at 1.5×, drought and landslide at 1.0×, tsunami at 0.5×), and computes a percentile-ranked composite disaster score per state. In parallel, it pulls NFHS-5 district health indicators, computes four deficit domain scores, and joins them on state name. Districts in the top quartile of healthcare deficit and above median disaster exposure are flagged. Results are materialized to Delta tables.

**LLM briefings (Databricks Foundation Models)**
The top five flagged districts are passed to `databricks-meta-llama-3-1-70b-instruct` via MLflow deployments. The prompt provides all four deficit sub-scores and requests a four-sentence operational briefing covering gap severity, seasonal risk window, recommended intervention type, and a concrete funding ask. Output is written to a `compound_vulnerability_narratives` Delta table.

**API server (Flask + Databricks Apps)**
A Flask API reads live from the Delta tables, runs the desert detection and optimal site scoring algorithms on demand, and returns a single JSON payload per scenario. Deployed as a Databricks App — the same code runs locally against CSVs for development, and against Delta tables in production with a one-line swap.

**Scoring algorithm**
The optimal site algorithm scores each candidate settlement as `desert_severity × isolation_weight × exposure_weight`. Desert severity counts missing critical specialties (filtered to candidates with at least 2 absent). Isolation weight is straight-line miles to the nearest any facility. Exposure weight is `max(1.0, 200 / (epicenter_distance_mi + 1))` — capped to prevent zero-weighting distant but still-affected areas. Sites are selected greedily with 10-mile minimum spacing.

**Frontend (MapLibre GL JS + Protomaps)**
A single self-contained HTML file using MapLibre GL 4.7.1 with Protomaps v4 self-hosted vector tiles. Phase progression animates through disaster, facility coverage, desert overlay, and optimal sites. Includes an offline fallback with embedded inline data if the API is unreachable.

---

## Challenges We Ran Into

**Coordinate system mismatches.** GeoJSON uses `[longitude, latitude]` order; most data sources use `[latitude, longitude]`. Getting the cyclone track, facility dots, and heatwave grid all consistent required careful attention at every layer boundary — a silent bug here puts hospital pins in the ocean.

**Joining district-level health data to state-level disaster scores.** NFHS-5 is structured by district; disaster history is aggregated by state. The join requires a reliable state name in the district table, but naming conventions vary across data sources (diacritics, abbreviations, case differences). We built a cleaning step to normalize names before joining.

**Making the scoring algorithm geographically fair.** A naive composite score clusters all deployment recommendations in the single worst-hit area. The 10-mile greedy deduplication step and the impact corridor filter for West Bengal were both necessary to produce a result that actually distributes field hospitals across the region rather than stacking them at the epicenter.

**Demo-time API latency.** The `load_facilities()` call against a 9.5 MB CSV is synchronous and takes 2–3 seconds on first load. For the Databricks production version reading from a Delta table this is near-instant. Bridging that gap for the local demo required the offline fallback path to be robust enough to be indistinguishable from the live API for demo purposes.

---

## Accomplishments That We're Proud Of

The scoring algorithm producing genuinely defensible recommendations was the hardest thing to get right — and the result is something we'd actually stand behind in a real emergency planning context. The top-ranked site for West Bengal (Gosaba: 3 missing critical specialties, 52 miles to the nearest facility of any kind, directly in the cyclone path) isn't a model artifact. Gosaba is a real Sundarbans island community that was among the hardest-hit and hardest-to-reach areas during Cyclone Amphan — a place where a volunteer surgical team or mobile maternity unit would have had immediate, measurable impact. The algorithm found it independently from first principles.

The end-to-end Databricks integration — PySpark pipeline to Delta tables to LLM briefings to Databricks Apps deployment — working cleanly within the hackathon window was also an accomplishment. The architecture is production-grade: the local development version and the Databricks production version share the same codebase with a single environment-controlled swap.

---

## What We Learned

The most important thing we learned is that compound vulnerability — the overlap of chronic healthcare underservice and acute disaster exposure — is a genuinely different problem from either dimension alone. A district with good specialist coverage that gets hit by a cyclone is a crisis response: surge the existing capacity, reroute supplies, and the system absorbs it. A district with no specialists that gets hit by a cyclone is a humanitarian catastrophe: there is no existing capacity to surge, and pop-up clinics and volunteer teams are not optional — they are the entire response. The data to distinguish those two cases exists; it just isn't routinely joined.

We also learned that the bottleneck in disaster response planning isn't data access — it's data synthesis speed. The NFHS-5 data, the disaster records, the facility registries — all of this is publicly available. The gap is a platform that joins it at operational speed, which is exactly what a Databricks lakehouse enables.

On the technical side: designing a scoring algorithm that is simultaneously data-driven and geographically interpretable required more iteration than expected. An algorithm that produces a number is not useful in an emergency if a planner can't explain why that site was selected. The plain-language justification in each optimal site result — "Algorithm-selected field hospital site — 3 critical specialties absent within 15mi. Nearest any facility: 52mi." — was a deliberate design choice, not an afterthought.

---

## What's Next for DB Hackathon for Good

**Road network integration.** Haversine distance is a proxy for isolation. True isolation in the Sundarbans delta is measured in boat hours, not miles. Integrating OpenStreetMap road and waterway network data into the isolation weight — replacing straight-line distance with travel time — would make the algorithm significantly more accurate in regions with river crossings, flooded roads, or boat-only access.

**Real-time disaster feeds.** The current platform uses historical scenarios. The next version would subscribe to IMD cyclone track forecasts and NDMA flood alerts via API, automatically loading the active scenario for any ongoing disaster. The Databricks pipeline already runs on-demand; connecting it to a live event trigger is an infrastructure change, not an algorithmic one.

**Expanding to all 36 states and union territories.** The current compound vulnerability dataset covers the full country — West Bengal and Maharashtra are demo scenarios, but the pipeline has already scored every district in India. Making all 36 state scenarios available in the platform is a matter of building `STATE_CONFIG` entries and curating candidate settlement lists for each.

**Population density weighting.** The current algorithm treats all desert points equally. Integrating India's 2011 Census subdistrict population data would allow the isolation weight to be multiplied by population at risk — prioritizing dense rural clusters over sparse settlements with the same specialty gap.

**Integration with humanitarian logistics systems.** The optimal site output is currently a map pin with a justification string. The production version would generate a structured deployment order — GPS coordinates, required medical team specialties, estimated resupply interval — formatted for direct input into WHO emergency logistics platforms or NDMA field operations systems.
