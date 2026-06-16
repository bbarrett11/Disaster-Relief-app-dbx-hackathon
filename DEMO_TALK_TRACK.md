# Demo Talk Track

---

## Opening

"Right now, cyclone season is active in the Bay of Bengal. India averages four severe cyclones a year. When a storm makes landfall, the question isn't just 'how bad is the damage?' — it's 'which communities were already medically underserved before the storm hit, and where do pop-up clinics and volunteer medical teams need to go right now?' That's the exact question this platform was built to answer — in real time, before the storm clears."

---

## Phase 0 — Scenario Load & Disaster Animation

*[Click West Bengal scenario. Watch the compound score appear and the cyclone animate up from the Bay of Bengal.]*

"We've loaded the West Bengal scenario. The compound vulnerability score — 2.57 out of 5 — was precomputed by our Databricks pipeline. It's a composite of two independent data tracks: historical disaster frequency from state-level event records, and healthcare deficit from NFHS-5 district health indicators covering maternal care, child health, non-communicable diseases, and infrastructure access.

The cyclone track you're watching is an Amphan-class event — 185 km/h sustained winds, Bay of Bengal landfall, exactly the kind of storm that displaced five million people in 2020. The animated cone shows the projected impact corridor. This is Phase 0: orienting the operator to the disaster before we show them the healthcare capacity picture."

---

## Phase 1 — Facility Coverage

*[Click Next. Hospital dots appear across the state.]*

"Now we load the facility layer. Every dot is a mapped hospital or clinic colored by specialty — orange for emergency medicine, pink for obstetrics and gynecology, blue for cardiology, green for oncology.

West Bengal has over 200 mapped facilities in our database. But distribution is highly uneven — heavily concentrated around Kolkata and the urban belt. Look south at the Sundarbans delta: that thin scatter of dots represents the entire healthcare capacity for over four million people accessible mainly by boat. These communities weren't well-served before the storm. Now, with supply routes disrupted and demand surging, those capacity constraints become critical."

---

## Phase 2 — Medical Deserts

*[Click Next. Desert zones appear. Map flies to the impact corridor.]*

"This is the core insight. The shaded zones are medical deserts — areas where a 15-mile service radius contains zero specialists in that category. Our API ran the Haversine formula across every settlement in the impact corridor against the full facility database.

In the active storm zone: dozens of cardiology deserts, obstetrics deserts, emergency medicine deserts. These aren't gaps created by the disaster — they existed before it. The storm doesn't create the constraint. It makes it catastrophic.

When a woman goes into labor in Gosaba after a cyclone makes landfall, there is no OB/GYN within 15 miles in normal times. Now add flooded roads, overwhelmed supply chains, and a surge in trauma cases. That's where a volunteer surgical team or a pop-up maternity clinic has an immediate, measurable impact.

The compound flag in our Databricks pipeline fires when a district hits the top quartile of healthcare deficit AND above median disaster exposure. That's what's highlighted here — the overlap, not just one or the other."

---

## Phase 3 — Optimal Deployment Sites

*[Click Next. Six gold pins drop. Map flies to their centroid.]*

"Now the platform goes from diagnosis to prescription. We need to direct six emergency field deployments — pop-up clinics, volunteer teams, mobile units. Where, exactly?

Each candidate is a real named settlement — Gosaba, Basanti, Sagar Island, Kultali. The algorithm scores each one on three independent axes simultaneously.

First: desert severity — how many of the three critical specialties are completely absent within 15 miles. Any candidate missing fewer than two gets filtered out; partial gaps don't justify a deployment.

Second: isolation weight — straight-line distance in miles to the nearest facility of any kind. Farther means the population has fewer alternatives and less ability to self-evacuate to care.

Third: exposure weight — proximity to the cyclone track waypoints. Communities near the epicenter face the greatest surge in demand and the most disrupted access to whatever capacity does exist elsewhere.

The six final sites are selected with a 10-mile minimum spacing, so deployments are distributed across the corridor rather than clustering at a single hotspot.

*[Point to the top pin.]*

Top recommendation: Gosaba. Three missing critical specialties within 15 miles. Fifty-two miles to the nearest facility of any kind. Directly in the storm path. That's where the first volunteer surgical team deploys.

The algorithm made that call in under a second. A coordinator doing this manually with spreadsheets takes three days — and the first 72 hours are when it matters most."

---

## The Databricks Stack

"Everything you just saw runs on Databricks end to end.

The upstream PySpark notebook joins disaster history with NFHS-5 indicators, computes compound vulnerability scores, and writes results to Delta tables. The top five flagged districts get passed to Llama 3.1 70B through Databricks Foundation Models — it generates a four-sentence operational briefing for each one: the deficit severity, the seasonal risk window, the recommended intervention type, and a concrete funding ask.

The Flask API is deployed as a Databricks App, reading directly from those Delta tables. The frontend is a single HTML file — MapLibre GL with Protomaps vector tiles — so there's no separate CDN or build pipeline. The whole stack deploys with one command: `databricks bundle deploy`."

---

## Close

"In a real response scenario, an emergency operations center gets this on screen 30 seconds after a storm makes landfall. Volunteer team staging orders go out before the flood waters peak. That's the difference this platform makes — not better data, but faster decisions from the data that already exists."
