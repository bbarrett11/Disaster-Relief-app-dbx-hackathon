# Elevator Pitch (60 seconds)

When a disaster strikes, the hardest-hit communities are the ones that were already medical deserts before the storm. Some communities have only one cardiologist for dozens of miles and only slim OB/GYN facilities available, no emergency physicians. If they become cut off by a major event or natural disaster, these communities can become overwhelmed and invisible to the response effort.

We have developed a tool that NGOs, volunteers, and government agencies can use to better understand which communities are underserved and directly impacted by the path of disaster — directly or indirectly. The platform maps where the capacity constraints are worst, where specialists are absent, and where a pop-up clinic or volunteer medical team would serve the greatest need.

In under 30 seconds it identifies the medical deserts inside a forecasted or imminent impact zone and scores every candidate deployment location on three factors simultaneously:
- How many critical specialties are missing?
- How isolated is the population from any care?
- How close are they to the disaster epicenter?

The output is a ranked list of top-priority sites for field hospitals or volunteer deployment that teams can act on immediately.

It runs live on Databricks Apps, backed by Delta tables and LLM-generated district briefings. We join India's national health survey (NFHS-5) with historical disaster exposure data from news feeds, third-party sources, and weather feeds to compute compound vulnerability scores and identify places that are at risk and impacted by events in real time.
