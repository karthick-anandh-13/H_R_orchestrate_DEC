# Deterministic decision policy

- Use `case_id` to retrieve scopes and `campaign_id` to restrict the ad catalog to the requested campaign.
- Allocate only to scopes whose `eligible` value is exactly 1 and campaign-source ads.
- Use `as_of` for delivery, publication, settlement, A/B report, and video-segment evidence.
- Match the exact requested `success_event` at `stage=outcome`.
- Aggregate secondary metric numerators and denominators, then apply the request's exact comparison operator and limit.
- A pending, unavailable, or partial-window metric cannot establish a confirmed secondary pass.
- Optimize the stated objective using its appropriate metric. Use signed per-outcome contribution terms only when present in authoritative request evidence; do not infer missing economics.
- Enforce aggregate scope caps and the latest ad-specific limit that is both effective and reported by `as_of`. Respect zero spend/capacity limits, allow multiple ads per scope when the combined cap permits, and leave unsupported budget unallocated.
- Apply explicit creative/placement compatibility restrictions to the served asset. Do not fund a variant whose verified asset conflicts with the active handoff.
- When a request states a proposed creative change, test slot, and cost, isolate that change, hold audience/placement/offer/CTA fixed where applicable, and compare the total two-arm cost with budget left after rollout.
- Cite the records used and avoid unsupported causal claims from A/B or creative observations.
