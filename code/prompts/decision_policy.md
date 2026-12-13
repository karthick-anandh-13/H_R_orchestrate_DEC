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
- For explicitly named delivery records, retrieve the record and only its cutoff-valid primary/secondary reports. State whether the delivery is campaign-owned and inside an eligible request scope; contextual references never override funding rules.
- Retrieve peer creative only when the request names a peer and the requested analysis needs it. Quote the actual catalog copy, keep peer ads unfundable, and do not infer performance from copy alone.
- Inspect local creative metadata only to the extent supported by available tools. Do not claim semantic image/video review when only image metadata, explicit tone checks, or timestamped video-segment metrics were available.
- Keep evidence investigation bounded and deduplicated. Record timeouts/errors explicitly, then rely on deterministic policy enforcement and independent budget/evidence validation before generating output.
