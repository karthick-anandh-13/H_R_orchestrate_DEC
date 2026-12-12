# Campaign Decision Engine

Deterministic Python implementation for HackerRank Orchestrate December 2026 — **Are the Campaigns Working?**

## Files

- `main.py` — reads the supplied CSV/SQLite evidence, creates `output.csv`, and writes one structured decision trace per scored case to `code/traces/scored_run.jsonl`.
- `evaluation/main.py` — independently checks output contract, coverage, budget reconciliation, allocation eligibility, aggregate scope and ad limits, capacity, metric status, and evidence source IDs.
- `evaluation/evaluation.md` — generated per-case evaluation verdicts.
- `evaluation/usage_report.md` — full-run model/token/cost accounting.
- `traces/scored_run.jsonl` — deterministic per-case decision trace records (not an exported coding-agent conversation trace).
- `tests/test_campaign_engine.py` — allocation-rule and sample-reference regression tests.

## Requirements

Python 3.10 or later and Pillow (`python -m pip install -r code/requirements.txt`). Pillow is used to verify explicit image-tone restrictions in active ad limits.

The repository must have the supplied `dataset/` folder at its root. Do not rename the input files or modify the supplied kickoff data.

## Run

From the repository root:

```bash
python -m unittest discover -s code/tests -v
python code/main.py
python code/evaluation/main.py
```

The first command runs the regression suite. The second generates root-level `output.csv` and `code/traces/scored_run.jsonl`. The third writes `code/evaluation/evaluation.md` and exits non-zero if an automated check fails.

## Decision approach

1. Select scopes belonging to the request and explicitly marked eligible.
2. Join scope deliveries to the ad catalog. Only campaign-source ads from the requested campaign are allocation candidates; peer ads are not funded.
3. Use delivery dates and report publication/settlement dates to respect the request's `as_of` cutoff.
4. Match the exact requested qualifying event at the `outcome` stage. Preserve pending, unavailable, and partial-window distinctions rather than treating missing data as zero.
5. Aggregate secondary numerator/denominator counts before evaluating the requested operator and limit. A partially observed aggregate is not treated as a confirmed pass.
6. Rank confirmed candidates for the requested objective. Enforce the aggregate scope cap and the latest advertisement-specific spend/capacity limit that is both effective and reported by `as_of`. Allow multiple ads in one scope and the same ad across scopes. Unsupported budget remains unallocated.
7. Cite delivery, outcome, secondary, active limit, video-segment, and completed comparison source IDs when those records are used.
8. Report completed A/B arms and their observed metrics. Do not attribute a specific creative effect unless the recorded design identifies the changed element.

## Comparisons and creative evidence

Completed A/B records are joined by `delivery_id`, grouped by `comparison_id` and `arm_id`, and summarized with spend, qualifying outcomes/cost per outcome, and the requested secondary rate when the reports are settled. Timestamped video segment records can support a specific creative test suggestion; the recommendation is a hypothesis to validate against qualifying outcomes and the secondary limit, not proof that the segment causes better business results.

## Known limitations to review before final submission

- The supplied `ad_limits.sqlite` has 792 rows. The engine selects a limit only when both `effective_on` and `reported_on` are on or before `as_of`, then enforces its spend cap and any remaining-capacity limit using the observed qualifying-outcome rate.
- Ten scored net-value cases refer to signed contribution amounts that are absent from the supplied requests and campaign files. They remain unallocated with an explicit missing-evidence rationale; no contribution values are inferred.
- Completed A/B comparisons are summarized when both arms are represented in eligible campaign delivery evidence. A proposed comparison is generated only when the request gives a clear single change and test context; per-arm prices are checked against post-rollout budget. Test-result deadline feasibility is not inferred without explicit timing inputs.
- Creative suggestions use timestamped video-segment metrics when available. Pillow verifies broad light/dark product-image constraints only when an active limit explicitly requires them. The implementation does not perform general computer-vision/audio inspection of every image or video asset, and it does not fully parse every narrative creative brief.
- Automated checks and the 37 worked sample allocations do not establish that the 500 scored decisions are globally optimal, fully judge semantic recommendation quality, or replace the official challenge scorer. No overall accuracy percentage is claimed without an independent scored evaluation set.

Treat this as a reproducible, evaluated baseline rather than a guarantee of full challenge-score completeness. Review `evaluation/evaluation.md` alongside the challenge's scoring criteria and resolve the limitations above before final submission.

## Reproducibility

The engine is deterministic for fixed input files and Python behavior. No random sampling, network calls, or LLM inference is used. Model calls/tokens/cost are therefore zero. The generated trace file records the candidate counts, selected allocations, and evidence IDs per case; it is not a substitute for the separately requested export of coding-agent session history.
