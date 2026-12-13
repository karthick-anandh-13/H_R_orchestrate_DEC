# Campaign Decision Engine

Deterministic Python implementation for HackerRank Orchestrate December 2026 — **Are the Campaigns Working?**

## Files

- `main.py` — runs a bounded, local evidence-agent workflow, enforces the deterministic campaign policy, creates `output.csv`, and writes one structured workflow trace per scored case to `code/traces/scored_run.jsonl`.
- `evaluation/main.py` — independently checks the output contract, coverage, budget reconciliation, allocation eligibility, aggregate scope and ad limits, capacity, report cutoffs/windows, request deadlines and allocation constraints, signed financial provenance, positive projected net value, evidence IDs, tool traces, and decision-validation results.
- `evaluation/evaluation.md` — generated per-case evaluation verdicts.
- `evaluation/usage_report.md` — full-run model/token/cost accounting.
- `traces/scored_run.jsonl` — deterministic per-case decision trace records (not an exported coding-agent conversation trace).
- `tests/test_campaign_engine.py` and `tests/test_data_pipeline.py` — allocation, sample-reference, SQLite pipeline, and EDA regression tests.

## Requirements

Python 3.10 or later and the packages in `requirements.txt` (`python -m pip install -r code/requirements.txt`). Pillow is used to verify explicit image-tone restrictions in active ad limits. Pandas, NumPy, Matplotlib, and Seaborn support the local SQLite data pipeline and EDA reports.

The repository must have the supplied `dataset/` folder at its root. Do not rename the input files or modify the supplied kickoff data.

## Run

From the repository root:

```bash
python -m unittest discover -s code\tests -v
python code\main.py
python code\evaluation\main.py
```

The first command runs the regression suite. The second generates root-level `output.csv` and `code/traces/scored_run.jsonl`. The third writes `code/evaluation/evaluation.md` and exits non-zero if an automated check fails.

## SQLite data engineering and EDA

The reusable pipeline reads the supplied SQLite databases read-only and discovers CSV/JSON/JSONL inputs, campaign briefs, and media metadata. It builds a separate, disposable warehouse under the ignored root `artifacts/` directory; original `dataset/` files are never altered.

Run ELT (the default): raw source records are loaded first, then validated, normalized, and materialized as processed tables.

```powershell
python code\data_pipeline\pipeline.py --mode elt
```

Run ETL (validate and normalize during extraction before loading):

```powershell
python code\data_pipeline\pipeline.py --mode etl
```

Both modes are idempotent and compare source hashes to skip unchanged inputs. `--force` re-reads all sources; changed record versions remain in the raw/history layers. The SQLite warehouse holds `raw_records`, current `stg_records`, typed processed fact/dimension tables, source manifests/versions, lineage, quality findings, and pipeline run history. Invalid or suspicious records remain in raw/staging with findings; they are not silently discarded.

Generate cutoff-aware analysis and visualizations after a successful pipeline run:

```powershell
python code\data_pipeline\eda.py
```

Reports are written under `artifacts\data_quality\` and `artifacts\eda\`, including JSON/Markdown quality and EDA reports, CSV summaries, and PNG charts. EDA excludes supplied sample requests and reference/output files from scored analytics, selects delivery/outcome/secondary evidence by each request's `as_of`, and records late reports rather than treating them as confirmed. Descriptive summaries never override deterministic allocation policy. The agent may retrieve a current, case-specific EDA summary as non-determinative context; stale summaries are rejected.

Creative asset indexing records hashes, dimensions, and file metadata where available. It does not claim semantic image/video interpretation; video decoding and general semantic media analysis remain unsupported.

## Decision approach

1. Select scopes belonging to the request and explicitly marked eligible.
2. Join scope deliveries to the ad catalog. Only campaign-source ads from the requested campaign are allocation candidates; peer ads are not funded.
3. Use delivery dates and report publication/settlement dates to respect the request's `as_of` cutoff.
4. Match the exact requested qualifying event at the `outcome` stage. Preserve pending, unavailable, and partial-window distinctions rather than treating missing data as zero.
5. Aggregate secondary numerator/denominator counts before evaluating the requested operator and limit. A partially observed aggregate is not treated as a confirmed pass.
6. Rank confirmed candidates for the requested objective. Enforce the aggregate scope cap and the latest advertisement-specific spend/capacity limit that is both effective and reported by `as_of`. Allow multiple ads in one scope and the same ad across scopes. Unsupported budget remains unallocated.
7. Dynamically retrieve only applicable campaign briefs, scopes, historical results, secondary reports, signed economics, ad limits, creative metadata, A/B tests, named peer creative, and explicitly referenced deliveries. Bound each case to 12 tool calls with a three-second timeout, prevent duplicate tool calls, and preserve explicit failures in its trace.
8. Inspect explicitly named delivery records and cutoff-valid outcome/secondary reports. Keep peer ads as contextual creative evidence only; never use them as fundable campaign ads.
9. Independently validate the proposed allocations against budget reconciliation, scope/ad caps, capacity, eligibility, primary/secondary evidence, and output evidence source IDs.
10. Cite delivery, outcome, secondary, active limit, video-segment, brief, peer-ad, explicit-reference, and completed-comparison source IDs when those records are used.
11. Report completed A/B arms and their observed metrics. Do not attribute a specific creative effect unless the recorded design identifies the changed element.

## Comparisons and creative evidence

Completed A/B records are joined by `delivery_id`, grouped by `comparison_id` and `arm_id`, and summarized with spend, qualifying outcomes/cost per outcome, and the requested secondary rate when the reports are settled. Named delivery references are checked against the exact delivery, cutoff-valid reports, campaign, and request scopes; they remain contextual and do not bypass allocation policy. When a request names a peer brand and asks about its creative, the workflow retrieves the actual catalog copy and records it as peer-only evidence. Timestamped video segment records can support a specific creative test suggestion; the recommendation is a hypothesis to validate against qualifying outcomes and the secondary limit, not proof that the segment causes better business results.

## Known limitations to review before final submission

- The supplied `ad_limits.sqlite` has 792 rows. The engine selects a limit only when both `effective_on` and `reported_on` are on or before `as_of`, then enforces its spend cap and any remaining-capacity limit using the observed qualifying-outcome rate.
- Net-value evidence formerly flagged as missing is now recovered only from signed request terms or approved `ad_limits` records that are effective and published by `as_of`. The previously listed case IDs `case_36`, `case_59`, `case_145`, `case_245`, `case_282`, `case_291`, `case_343`, `case_346`, `case_470`, `case_518`, and `case_626` all have supported contribution values in the final run. `case_36` is supported directly by request terms; the other listed cases use signed limit records. Ten of these eleven cases are allocated. `case_470` remains unallocated because its projected net value after media cost is non-positive, not because contribution evidence is missing. All 52 net-value requests have confirmed financial-evaluation status in the generated metrics.
- Completed A/B comparisons are summarized when both arms are represented in eligible campaign delivery evidence. A proposed comparison is generated only when the request gives a clear single change and test context; per-arm prices are checked against post-rollout budget. Test-result deadline feasibility is not inferred without explicit timing inputs.
- The workflow is a local, deterministic tool-using agent; it does not call an LLM or claim generative reasoning. Creative suggestions use actual ad copy, timestamped video-segment metrics, and Pillow-based pixel-tone checks where relevant. General image/video semantic or audio inspection is unavailable: images are limited to metadata and explicit tone checks, and video frames are not decoded. The workflow records these limitations instead of inferring visual content.
- Automated checks and the 37 worked sample allocations do not establish that the 500 scored decisions are globally optimal, fully judge semantic recommendation quality, or replace the official challenge scorer. No overall accuracy percentage is claimed without an independent scored evaluation set.

Treat this as a reproducible, evaluated baseline rather than a guarantee of full challenge-score completeness. Review `evaluation/evaluation.md` alongside the challenge's scoring criteria and resolve the limitations above before final submission.

## Reproducibility

Allocation decisions and `output.csv` are deterministic for fixed input files and Python behavior. No random sampling, network calls, or LLM inference is used. Model calls/tokens/cost are therefore zero. Scored traces also record measured `duration_ms` values, so the trace file itself is not byte-for-byte deterministic. Each trace records request understanding, dynamically selected tools and their source IDs, unresolved evidence, the allocation, and independent validation; it is not a substitute for the separately requested export of coding-agent session history.
