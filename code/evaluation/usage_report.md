# Full-run usage and validation report

## Run facts

- Output generated from the actual decision engine: 2026-12-13.
- Scored requests / output rows / structured workflow traces: 500 / 500 / 500.
- Fully allocated / partially allocated / fully unallocated: 368 / 130 / 2.
- Allocated budget: $63,619.00 of $70,136.00 requested; unallocated: $6,517.00.
- External model/API calls, model tokens, and inference cost: 0 / 0 / $0.00.
- Local agent tool calls: 4,390 across 500 cases; no tool errors or timeouts. Each case is bounded to 12 calls with a 3-second timeout.
- Explicit delivery references requested and represented in the output: 57.
- Runtime dependencies: Python standard library, Pillow, pandas, NumPy, Matplotlib, and Seaborn as declared in `requirements.txt`.

## Verified validation results

- Output integrity and policy evaluator: 500 passed, 0 failed.
- Regression suite: 43 passed (30 campaign-engine tests and 13 SQLite pipeline/EDA tests).
- Supplied worked allocation references: 37 / 37 exact allocation/residual matches.
- Priced A/B feasibility references: 2 / 2 matches.
- Output has 500 unique case IDs, the required eight-column header, valid JSON fields, reconciled budgets, and 500 structured traces.
- Evidence references checked: 6,577. Output decisions cite existing source IDs; evaluator checks cutoff-valid report citations and requested primary/secondary windows.
- Both ELT and ETL completed over 131 discovered source files and 12,668 records. Each mode validated and processed all 12,668 records, with 0 invalid staged records; the runs detected 0 changed files.
- EDA completed with 1,117 cutoff-valid delivery rows and four visualizations: campaign outcomes, market spend, data missingness, and observed spend vs. budget. The pipeline reported 28 informational findings and no invalid records.
- Compared with the preserved pre-integration output, allocation pair/amount/residual decisions changed in 21 cases. Fully unallocated cases decreased from 11 to 2; allocated budget increased by $1,214.00 and residual budget decreased by $1,214.00. The final comparison is against the preserved repository output, not an independent ground-truth set.
- The final `output.csv` SHA-256 matched across two runs after the EDA refresh. Trace records include observed `duration_ms` values, so the JSONL trace file is not expected to be byte-for-byte identical between runs.
- The previous lists of potentially missing net-value contribution evidence included `case_36`, `case_59`, `case_145`, `case_245`, `case_282`, `case_291`, `case_343`, `case_346`, `case_470`, `case_518`, and `case_626`. All now have confirmed financial-evaluation status. `case_36` uses signed per-ad contribution terms in its request; the other listed cases use approved, cutoff-valid signed account terms in `ad_limits`. Ten of these eleven cases are allocated. `case_470` remains unallocated because its projected whole-outcome net value after media cost is non-positive, not because evidence is missing.
- This is an automated integrity/policy evaluation and a comparison against supplied worked examples. It is not an independent 500-case decision-accuracy score or the official challenge score. No claim of above-90% accuracy is made; no independent ground-truth evaluation dataset was available.

## Remaining limitations

- The final output still has two fully unallocated cases: `case_429` fails its requested secondary limit, and `case_470` has supported financial terms but no positive projected net value after media cost. These decisions are documented in the per-case evaluation.
- Completed A/B comparisons are summarized when both arms are represented in eligible campaign delivery evidence. Test-result deadline feasibility is not inferred without explicit timing inputs.
- The local agent is deterministic and tool-using; it does not call an LLM or claim generative reasoning. Image/video semantic analysis is unavailable: image checks are limited to metadata and explicit tone restrictions, and video frames are not decoded. Recommendations use actual ad copy and timestamped segment metrics where available and do not claim unsupported causal effects.
- Automated checks and the 37 supplied worked examples do not prove global optimality, fully judge semantic recommendation quality, or replace the official challenge evaluator.

## Reproducibility

From the repository root:

```powershell
python code\main.py
python code\evaluation\main.py
python -m unittest discover -s code\tests -v
```

`evaluation.md` contains one automated verdict and decision rationale for each scored case. The JSONL trace records the tools selected and called, source IDs, tool result summaries, unresolved evidence, allocation proposal, and independent validation for each case.
