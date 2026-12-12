# Full-run usage and validation report

## Run facts

- Output regenerated: 2026-12-12 23:04 (+05:30).
- Execution model: deterministic local Python program; no LLM/API inference calls.
- Scored requests and decision trace records: 500 / 500.
- Fully allocated / partially allocated / fully unallocated cases: 369 / 120 / 11.
- Allocated budget: $62,405.00 of $70,136.00 requested.
- External model calls, model tokens, and model inference cost: 0, 0, and $0.00.
- Runtime dependencies: Python standard library and Pillow (`Pillow>=11,<14`) for image checks.

## Validation results

- Automated integrity and constraint checks: 500 passed, 0 failed.
- Supplied worked allocation references: 37 / 37 exact matches.
- Priced A/B feasibility references: 2 / 2 matches.
- Regression tests: 15 passed; changed Python modules compile successfully.
- Compared with the preserved prior output: fully unallocated cases decreased from 53 to 11; 42 cases gained funding, and no previously funded case became fully unallocated. The output header and all 500 case IDs are unchanged.

These are integrity, regression, and supplied-reference results, not an independent 500-case decision-accuracy score or an official evaluator result. No claim of 90% accuracy is made.

## Unallocated decisions and limitations

Ten net-value requests remain unallocated because the supplied files contain no signed contribution amounts for the required ads: `case_59`, `case_145`, `case_245`, `case_282`, `case_291`, `case_343`, `case_346`, `case_470`, `case_518`, and `case_626`. The engine does not infer or fabricate these values. `case_429` remains unallocated because its candidate placements do not meet the requested first-attempt routing threshold.

The supplied worked examples cover only the included reference cases. Broader creative quality and experiment-design semantics still need review against an independent or official evaluation set. Test-result deadline feasibility is not inferred without explicit timing inputs.

## Accounting note

The engine reads supplied CSV/SQLite evidence, computes metrics and allocations, and writes the scored output and structured per-case traces. Since no model endpoint is called, model tokens and inference cost are zero. This does not include electricity, local compute, or human effort.

## Reproduction

From the repository root:

```bash
python code/main.py
python code/evaluation/main.py
python -m unittest discover -s code\tests -v
```
