# U04 — dividend contributions and reconciliation

Separate source evidence from a realized-event view. Preserve each supplied file
and row identity, including conflicting amounts, forecasts, duplicate observations,
corrections and cancellations. The generic MOEX `dt` cannot determine entitlement
or payment. A current ticker lookup cannot identify the beneficiary historically.

The first increment is offline. It operates on hash-pinned local files and writes
no legacy exports. Follow the downstream [R01 share-basis policy](https://github.com/foykes/moex-rsi-research/blob/478d2bf/docs/adr/ADR-006-dividend-contract.md).
Unverified data stays `source_only`. Research needs verified eligibility, ex-date,
payment, publication dates, currency, stable identity, revisions and complete coverage.

## Offline review

Use `research_export.dividends.read_contributions(path, family=..., expected_sha256=...)`
with `moex` (legacy `all.csv`) or `dohod` (legacy `all_payments.csv`). Pass the
combined records to `reconcile(rows, as_of=day, requested_tickers=codes)`.
The result is JSON serializable. Keep it separate from realized-event inputs.

- Each evidence ID contains the file digest and logical CSV row number. Preserve
  original fields, including date annotations, independently of parsed values.
- Ticker/date grouping only proposes comparisons. A shared nominal or isolated
  date cannot resolve revisions, special events or a change of security.
- Review flags can overlap. A nominal conflict within one feed warrants review
  even if currency is absent. Cross-feed comparisons require matching explicit
  currency, with legacy RUR normalized to RUB.
- Coverage is presence in the supplied files only, including forecasts.
  Missing rows do not certify a zero. The realized view remains empty even for
  matching candidates until the additional R01 evidence is provided.

Run `python -m pytest -q tests/test_research_dividends.py` to exercise the
offline contract. All test records are synthetic.
