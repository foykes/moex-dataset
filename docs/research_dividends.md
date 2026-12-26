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

## Reviewed nominal revisions

`reviewed_export` adds a separate reviewed ledger and returns
`reviewed_nominal_v1`. Its source-only capability and incomplete coverage
are deliberate. A positive payment observation does not establish a whole
history, adjusted amounts or a zero-event interval.

Pass the same rows, as-of date and requested codes, plus a local JSON
`ledger`, its independent `expected_sha256` and a `documents` map from
SHA-256 to local evidence path. The ledger is an array of revisions. The
exact fields are in `reviewed.FIELDS` and the synthetic test fixture. It
requires stable instrument and board, dated listing validity and ISIN,
announcement, eligibility, ex-date, register, actual payment, knowledge,
source event and revision IDs, linked source evidence IDs, nominal decimal
text in RUB per raw share, status and supporting documents. Unpaid revisions
must keep payment null. Every document reference needs an HTTPS source URL,
digest and locator. The interpreter checks bytes and structure. A separate
reviewer must inspect document content and approve the ledger digest. A
hash alone cannot demonstrate that the interpretation is correct.

Require agreement within 1e-12 RUB for the same nominal unit, with explicit
review of currency and basis even for missing upstream currencies. Preserve
each correction. Select the latest known revision per instrument and event
before checking cancellation, forecast or payment. Reject duplicate revisions,
same-day knowledge ties, changes of ISIN within a chain and reused evidence
across events. Separate events on the same record date are allowed with
independent evidence. Unassigned same-day candidates block realization.
The view is for retrospective reconciliation. Reconstruct the applicable
knowledge set at each historical cutoff separately.

## Open-source check on 2026-12-26

The [Solid depository archive](https://solid.ru/about/depository/revenue/)
contains dated transfer notices. A local sample of 33 numbered notices for
2025 and 2026 yielded 38 security-class amounts. A registration number matched
to the current ISS directory only proposes a candidate. Comparing register
dates and nominal values with non-forecast Dohod rows yielded 27 numerical
matches, three precision differences, two ambiguous same-day amounts, five
unresolved identities or classes and one missing row. Keep the two separate
AKRN amounts on 2025-06-09. Do not equate the notice date to investor cash
credit. Historical identity, verified settlement and publication histories
remain incomplete. No reviewed real cash event was admitted.
