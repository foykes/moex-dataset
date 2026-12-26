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

## Period coverage and offline releases

Use this source-only path with the two byte-exact copies and external hashes
from the [intake inventory](research_manifest.md). Replace the example request
list with every code in the declared scope, including inactive listings.

```sh
python -m research_export.dividends.export datasets/intake datasets/dividends.json \
  --moex-sha256 "$MOEX_PIN" --dohod-sha256 "$DOHOD_PIN" \
  --as-of 2026-12-25 --tickers AAA BBB
```

Keep the printed export ID separately. `publish` in the export module accepts
the source directory, a fresh path, an as-of date, both source hashes and
the request list. It reads and verifies the sources again. Pass the approved
ledger arguments through `review` for a reviewed release. Only links known
at the cutoff may settle a disputed nominal value.
The document includes all source contributions and may contain future reports.
Use only a reconciled point-in-time view for modeling. Its timestamp is the
packaging time. Only the rest of the document contributes to the ID.
The raw inputs and the JSON stay private and outside Git.

`covered_export` requires every argument of `reviewed_export` except that
`requested` supplies the exact listing intervals in place of a ticker list.
Use `instrument_id`, `board`, `ticker`, `isin` and inclusive `first` and
`last` register dates for each interval. Provide independently reviewed
`coverage` JSON and `expected_coverage_sha256`. The object contains
`as_of`, `ledger_sha256` and `listings`. Each listing has its exact `scope`,
a sorted `event_ids` array and a `proofs` object with `historical_listing`,
`period_inventory` and `revision_history` references in the format above.
The coverage file must exhaust the separate request, including the complete
inventory of events and cancellations. Use a separate as-of ledger containing
only revisions then known.

An empty list can certify a zero only for an externally evidenced interval with
no conflicting or unresolved candidate. Unknown dates and unassigned nominal
observations block certification. A generic dt that differs from the proposed
record date cannot be used to support it. Numerical equality of dates alone
does not establish the field's meaning. A cancelled event still appears in the
inventory. A verified period attests nominal terms only. The downstream project
owns research-share conversion, calendar reconciliation and bundle eligibility.

The expanded December check combined 278 original codes and 109 additional
historical candidates. Of 387 requested codes, 251 lacked any contribution.
The two inputs contain 2,868 records with 203 forecasts. None proves complete
cash timing. The [issuer's 2024 meeting](https://www.sberbank.com/ru/investor-relations/corporate-governance/annual-meeting-2024)
and a [distributed NSD notice](https://www.finproinvest.ru/wp-content/uploads/2024/07/InfoDeponent_20240712_915389_sberbank.pdf)
illustrate a distinction between the last purchase date, record date and
payment deadlines by holder category. A deadline alone cannot justify an
investor cash credit. Source-only capability remains in force for this vintage.
