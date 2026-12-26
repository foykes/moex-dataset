# U04 — dividend contributions and reconciliation

Separate source evidence from a realized-event view. Preserve each supplied file
and row identity, including conflicting amounts, forecasts, duplicate observations,
corrections and cancellations. The generic MOEX `dt` cannot determine entitlement
or payment. A current ticker lookup cannot identify the beneficiary historically.

The first increment is offline. It operates on hash-pinned local files and writes
no legacy exports. Follow the downstream [R01 share-basis policy](https://github.com/foykes/moex-rsi-research/blob/478d2bf/docs/adr/ADR-006-dividend-contract.md).
Unverified data stays `source_only`. Research needs verified eligibility, ex-date,
payment, publication dates, currency, stable identity, revisions and complete coverage.
