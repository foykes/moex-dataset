# U03 — source decision for adjusted research prices

## Decision on 2026-12-26

**Blocked for a strict export.** [U01](https://github.com/foykes/moex-dataset/pull/3)
established the source gaps. The new read-only observation below confirms a partial
source of share ratios. It cannot certify the full daily window or the identity of
each historical listing. Legacy daily OHLC and `RSI14` remain unchanged.

## Evidence and limits

- [ISS splits](https://iss.moex.com/iss/statistics/engines/stock/splits.json) returned
  58 rows for 57 security codes, dated 2018-12-12 through 2026-11-20. The response
  has one `splits` block with `tradedate, secid, before, after` and no cursor,
  event revisions, announcement timestamps, historical identifier or completeness
  declaration. Raw response SHA-256
  `749825167ecef5d46a7886bb1a202ead6c7e5e9fabd4589690c7d277c82f330c`.
- The [GMKN-specific response](https://iss.moex.com/iss/statistics/engines/stock/splits/GMKN.json)
  corroborates the 1 to 100 conversion. VTBR provides an opposite-direction case
  (5,000 to 1). Nine rows intersect the 278-code reload selection by ticker alone.
  This diagnostic is insufficient for mapping across renames, listing changes,
  conversions, mergers or identifier reuse.
- The requested history starts in 1997. No official proof of earlier zero-event
  coverage, complete noncash actions or price history already adjusted by the provider
  was supplied. The ISS candles resource is market-scoped and the exports do not
  identify the board or the share basis of every row. An additional adjustment of an
  already adjusted candle would double count a split.
- Keep immutable source bytes, capture timestamps and revisions locally. Public access
  does not establish redistribution or retention rights. Confirm the applicable MOEX
  and corporate-action provider terms before copying an archive outside the project.

## Independent scale check on 2026-12-26

Compare the last observed close strictly before each event and the first subsequent
open (including the effective date) against the dated TQBR history, session 3.
Request `/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{SECID}.json`
with `from` and `till` set to those two observations, retaining the cursor and all
rows, including days with no trades. Require one matching board/date row at
each endpoint and the cursor total to equal the decoded row count. The nine
responses cover 55 board rows. SHA-256 receipts and response bytes stay local.

| Code | Prior session | First session after conversion | Before / after |
|---|---|---|---|
| ROLO | 2023-01-10 | 2023-01-19 | 1 / 10 |
| GEMA | 2024-02-01 | 2024-02-08 | 1 / 10 |
| TRNFP | 2024-02-14 | 2024-02-21 | 1 / 100 |
| GMKN | 2024-04-01 | 2024-04-08 | 1 / 100 |
| VTBR | 2024-07-08 | 2024-07-15 | 5000 / 1 |
| PLZL | 2025-03-21 | 2025-03-27 | 1 / 10 |
| URKZ | 2025-07-29 | 2025-08-05 | 1 / 100 |
| KOGK | 2025-08-08 | 2025-08-15 | 1 / 100 |
| T | 2026-04-10 | 2026-04-17 | 1 / 10 |

All nine exported prior closes agree with board close multiplied by the published
ratio (relative tolerance `1e-8`). All nine following opens match board open without
scaling. The exchange identifies [GMKN](https://www.moex.com/n68799?nt=111) and
[VTBR](https://www.moex.com/n71135?nt=101) at resumption. This corroborates the
scale change in both directions. It does not establish a continuous listing map
or the basis of other prices, volumes or payouts.

**Reject the current candles as raw execution history.** Do not apply a second
split factor to these observations or pair them with nominal cash per old share.
Separate the as-traded board history (including predecessor boards and historical
lots) from the adjusted series. To lift the block require a dated listing chain,
a complete action ledger including negative coverage, original as-traded fields
and a provider description or independent reconciliation of the adjustment basis
across the entire release. Reaudit U01, including the volume and turnover units.
A narrower verified range must receive a new version and explicit coverage.

## Longer comparison

Repeat the dated comparison at a daily frequency from the later of
2018-12-12 and each TQBR history start through 2026-12-25. The 172 cursor
pages contain 16,670 unique board/date records, all session 3. Demand unique
dates, contiguous page offsets, a stable total and a complete final page.
Compare the original market candles with positive full OHLC on both sides,
with relative tolerance 1e-8 and absolute tolerance 1e-10.

| Sample | Comparable dates across codes | All OHLC at expected ratio | Close at ratio | Volume unchanged |
|---|---:|---:|---:|---:|
| Before conversion | 11,184 | 11,142 | 11,183 | 11,141 |
| On or after conversion | 5,105 | 4,572 | 5,101 | 4,567 |

The expected ratio after conversion is one. Before conversion no complete
OHLC tuple matched the unscaled history and no volume matched the inverse
ratio. Treat price and quantity units separately. Five close discrepancies
all occurred on 2025-04-10 for GMKN, PLZL, T, TRNFP and VTBR. A further
1,162 ticker dates occur only in candles, including 1,126 weekend dates.
Do not equate the two session calendars or silently drop those rows.
This comparison is evidence about the nine cases only.

## Session and identity reconciliation for the ten-year target

For all five discrepant closes, request each TQBR history row separately
by `tradingsession` on 2025-04-10 and inspect the returned session number.
Requests for 0, 1, 2 and 3 returned their respective session. A request
for 4 returned 3 again, so a response cannot establish the requested
scope from its URL alone. Preserve each raw response and digest locally.

The candles ending at 19:04:15 match the aggregate of sessions 0 and 1
in all five cases. Use the first open, highest high, lowest low and last
close, multiplying T prices by its later conversion ratio of 0.1. Sum
unscaled quantities and turnovers. Aggregating sessions 0, 1 and 2
recovers the session 3 volume in all five cases. Session 3 includes a
different close in every case. This explains the discrepancy without
editing a source observation. It does not define a universal session
rule. MOEX also describes [additional weekend sessions](https://www.moex.com/n88858)
as part of the next trading day. Require an effective-dated session
calendar before treating candle dates as exchange trade dates.

The [TQBR listing history](https://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/listing.json)
returned 729 distinct codes across eight nonempty pages and an empty
terminator. Filter the actual history ranges locally. Of 640 codes
overlapping 2016-12-26 through 2026-12-25, 119 have no match in the
current market catalogue. This count includes other security types
before classification. The earlier MTQR check asked the stock engine and
returned no rows. [U01B](research_export_audit.md#u01b-board-specific-check)
found a separate OTC listing and daily history. Neither the engine change
nor matching tickers authorizes a splice or a shared adjustment basis. The
[code change file](https://iss.moex.com/iss/history/engines/stock/markets/shares/securities/changeover.json)
has nine changes in that interval touching the 278-code request.
Ticker equality cannot establish continuity, even over ten years.
Requesting only dates before the first reported split still returned
the same 58 split records, with no attestation of earlier coverage.
The narrower target therefore retains the source block.

## Required transformation after evidence is available

Use a verified effective-dated listing map (stable ID and board) and a versioned action
ledger with complete period coverage and knowledge timestamps. Document the historical
cutoff and basis. For a raw pre-event price expressed per old share, the conversion to
the new share unit multiplies by `before / after`. Apply the same cumulative factor to
open, high, low and close. A cash dividend must never change this factor. A ticker rename
preserves state only for the same verified listing. A genuinely new instrument starts
a new history. Never infer events from price jumps or backfill current ticker metadata.

Follow [R02](https://github.com/foykes/moex-rsi-research/blob/478d2bf/docs/adr/ADR-008-supplied-rsi14.md).
Preserve the supplied legacy `RSI14` and all raw columns. Produce a distinct
`RSI14_RESEARCH` on verified adjusted close by stable listing and increasing session,
with 14 initial nulls, a pinned TA-Lib version and documented precision. Reject mixed
versions or unsupported histories. Validate split and reverse split examples, cash
exclusion, a rename and ticker reuse before accepting a real bundle. Until the source
conditions pass, emit no placeholder factors or adjusted columns.
