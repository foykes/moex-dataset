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
