# Versioned offline export inventory

Use this optional command after preparing the five exact CSV copies from
[U01](research_export_audit.md). Run from the repository root with a local
folder containing `daily.csv`, `instruments.csv`, `dates.csv`, `moex.csv`
and `dohod.csv`. The files are the long daily history, current selection,
ticker date reference and two uncombined dividend contributions.

```sh
python -m research_export.manifest datasets/intake datasets/upstream_manifest.json
```

An optional `--daily-commit` records the producer revision for daily rows only.
Supply it only with independent provenance. `--talib-version` supplies the
documented calculation version. Omission leaves these values unknown.
The command neither calls a provider nor imports the collectors.
It never rewrites an existing manifest. To verify the original five inputs
later, pass `--verify` and the independently saved export ID with the same
source declarations.

```sh
python -m research_export.manifest datasets/intake datasets/upstream_manifest.json --verify "$EXPORT_ID"
```

The v1 document has S01-compatible `files` entries with SHA-256, byte length,
rows, literal columns and first/last dates. `evidence` binds relative names,
schema variants, distinct ticker counts, forecast markers and date semantics.
For example, one synthetic ABC row on 2020-01-03 yields one daily ticker
and identical first and last dates regardless of the directory name.
The actual copy time is audit metadata. All other declarations participate
in the export ID. Save that ID separately from the input directory.
The consumer still hashes every source independently.

This is inventory only. Blank and missing RSI, incomplete listings, unsettled
dividends, source price defects and adjustment uncertainty prevent any promotion.
The current watch list does not prove a historical tradable universe.
Do not commit data or manifests.
