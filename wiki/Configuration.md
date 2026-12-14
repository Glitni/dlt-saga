# Configuration Guide

## Hierarchical Configuration

Use the `pipelines:` section of `saga_project.yml` (repo root) to set defaults that apply across multiple pipelines. Individual pipeline configs inherit and can override these defaults.

```mermaid
graph TB
    P["Project defaults<br/><i>saga_project.yml → pipelines:</i>"] --> F["Folder defaults<br/><i>pipelines: → google_sheets:</i>"]
    F --> S["Sub-folder defaults<br/><i>pipelines: → google_sheets: → regional_budget:</i>"]
    S --> C["Pipeline config<br/><i>configs/google_sheets/regional_budget/vest.yml</i>"]

    style C fill:#2d6,stroke:#1a4,color:#fff
    style P fill:#666,stroke:#444,color:#fff
```

**Most specific wins.** A value in the pipeline config overrides folder defaults, which override project defaults.

Nested keys under `pipelines:` are folder scopes when they name an **actual sub-directory** in the config tree — pipeline groups and their subfolders. Any other dict-valued key (`persist_docs`, `historize`, `columns`, …) is treated as a config value, so dict-valued defaults work at every level.

### Merge Syntax

| Syntax | Behaviour | Example |
|--------|-----------|---------|
| `key:` | **Override** — replaces parent value | `tags: ["custom"]` |
| `+key:` | **Inherit** — merges with parent | `+tags: ["extra"]` adds to parent tags |

At folder level and below, `+key:` concatenates and de-duplicates lists (order preserved), gives dicts a **shallow** (one-level) merge where child keys win, and takes the child value for scalars. A nested dict under a merged key replaces its parent wholesale — e.g. `+historize:` merges the block's top-level keys, but a `columns:` map inside it replaces the parent's `columns:` rather than merging per column.

Directly under `pipelines:` there is nothing to merge into yet, so a `+` there is simply stripped: those entries seed the base that the levels below merge against. Writing `+key:` at the top level is harmless but has no effect — use the plain `key:` form.

### Example

```yaml
# saga_project.yml
pipelines:
  tags: ["production"]
  access:
    - "group:data-engineers@example.com"

  google_sheets:                   # = configs/google_sheets/
    adapter: dlt_saga.google_sheets
    +tags: ["sheets"]              # → ["production", "sheets"]
    write_disposition: "replace"

    regional_budget:               # = configs/google_sheets/regional_budget/
      +tags: ["budget"]            # → ["production", "sheets", "budget"]
```

```yaml
# configs/google_sheets/regional_budget/vest.yml
spreadsheet_id: "123ABC"
# Inherits: tags, access, adapter, write_disposition from hierarchy
```

Other ways to avoid repeating yourself: [`dev:` override blocks](#dev-overrides) for environment-specific values, `{{ env_var(...) }}` templating (rendered on `profiles.yml`, `saga_project.yml` and pipeline configs alike, before the merge), target-level `table_format` / `storage_path` defaults in [profiles.yml](Profiles), and standard YAML anchors with `<<:` merge keys within a single file.

## Pipeline Config Reference

### Common Fields (All Source Types)

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | bool | `true` | Master switch — disables both ingest and historize |
| `tags` | list | `[]` | Tags for selector filtering (`saga ingest --select "tag:daily"`). Supports schedule values — see [Scheduling tags](#scheduling-tags) |
| `write_disposition` | string | `"append"` | Controls operations — see below. Always set it explicitly; `saga validate` warns when it is omitted |
| `primary_key` | string/list | — | Primary key column(s) for merge/historize. Created NOT NULL at ingest |
| `nullable_key_columns` | string/list | — | `primary_key` column(s) that may be NULL, for a composite key with a legitimately absent part. Kept nullable at ingest and compared null-safe by historize — see [Composite keys with a NULL part](Historize#composite-keys-with-a-null-part) |
| `min_rows` | int | — | Minimum rows a load must carry. Checked before anything is written; a short load is abandoned with the target left intact and the run failed. Guards `replace` against emptying the table and scd2 against retiring keys that failed to arrive — see [Guarding against short loads](#guarding-against-short-loads-min_rows) |
| `schema_contract` | string/map | — | What a load may change in the table's schema: `evolve` (default), `freeze`, `discard_row` or `discard_value`, for everything or per `tables` / `columns` / `data_type`. See [Freezing the schema](#freezing-the-schema-schema_contract) |
| `failed_pending_packages` | string | `discard_if_safe` | What to do with a load package an earlier run left pending when loading it again fails: `discard_if_safe`, `fail` or `discard`. See [Load packages left pending](#load-packages-left-pending-failed_pending_packages) |
| `loader_file_format` | string | — | File format dlt writes the load in: `parquet` or `jsonl`. Unset uses the destination's default. Needed for nested values on BigQuery. See [Load file format](#load-file-format-loader_file_format) |
| `partition_column` | string | — | BigQuery partition column |
| `cluster_columns` | list | — | BigQuery cluster columns (max 4) |
| `partition_expiration_days` | int | inherited from profile | BigQuery only. Sets `time_partitioning.expiration_ms` on the created table. Honored on first `CREATE TABLE` for both dlt-managed pipelines and `native_load`, and reconciled on every subsequent run — changing or unsetting the value emits `ALTER TABLE ... SET OPTIONS(partition_expiration_days = ...)` against the existing table. Pipeline-level value overrides the profile default. Has no effect on Iceberg tables. |
| `insert_api` | string | — | Databricks-only: `zerobus` (low-latency append) or `copy_into` (default). See [Databricks insert API](#databricks-insert-api) |
| `dataset_name` | string | — | Override default dataset |
| `access` | list | — | BigQuery IAM access (`"group:email"`, `"user:email"`) |
| `columns` | dict | — | Explicit column type hints, plus per-column `description`/`classification` — see [Column Hints](#column-hints) and [Descriptions & Classification](#descriptions--classification) |
| `description` | string | auto-generated | Table description written to the destination — see [Descriptions & Classification](#descriptions--classification) |
| `classification` | list | — | Table-level data-classification labels (governance; distinct from `tags`) — see [Descriptions & Classification](#descriptions--classification) |
| `persist_docs` | dict | `{table: true, columns: false}` | Whether table/column descriptions are written to the destination — see [Descriptions & Classification](#descriptions--classification) |
| `dev_row_limit` | int | — | Consumer-side row cap (set on the profile target). Only shortens extraction for resources that stream lazily; for windowed/incremental sources use `dev:` instead — see [Dev Overrides](#dev-overrides) |
| `dev` | dict | — | Override block applied only in the `dev` environment (and stripped elsewhere) — see [Dev Overrides](#dev-overrides) |
| `task_group` | string | — | Group pipelines to run together in orchestration mode |
| `task_concurrency` | int | — | Most pipelines of this `task_group` running at once, in local and orchestrated runs — see [Limiting concurrency within a task group](#limiting-concurrency-within-a-task-group) |
| `adapter` | string | — | Explicit pipeline implementation binding (e.g., `dlt_saga.api.myservice`) |
| `filters` | list | — | Row-level filters applied during ingest — see [Row Filters](#row-filters) |
| `meta` | dict | — | Free-form user metadata for documentation/governance — see [Custom Metadata](#custom-metadata) |
| `notifications` | dict | — | Per-pipeline notification settings — `slack.mentions` (appended to this pipeline's line), `slack.enabled: false` (left out of Slack digests), `slack.channel` (routed to other channels), `slack.repeat_after_hours` (reminder cadence). See [Slack notifications](#slack-notifications) |

### Recommended property order

Key order doesn't affect behavior, but ordering keys by concern keeps configs scannable and diffs clean. The recommended top-to-bottom order (used by `saga new config`):

0. **Control** — `adapter`, `enabled`, `write_disposition`
1. **Documentation & selection** — `tags`, `description`, `classification`, `meta`, `persist_docs`
2. **Ingest** — source connection/query fields, then incremental logic (`incremental`, `incremental_column`, `initial_value`, `dev`)
3. **Historization & load** — keys (`primary_key`/`merge_key`), `merge_strategy`, `min_rows`, physical-table hints (`partition_column`, `cluster_columns`), `historize`
4. **Schema** — `schema_contract`, `columns`

### Column Hints

The `columns:` map overrides dlt's inferred types and applies before loading. Each key names a column; the value is a hint object with at least `data_type`.

```yaml
columns:
  Oppty_TargetAmount:        # original source name — recommended for CSV/API sources
    data_type: "double"
  oppty_sold_price_sum:      # dlt-normalized name — also works
    data_type: "double"
  period:
    data_type: "date"
```

**Key naming rules:**

Keys are normalized by dlt using snake_case before being matched against the data. Both forms work:

| Form | Example | Works? |
|------|---------|--------|
| Original source name | `Oppty_TargetAmount` | ✅ |
| dlt-normalized snake_case | `oppty_target_amount` | ✅ |
| Simple lowercase (wrong) | `oppty_targetamount` | ❌ ghost column |

dlt splits CamelCase on word boundaries: `TargetAmount` → `target_amount`, `SoldPriceSum` → `sold_price_sum`. A key that is just lowercased without splitting (e.g., `oppty_targetamount`) will not match the actual column and instead creates a separate column in the destination that is always NULL.

### Descriptions & Classification

saga writes human descriptions and lightweight data classification to the warehouse, so documentation and governance labels live in your config (one source of truth in git) and appear on the tables.

- **Table description** — top-level `description:` (overrides the pipeline's auto-generated description). The generated one names the source the table is loaded from, for example `Data from gs://my-bucket/exports/*.csv (csv)` or `Data from postgres table analytics.public.orders`.
- **Column description** — `columns.<col>.description:`.
- **Classification** — a list of governance labels (e.g. `[pii]`), at table level (`classification:`) and per column (`columns.<col>.classification:`). This is **distinct from `tags:`**: `tags` is for pipeline selection (`--select`) and is never written to the warehouse; `classification` is warehouse metadata and is never used for selection.

```yaml
description: Customer master data
classification: [confidential]
columns:
  email:
    description: "Primary contact email"
    classification: [pii]
```

Classification is encoded into the description as a single-line, sorted, sentinel-marked block, so every destination carries it in one portable, parseable field:

```
Primary contact email [saga:classification=pii]
```

**`persist_docs`** gates whether docs are written to the destination (dbt-style; the sub-key is `table`, not dbt's `relation`):

```yaml
persist_docs:
  table: true       # table description (+ classification) — default: true
  columns: false     # column descriptions (+ classification) — default: false
```

`table` defaults **on** — a single, cheap write on every destination. `columns` defaults **off**, because per-column writes are O(columns) and a per-run cost on destinations without batch column-comment DDL (e.g. Databricks). Enable column docs where you want them, typically once at the project level:

```yaml
# saga_project.yml
pipelines:
  +persist_docs:
    columns: true
```

**How it reaches the warehouse.** On BigQuery and Databricks, dlt writes descriptions at table-creation time; saga additionally **reconciles** them after each load, so later edits to a description/classification propagate to existing tables (dlt only writes them when a column is first created), and DuckDB — which dlt doesn't document at all — is covered too. `native_load` tables are created by saga's own DDL, so the reconcile is their only source of docs. The reconcile is idempotent: an unchanged config performs a single metadata read and no writes.

### Custom Metadata

Attach your own documentation or governance annotations under a `meta:` block. Any nested keys are allowed — the runtime does not interpret them, so this is the sanctioned home for custom fields that would otherwise fail schema validation. It mirrors dbt's `meta`.

```yaml
# configs/api/orders.yml
meta:
  data_owner: data-platform@example.com
  source_system: salesforce
  sla_guaranteed: false
  pii_columns: [email, phone]
```

`meta:` is valid both on a pipeline config (per-table file) and on a pipeline group in `saga_project.yml`:

```yaml
# saga_project.yml
pipelines:
  api:
    meta:
      team: growth
```

`meta` is surfaced in `saga report` — the per-pipeline detail view shows a **Documentation** card with the pipeline's `description`, `classification`, and `meta`, turning the report into a lightweight data catalog (what it is, who owns it, its governance labels, its custom metadata).

> Unlike `classification`, `meta` is **not** written to the warehouse — it lives in git only, and the runtime does not interpret it. Use `classification`/`description` for docs you want on the tables themselves; use `meta` for ownership/provenance/operational notes (owner emails, source-system links, SLA, JSON-path PII notes) that `classification`'s charset and warehouse-governance semantics can't hold.

### Row Filters

Drop unwanted rows during ingest using a declarative `filters:` block. Multiple entries compose as **AND**.

```yaml
filters:
  - column: config              # required: top-level column name
    path: aid.legal_entity      # optional: dotted JSON path into the value
    value: bm                   # required for eq/ne/in/not_in/matches
  - column: status
    op: ne
    value: archived
```

| Op | Value | Description |
|----|-------|-------------|
| `eq` (default) | scalar | Column equals value |
| `ne` | scalar | Not equal |
| `in` | non-empty list | Value in list |
| `not_in` | non-empty list | Value not in list |
| `is_null` | (omit) | Value is NULL |
| `is_not_null` | (omit) | Value is not NULL |
| `matches` | regex string | Regex match (Python `re.search` / `REGEXP_CONTAINS` / `RLIKE`) |

**JSON path access.** When `path` is set, the filter drills into a nested object on the column's value. Columns that hold a JSON-encoded string (common with Sheets / API sources) are parsed automatically — no extra config. Path access returns NULL when any intermediate key is missing, so the row is dropped under `eq`/`ne`/`in`/`not_in`/`matches` and counted as null under `is_null`/`is_not_null`. The path is a dotted string or a list of keys (`[headers, content-type]`); a key that isn't a plain identifier is quoted for the destination, and a key containing a `.` needs the list form.

**Arrays of tagged objects.** In the list form, an item may be a selector: a mapping with a filter's own `path`/`op`/`value` that picks the first element of the array at that position whose value satisfies the comparison. The path then continues inside that element; no match is NULL. A path that ends at a selector takes only `is_null`/`is_not_null` and tests whether such an element exists.

```yaml
filters:
  - column: event_params
    path: [params, { path: key, value: page_type }, value]
    value: article
```

**Path comparisons are STRING.** Path-based JSON access returns a string scalar on every destination, so both the extracted leaf and the configured `value:` are coerced to STRING before comparison. Booleans use lowercase `"true"`/`"false"` to match JSON wire form; integers and floats are stringified. This keeps Python and SQL evaluation identical — `value: 5` matches a JSON leaf `5` whether the pipeline runs in-process or pushes down to the warehouse. For typed numeric comparisons on a path leaf, use a top-level typed column (or open a follow-up for an explicit `cast:` knob).

**Prefer source-level pushdown when available.** For sources that filter natively — `database` (use a `WHERE` in the SQL query), `api` (use a query parameter) — apply the filter there. `filters:` is the fallback for sources that don't support native filtering (Sheets, filesystem, SharePoint) and for keeping the predicate visible in YAML for stacks where that matters. With `native_load` the filter pushes down to the warehouse engine, so `filters:` is the right place for that adapter regardless of source.

**Multi-resource pipelines.** A filter on `config` does not affect resources that lack a `config` column — the filter silently skips when the column is absent, so unrelated tables are not wiped.

**Top-level vs `historize.filters`.** The top-level `filters:` block on this page applies only to the **ingest** stage (raw rows entering the destination). For SCD2 historization there's a separate `historize.filters:` block under the `historize:` section — same schema, but it applies only to the historize source read. They run independently and stack: for `append+historize`, top-level filters shape the raw append table; `historize.filters:` shapes the SCD2 history built from it. See [Filtering the source](Historize#filtering-the-source) in the Historize docs.

**Pushdown for `native_load`.** When the pipeline uses `adapter: dlt_saga.native_load`, filters are rendered into the load SELECT as a `WHERE` clause and applied by the warehouse engine. Filtered-out rows are never materialised in the target table or in Python memory:

```sql
-- BigQuery (INSERT … SELECT FROM <external table>):
INSERT INTO `proj.ds.tbl` (...)
SELECT ... FROM `proj.ds_staging.ext_abc123`
WHERE JSON_VALUE(`config`, '$.aid.legal_entity') = 'bm'

-- Databricks (COPY INTO with a SELECT subquery):
COPY INTO `cat`.`ds`.`tbl`
FROM (SELECT * FROM 'gs://bucket/...' WHERE `config`:aid.legal_entity = 'bm')
FILEFORMAT = PARQUET ...
```

The same `filters` block applies to both first-run CTAS and subsequent INSERT/COPY INTO so the target stays consistent across runs.

**Filter column resolution.** In all paths the `column:` value refers to the **source** column name (the field the source emits, before any normalization). For `native_load` on BigQuery the column is matched case-insensitively against the external table; for Databricks `COPY INTO` the file's column name is used verbatim. Unknown columns raise a clear `ValueError` at SQL-build time rather than silently producing no rows.

**Performance.** For non-`native_load` pipelines the predicate evaluates per row in Python. For small reference tables (Sheets, configs, dimension tables) this is negligible. For PyArrow batches the table is materialised via `to_pylist()` for the row-level evaluation — fine for the common cases but worth pushing down at the source when filtering tens of millions of rows.

### Write Dispositions

The `write_disposition` field controls which operations are enabled:

| Value | Ingest | Historize | dlt disposition | Use case |
|-------|--------|-----------|-----------------|----------|
| `replace` | Yes | No | `replace` | Full refresh each run |
| `append` | Yes | No | `append` | Raw event/log data |
| `merge` | Yes | No | `merge` | Upsert on primary key |
| `append+historize` | Yes | Yes | `append` | Snapshot → SCD2 |
| `merge+historize` | Yes | Yes | `merge` | Upsert + build SCD2 history |
| `replace+historize` | Yes | Yes | `replace` | Full-replace snapshot → SCD2 (see note) |
| `historize` | No | Yes | — | External table → SCD2 |

> **`replace+historize`** rebuilds the ingest table from a single fresh snapshot each run, stamped with the run's `_dlt_ingested_at`, and the historize layer accrues history from those snapshots going forward. A `--full-refresh` historize over a `replace` source rebuilds from only the latest snapshot. It is the standard disposition for [`native_load`](Native-Load) bulk full-replace loads, and also works for regular ingest pipelines.

### Merge Strategies (when `write_disposition: merge`)

| Strategy | Description |
|----------|-------------|
| `delete-insert` | Delete matching rows, insert new |
| `scd2` | dlt's built-in SCD2 (distinct from historize) |
| `upsert` | Update existing, insert new |
| `insert-only` | Idempotent append: insert rows whose `primary_key` isn't already in the target; never update or delete existing rows. Requires `primary_key`; `merge_key` is not supported. |

```yaml
write_disposition: "merge"
merge_strategy: "scd2"
primary_key: "id"
```

`insert-only` is the right pick when re-running the same batch must not produce duplicates but you also don't want the cost of a full MERGE. Append-style sources (events, logs, transactions) with a stable `primary_key` are the typical fit:

```yaml
write_disposition: "merge"
merge_strategy: "insert-only"
primary_key: "event_id"
```

### Guarding against short loads (`min_rows`)

dlt reports a run as successful whenever the load succeeds, however little data arrived. For most dispositions that is harmless — a source that yields nothing produces no load package at all, so the target table is untouched. Two cases are different, and both quietly destroy data that was correct the day before:

| Disposition | What a short load does |
|-------------|------------------------|
| `replace` | A **zero-row** extraction still truncates and swaps, leaving an empty table behind a green run. A moved source path, a glob that stopped matching, or a skipped upstream export all look like success. |
| `merge` + `merge_strategy: scd2` | scd2 retires rows absent from the batch, so a **partial** extraction closes every key that failed to arrive. Two of three source files disappearing leaves one open row and a green run. |

`min_rows` sets a floor, checked after dlt normalizes the data but **before anything is written**:

```yaml
write_disposition: "replace"
min_rows: 1          # abandon the load rather than empty the table
```

```yaml
write_disposition: "merge"
merge_strategy: "scd2"
primary_key: "customer_id"
min_rows: 5000       # a full customer snapshot is never this small
```

When the load falls short, the pending load package is dropped, the target table keeps the previous run's data, and the run is reported as **failed** with an actionable message:

```
shop__orders extracted 0 row(s), below the configured min_rows=1. The load was
abandoned before writing, so orders is unchanged. A
zero-row extraction usually means the source moved or a glob stopped matching —
check the source location before re-running.
```

A target emptied *before* this guard existed has a second problem: change detection would keep skipping it, because the source hadn't changed. That is now confirmed against the target's state — see [Change detection](Pipeline-Types#change-detection).

Because the run fails, whatever already alerts you to failed pipelines (`on_pipeline_error` [hooks](#hooks), your orchestrator, `--select "state:failed"`) covers this too — no separate channel needed.

**Picking a threshold.** `min_rows: 1` catches the total-disappearance case and never fires on a legitimate load. A threshold near the expected volume also catches partial losses, which is what an scd2 pipeline wants — the number checked is the rows that will be live in the target after the run, so `min_rows: 5000` reads as "never leave fewer than 5 000 live rows". Set it conservatively: a source with genuinely variable volume will eventually dip below an ambitious floor and fail a run that was fine.

**Notes.**

- Leaving `min_rows` unset means no guard. A zero-row `replace` then logs a warning *after* the table has been emptied — visible in the run output, but not prevented.
- The threshold applies per resource, so a pipeline yielding several resources requires each of them to clear it.
- Duplicate primary keys in a batch make the count overstate the surviving rows (four rows across two keys leave two open after an scd2 merge), so the guard errs permissive and never trips on a batch that would have been large enough.
- `append` and the non-scd2 merge strategies accept `min_rows` too, where it simply means "rows in this load". They have no silent-destruction problem, so it is a data-quality assertion there rather than a safety net.
- [`native_load`](Native-Load) supports `min_rows` too, but enforces it differently: it bypasses dlt entirely, so instead of checking a staged load it counts the source files before writing. See [Guarding a native_load](Native-Load#guarding-against-short-loads-min_rows) for the cost and the destination support.

### Load packages left pending (`failed_pending_packages`)

A run interrupted between extracting and loading, or a load that failed with an error dlt treats as retryable, leaves a load package behind. The next run loads it before extracting anything. When that load fails again, `failed_pending_packages` decides what happens to the package:

```yaml
failed_pending_packages: discard_if_safe   # discard_if_safe (default) | fail | discard
```

- `discard_if_safe` discards it and the run extracts as usual, unless part of the package is already in an `append` table. Those rows would stay behind with nothing to tell them apart, so the run fails instead and names the table. A `merge` table is untouched until the end of a load, and a `replace` table is rewritten by the run itself, so neither keeps part of a discarded package.
- `fail` never discards: the pipeline fails without extracting until the cause is fixed or the run is started with `--discard-failed-pending`.
- `discard` always discards, with a warning naming any `append` table that keeps part of the package.

A discarded package is extracted again by the run. `native_load` and historize-only pipelines don't load through dlt and ignore the key. `--discard-failed-pending` on `saga ingest` / `saga run` sets `discard` for one run; see [CLI Reference → Load packages left pending](CLI-Reference#load-packages-left-pending).

### Freezing the schema (`schema_contract`)

By default a load may change the table's schema: a new field in the source becomes a new column, and a value that does not fit its column's type lands in a variant column (`amount__v_text`). `schema_contract` is [dlt's schema contract](https://dlthub.com/docs/general-usage/schema-contracts), set per pipeline or inherited from `saga_project.yml`, and decides what happens instead.

```yaml
schema_contract: freeze            # one mode for everything
```

```yaml
schema_contract:                   # or one mode per entity; an entity left out evolves
  columns: evolve
  data_type: freeze
```

| Entity | What it covers |
|--------|----------------|
| `tables` | A new table, such as a nested child table. The pipeline's own table is always created by its first load |
| `columns` | A new column on an existing table |
| `data_type` | A value that does not fit its column's type (the variant-column case), or a changed type, nullability or precision of an existing column |

| Mode | What a load that would change the schema does |
|------|-----------------------------------------------|
| `evolve` | Changes it. The default |
| `freeze` | Fails the run before anything is written |
| `discard_row` | Loads without the rows that would change it |
| `discard_value` | Loads the rows without the offending values |

A frozen run fails with the entity, table and column, and what to do about it:

```
Schema contract violated. In schema `shop_orders`: In Table: `orders` Column: `discount` .
Contract on `columns` with `contract_mode=freeze` is violated. Can't add table column
`discount` to table `orders` because `columns` are frozen. The load was abandoned before
writing, so the target is unchanged. To accept the column, declare it under `columns:`
with a `data_type`.
```

The refused load is discarded, so the next run extracts from the source again, and the run is recorded as failed like any other.

**Which columns are frozen.** The columns of the table after its first load, plus any added while `columns` could evolve. Three things are always let through:

- A table's first load creates all of its columns, declared or not.
- A column declared under [`columns:`](#column-hints) with a `data_type` is accepted. This is how a wanted column is added: declare it, and the next load creates it.
- Columns the framework adds itself (`_dlt_ingested_at` and the other `_dlt_` columns).

```yaml
schema_contract: freeze
columns:
  discount:
    data_type: decimal       # admits the new column
```

**Notes.**

- A field that has only ever been NULL has no type yet, so it is not part of the table. Its first real value counts as a new column.
- A column that disappears from the source is not a violation. It loads as NULL.
- The contract covers what a load would add or change, not the values themselves. A source that puts the wrong value in the right column still loads if the value fits the type.
- For sources read as Arrow tables (`database`, CSV and Parquet files) with `data_type` restricted too, a column declared to admit it must carry the `precision` and `scale` the data has where its type has them: a decimal, or an integer narrower than 64 bits. `data_type` compares those, and the failed run's message prints the incoming column with the values to copy. Other types need only `data_type`.
- `discard_row` and `discard_value` drop data without failing the run, and saga does not report what was dropped. `saga validate` warns about them.
- With a contract on `tables` or `columns`, each run reads the pipeline's stored schema from the destination once more before loading.
- [`native_load`](Native-Load) and historize-only pipelines do not load through dlt and ignore the key, so one inherited from `saga_project.yml` does not cover them. `saga validate` warns when such a pipeline's own config sets it. A historized table always follows the columns of its source.

### Load file format (`loader_file_format`)

dlt writes each load to files and has the destination load those. `loader_file_format` picks the format, per pipeline or inherited from `saga_project.yml`. Unset, the destination's default is used, which is parquet on BigQuery and Databricks.

```yaml
loader_file_format: jsonl          # parquet | jsonl
```

You need it when a destination cannot load one of the table's data types from the default format. The case that comes up is **nested values on BigQuery**: an array or struct column from a `database` source, or a nested object or list in an API response or a JSON file. BigQuery does not load those from parquet, so the run fails before anything is written and the error names the column and this key:

```
bigquery cannot load column 'tags' of orders from parquet files: its data type is json (nested values: arrays or objects). Nothing was loaded. Set `loader_file_format: jsonl` on the pipeline to load it from jsonl files.
```

With `jsonl` the nested values land in `JSON` columns. Add the key and run again: the failed run left nothing behind.

- A table with only flat columns never needs the key. Leave it unset there: jsonl files are larger and slower to load than parquet. The difference is largest for sources read as Arrow tables (`database`, Parquet files), whose rows are converted one by one.
- A `database` source can keep parquet by turning the nested columns into JSON text in the query. They then land as text columns holding JSON (the example is for a BigQuery source):

  ```yaml
  query: |
    SELECT id, TO_JSON_STRING(tags) AS tags, TO_JSON_STRING(detail) AS detail
    FROM my_dataset.orders
  ```

- The format is a property of each load, not of the table, so it can be set on a table that already has data.
- [`native_load`](Native-Load) and historize-only pipelines do not load through dlt and ignore the key.

### Databricks insert API

On the Databricks destination, `insert_api` selects how rows are written into the Delta table:

| Value | Description |
|-------|-------------|
| _unset_ | Default — `COPY INTO` via Unity Catalog volume staging. |
| `copy_into` | Same as unset, but explicit. |
| `zerobus` | Loads via the Databricks Zerobus SDK. Lower per-batch overhead than `COPY INTO` and useful for high-throughput append workloads. Only valid with `write_disposition: append` or `append+historize`. |

```yaml
write_disposition: "append+historize"
insert_api: "zerobus"
primary_key: [id]

historize:
  track_deletions: true
```

Ignored on BigQuery and DuckDB destinations (a warning is logged).

### Incremental Loading

```yaml
incremental: true
incremental_column: "updated_at"     # Column to track
initial_value: "2025-01-01"          # Starting value
```

Override at runtime for backfills:
```bash
saga ingest --select "my_pipeline" --start-value-override "2025-06-01"
```

### Dev Overrides

A `dev:` block carries values that apply **only when the active environment is `dev`**. Its keys override the corresponding top-level keys; the block is always stripped, so it never reaches production or the pipeline itself. The most common use is a smaller `initial_value` so dev runs load a recent slice instead of full history (the cost of a windowed/incremental source is its time range — shrinking the range is what makes dev fast, which `dev_row_limit` cannot do for these sources):

```yaml
initial_value: "2020-01-01"          # prod seed, untouched
dev:
  initial_value: "{{ (datetime.now(timezone.utc) - timedelta(days=7)).strftime('%Y-%m-%d') }}"
```

The block follows the normal config hierarchy. The natural place for a shared `initial_value` is a **folder (pipeline-group) default** in `saga_project.yml`, since pipelines in a group usually share a cursor type (all dates, or all numeric IDs) — a single project-wide value rarely fits every group at once:

```yaml
# saga_project.yml
pipelines:
  api:                                  # applies to all configs/api/** pipelines
    +dev:
      initial_value: "{{ (datetime.now(timezone.utc) - timedelta(days=7)).strftime('%Y-%m-%d') }}"
```

A project-wide `pipelines: +dev:` default and a per-pipeline `dev:` block in the config file are also supported; more specific levels win (file > folder > project), so use the project-wide form only for overrides that are genuinely uniform across all groups.

**Dynamic values via templating.** Config values are rendered with Jinja at load time, and the standard-library `datetime`, `timedelta` and `timezone` are in scope alongside `env_var(...)`. This keeps the expression self-evident at the call site — the subtraction, the timezone and the output format are all visible — and because it's evaluated each run the seed is a **rolling** date that never goes stale. It's plain Python, so it composes for any cursor shape (a numeric-ID source just won't use date math).

### Scheduling tags

The `tags` field accepts plain labels (`critical`, `api`) and **schedule-aware** values for `daily` and `hourly`. Schedule-aware tags filter against current UTC time when the orchestrator fires `tag:daily` / `tag:hourly`.

```yaml
tags:
  - critical                       # plain label — always matches tag:critical
  - daily                          # runs any day (matches tag:daily anytime)
  - hourly: [1, 10]                # runs at 1am and 10am every day
  - daily: [2, 28]                 # runs on the 2nd and 28th
  - daily: [monday, friday]        # runs Mondays and Fridays
  - daily: [2, monday]             # runs on the 2nd OR any Monday
  - hourly: [monday]               # runs every hour on Mondays
  - hourly:                        # mixed per-weekday + bare hour
    - monday: [6]                  # Mon @ 6am
    - tuesday: [6]                 # Tue @ 6am
    - 9                            # AND every day @ 9am
```

**Per-weekday hourly bindings** (the nested form above) let a pipeline declare disjoint `(weekday, hour)` runs inside a single tag. With an orchestrator that fires `tag:hourly` every hour, the pipeline self-constrains: Mon@6, Tue@6, and 9am every day fire — Wed@6 does not.

Selector reference:

| Selector | Matches |
|----------|---------|
| `tag:hourly` | Configs whose hourly tag matches current `(hour, weekday)` |
| `tag:hourly:10` | Configs that explicitly include hour 10 (anywhere — bare list or per-weekday) |
| `tag:daily` | Configs whose daily tag matches current `(day, weekday)` |
| `tag:daily:monday` | Configs that include Monday in their daily tag |
| `tag:critical` | Configs with the `critical` tag (no time constraint) |

### Limiting concurrency within a task group

Some sources limit concurrent requests across what are otherwise independent pipelines — an API that rejects a second request while one is in flight, say. Put those pipelines in one `task_group` and cap it with `task_concurrency`:

```yaml
# saga_project.yml
pipelines:
  api:                             # = configs/api/
    limited_api:                   # = configs/api/limited_api/
      task_group: limited_api
      task_concurrency: 1
```

At most `task_concurrency` of the group's pipelines run at the same time, in every execution mode: a local run (inside the global `--workers` pool, which other pipelines keep using while the group waits) and the worker task an orchestrated run assigns the group to. The cap applies to ingest and historize alike. Without `task_concurrency`, a `task_group` keeps its existing behavior.

Every member of a group must set the same value, so set it once through folder defaults as above. Members that disagree — including one that leaves it unset — are a configuration error in `saga validate` and before any run starts; so is `task_concurrency` without a `task_group`. The check is project-wide: running one member alone still fails if its group disagrees elsewhere.

The cap coordinates pipelines within one saga process. Two separate runs (overlapping schedules, a dev run beside prod) don't see each other's pipelines.

## Source-Specific Fields

### API

| Field | Type | Description |
|-------|------|-------------|
| `base_url` | string | API base URL |
| `endpoint` | string | API endpoint path |
| `auth_type` | string | Authentication type (`api_key`, `bearer`, `basic`, `token_request`) |
| `auth_token` | string | Token or secret reference |
| `auth_token_request` | object | The request that returns an access token (`auth_type: token_request`): `url`, `body`, `body_format`, `headers`, `token_path`. See [Pipeline Types](Pipeline-Types#token-request-login-step) |
| `auth_location` | string | Where an `api_key` is sent: `header` (default) or `query` |
| `auth_param_name` | string | Query parameter for the key (required with `auth_location: query`) |

> API pipelines use polymorphic loading — custom implementations in `pipelines/api/<api_name>/` override the base `ApiPipeline`.

### Database

| Field | Type | Description |
|-------|------|-------------|
| `connection_string` | string | Full connection string (alternative to components) |
| `database_type` | string | `postgres`, `mysql`, `mssql`, `oracle`, etc. |
| `host` | string | Database hostname |
| `port` | int | Database port |
| `source_database` | string | Database name |
| `source_schema` | string | Schema name |
| `source_table` | string | Table to extract |
| `username` | string | Username or secret reference |
| `password` | string | Password or secret reference |
| `query` | string | Custom SQL query (alternative to `source_table`) |
| `partition_on` | string | Column for parallel reading |
| `partition_num` | int | Number of partitions for parallel reading |

### Filesystem

| Field | Type | Description |
|-------|------|-------------|
| `filesystem_type` | string | `gs`, `s3`, `azure`, `sftp`, `gdrive`, `file` |
| `bucket_name` | string | Bucket or container name (folder ID for `gdrive`) |
| `file_id` | string | Google Drive file ID; replaces `bucket_name` + `file_glob` (`gdrive` only) |
| `file_glob` | string | Glob pattern (`data/*.csv`) |
| `file_type` | string | `csv`, `json`, `jsonl`, `parquet` |
| `csv_separator` | string | CSV delimiter (default: `,`) |
| `snapshot_date_regex` | string | Regex to extract dates from file paths |
| `snapshot_date_format` | string | Date format for extracted dates (e.g., `%Y-%m-%d`) |
| `credentials` | object/string | Credentials object (e.g. service account JSON), key file path, or service account JSON as a string (`gs`, `gdrive`); secret URIs are resolved, whole or inside the object |

### Google Sheets

| Field | Type | Description |
|-------|------|-------------|
| `spreadsheet_id` | string | From the spreadsheet URL |
| `sheet_name` | string | Specific sheet/tab name (set this or `sheet_id`) |
| `sheet_id` | int | Tab's numeric ID, the `gid` in the URL; survives renames (set this or `sheet_name`) |
| `range` | string | Cell range in A1 notation |
| `credentials` | object/string | Service account JSON (object, JSON string or secret URI) or key file path |
| `secret_id` | string | **Deprecated** — use `credentials: "googlesecretmanager::<project>::<secret>"` |

### SharePoint

Requires `pip install "dlt-saga[sharepoint]"` (also included in `dlt-saga[azure]`). Set `adapter: dlt_saga.sharepoint` in the config.

Authenticate with **either** Entra ID certificate auth (`client_id` + `certificate`, recommended) **or** the deprecated legacy Azure ACS flow (`token_request_body`). Azure ACS for SharePoint Online was retired by Microsoft on 2 April 2026 — use the certificate method.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `client_id` | string | cert auth | Entra ID application (client) ID. Required with `certificate`. |
| `certificate` | string | cert auth | PEM (certificate + private key) — plain value or secret URI (e.g. `azurekeyvault::https://vault.azure.net::MY-CERT`). Enables Entra ID app-only auth. |
| `certificate_password` | string | no | Password for the private key, if encrypted. |
| `token_request_body` | string | ACS auth | **Deprecated** (Azure ACS, retired 2 April 2026). OAuth2 token-request form body — plain value or secret URI. Previously `auth_secret` (still accepted, deprecated). |
| `tenant_id` | string | yes | Azure AD tenant ID (GUID) |
| `site_url` | string | yes | SharePoint site base URL (e.g. `https://contoso.sharepoint.com/sites/MySite`) |
| `file_path` | string | yes | Server-relative path to the file (e.g. `/sites/MySite/Shared Documents/report.xlsx`) |
| `file_type` | string | yes | `xlsx`, `csv`, `json`, or `jsonl` |
| `sheet_name` | string | no | Excel sheet name (default: active/first sheet) |
| `header_row` | int | no | 1-indexed row containing column headers (default: `1`) |
| `csv_separator` | string | no | CSV delimiter (default: `,`) |
| `encoding` | string | no | File encoding (default: `utf-8`) |

## Historize Configuration

The `historize:` section configures historization (SCD2 by default, SCD1 with `strategy: scd1` — see [Historize](Historize#scd1-latest-version-per-key)) for pipelines with `append+historize` or `historize` write dispositions.

```yaml
write_disposition: "append+historize"
primary_key: [orgnr]

historize:
  snapshot_column: "_dlt_ingested_at"  # Default — column identifying each delivery
  ignore_columns: [updated_by]
  cluster_columns: [_dlt_valid_to, _dlt_valid_from, orgnr]  # Default is the two validity columns
  track_deletions: true                # Detect deleted rows between snapshots
  table_format: iceberg                # Override table format for this pipeline only
  schema_name: "my_historized"         # Write to a different schema (optional)
  table_name: "custom_table_name"      # Explicit output table name (optional)
  table_suffix: "_historized"          # Suffix when table_name is not set
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `strategy` | string | `scd2` | `scd2` keeps every version; `scd1` keeps only the latest version per key; `insert_only` stores each key once, as first delivered (see [Historize](Historize#insert-only-each-key-once)) |
| `dedup_window_days` | int | unset | `insert_only` only: check for a stored key only within this many days of the processed rows' `dedup_window_column` values. Unset checks the whole table |
| `dedup_window_hours` | int | unset | `insert_only` only, instead of `dedup_window_days`: check for a stored key only within this many hours of the processed rows' `dedup_window_column` values (a timestamp) |
| `dedup_window_column` | string | `partition_column` | `insert_only` only: the date or timestamp column a dedup window bounds on. Must be carried into the historized table |
| `batch_max_rows` | int | unset | `insert_only` only: most source rows processed per statement; a larger run is split into recorded batches. Unset processes a run in one statement |
| `order_by` | list | `[snapshot_column]` | `scd1` only: columns ranking a key's versions, highest wins. With `track_deletions: true` it must start with `snapshot_column` |
| `watermark_lookback_hours` | int | unset | `scd1` only: every incremental run also re-reads the rows from this many hours before the watermark, so a row that appears at or below it is still merged (see [Historize](Historize#scd1-latest-version-per-key)) |
| `snapshot_column` | string | `_dlt_ingested_at` | Column identifying each delivery (a complete snapshot under `delivery: full`); its value becomes `_dlt_valid_from` |
| `primary_key` | list | inherited | Inherits from top-level `primary_key` |
| `nullable_key_columns` | list | inherited | Inherits from top-level `nullable_key_columns`; `primary_key` columns compared null-safe and exempt from the NULL-key guard |
| `track_columns` | list | — | Opt-in allowlist for change detection (all columns still in output) |
| `ignore_columns` | list | `[]` | Columns excluded from change detection (still in output) |
| `exclude_columns` | list | `[]` | Source columns left out of the historized table (and so out of change detection) |
| `partition_column` | string | — | Partition the output table |
| `cluster_columns` | list | — | Cluster the output table |
| `delivery` | string | `full` | `full`: each snapshot is a complete copy of the source; `incremental`: each holds only the records sent in it (no deletion or gap detection) |
| `deletion_keys` | list | — | `delivery: incremental` only: pipelines whose loads are key sweeps, each entry `{pipeline, scope: {column}, max_deleted_fraction}`. A stored key missing from a sweep is deleted at that sweep (see [Historize](Historize#deletions-on-an-incremental-source-deletion_keys)) |
| `track_deletions` | bool | `true` (`scd2`, `full`) | Detect rows deleted between snapshots (`scd1`: opt-in, flags the key's row). Requires `delivery: full` |
| `json_columns` | map | — | Typed columns extracted from a JSON source column, keyed by output name: `{column, path, data_type, array, when}` — see [Historize](Historize#columns-from-a-json-source-column) |
| `detect_failed_casts` | bool | `false` | Warn about `json_columns` values that are present but don't convert to their `data_type`. Reads the JSON columns of the processed rows a second time |
| `table_format` | string | inherited | Table format override for this pipeline's historized table |
| `schema_name` | string | — | Write the historized table to a different schema (used directly in prod, sandbox-composed in dev). Legacy alias: `output_schema` |
| `table_name` | string | — | Explicit name for the historized output table. Legacy alias: `output_table` |
| `table_suffix` | string | `_historized` | Suffix appended to the source table name when `table_name` is not set. Legacy alias: `output_table_suffix` |

### Historize-Only (External Data)

For data loaded outside dlt-saga, use `write_disposition: "historize"` and specify the source location:

```yaml
write_disposition: "historize"
primary_key: [order_id]

# Source location (top-level, not under historize:)
source_database: "your-gcp-project"
source_schema: "external_deliveries"
source_table: "customer_orders_raw"

historize:
  snapshot_column: "delivery_date"
  track_deletions: true
```

A historize-only config needs no `adapter`, and is validated against its own schema, `historize_only_config.json` (see [Historize](Historize#external-data-historize-only)).

## Schema Validation

JSON schema files in `schemas/` provide IDE autocomplete and validation. VS Code applies them automatically via `.vscode/settings.json`.

Run `saga generate-schemas` to regenerate them after upgrading dlt-saga. Add `--sync` to also delete schema files that are no longer generated (see [CLI Reference](CLI-Reference#saga-generate-schemas)).

---

## Project Configuration (`saga_project.yml`)

The `saga_project.yml` file in the repo root controls project-level settings. It is separate from pipeline configs — `saga init` generates a starter file.

### Config Source

```yaml
config_source:
  type: file
  paths: ["configs", "shared_configs"]  # multiple directories supported
  # Single-directory shorthand (backward-compatible):
  # path: configs
```

Duplicate pipeline names discovered across directories are an error.

### Providers

Credentials for secret managers and external APIs:

```yaml
providers:
  google_secrets:
    project_id: your-gcp-project           # GCP project containing the secrets
    sheets_secret_name: google-sheets-sa   # Deprecated: set credentials on the google_sheets pipelines instead
```

### Orchestration

```yaml
orchestration:
  provider: cloud_run   # or stdout (for Airflow / Cloud Workflows / Prefect)
  region: europe-west1
  job_name: dlt-saga-worker
  schema: dlt_orchestration
```

See the [Deployment Guide](Deployment) for full setup.

### Hooks

```yaml
hooks:
  environments: [prod]           # required
  on_pipeline_start:
    - mypackage.hooks:log_start
  on_pipeline_complete:
    - mypackage.hooks:emit_metrics
  on_pipeline_error:
    - mypackage.hooks:send_alert
```

`environments` lists the environments these hooks fire in, matched against the target's `environment`. It is required whenever hooks are declared: `saga_project.yml` is shared by every target, so where hooks fire is always stated rather than assumed. It also applies to hooks installed through entry points; while it is unset, those are skipped with a warning naming them. A project with only entry-point hooks sets `environments` on its own. It is independent of `notifications.slack.on_run_complete.environments`, which gates the Slack notifier.

See the [Plugin Development Guide](Plugin-Development) for writing hooks.

### Slack notifications

A built-in notifier posts run outcomes to Slack. `notifications.slack` configures where and how it posts for [`saga notify`](CLI-Reference#saga-notify), which reports from recorded run state and is the notification path. Posting when each command finishes is a separate opt-in through an [`on_run_complete`](#posting-when-a-command-finishes) block.

Two transports, the same pair Elementary offers. A **bot token** posts through `chat.postMessage` and needs a `channel`; an **incoming webhook** posts to a URL whose channel was fixed when the webhook was created. `token` wins when both are set.

```yaml
notifications:
  slack:
    token: googlesecretmanager::my-project::slack-bot-token
    channel: "#data-alerts"
    mentions: ["<@U012ABCDEF>"]  # appended to failure messages
```

```yaml
notifications:
  slack:
    webhook_url: googlesecretmanager::my-project::slack-webhook
```

| Key | Default | Description |
|-----|---------|-------------|
| `token` | — | Slack bot token (`xoxb-…`). Needs `channel`. Takes precedence over `webhook_url` |
| `channel` | — | Channel for `token` — `#data-alerts` or an ID. Required with `token`, ignored with `webhook_url`. A pipeline can route itself elsewhere under the same key, see [Routing a pipeline to its owners](#routing-a-pipeline-to-its-owners) |
| `webhook_url` | — | Slack incoming-webhook URL. One of this or `token` is required; without either, nothing is registered |
| `report_url` | — | Public URL of the published [`saga report`](CLI-Reference#saga-report), linked from every digest |
| `username` | `dlt-saga` | Display name on posted messages. Needs `chat:write.customize` with `token`; without it, saga posts under the app's own name and warns |
| `icon_emoji` | `:satellite_antenna:` | Icon shown in place of the app's avatar. Same scope requirement as `username` |
| `mentions` | — | Mention tokens appended to a failure digest. A string or list |
| `repeat_after_hours` | — | How often `saga notify` reminds about a pipeline that keeps failing, in hours. Unset: every sweep reports it. See [Reminders instead of repeats](#reminders-instead-of-repeats) |
| `timeout_seconds` | `10` | HTTP timeout per Slack request |
| `on_run_complete` | — | Also post when each command finishes. See below |

Unknown keys under `notifications`, `notifications.slack` and `notifications.slack.on_run_complete` are a config error naming the valid ones, so a misspelled `webhook_url` fails instead of leaving nothing to post through.

#### Posting when a command finishes

```yaml
notifications:
  slack:
    token: googlesecretmanager::my-project::slack-bot-token
    channel: "#data-alerts"
    on_run_complete:
      environments: [prod]       # required
      notify_on: failure         # failure (default) | always
```

An `on_run_complete` block subscribes the notifier to the [`on_run_complete` hook event](#hooks), so `saga ingest`, `saga historize` and `saga run` post a digest when they finish, on top of what `saga notify` reports. Without the block they post nothing. `environments` is required, so the block always states where it posts.

| Key | Default | Description |
|-----|---------|-------------|
| `environments` | required | Environments to post for, matched against the target's `environment`, e.g. `[prod]`. `saga_project.yml` is shared by every target, so a development run never reaches the channel unless its environment is listed. Independent of `hooks.environments` |
| `notify_on` | `failure` | `failure` posts only when a pipeline failed; `always` posts every run |

**One message per command, not per pipeline.** The digest lists the failures (capped at ten, with a count of the rest). This matters when something systemic breaks: an expired credential fails every pipeline in the selection at once, and fifty separate messages bury the signal they were meant to carry. `saga run` posts one digest covering both the ingest and historize phases. For an immediate alert per failed pipeline, register an `on_pipeline_error` [hook](#hooks).

```
:x: saga run failed — 2 of 34 pipeline(s)
target `prod/prod` · select `tag:daily` · 412.7s

• `shop__orders` — shop__orders extracted 0 row(s), below the configured min_rows=1. …
• `crm__accounts` — 404 Client Error: Not Found for url: … <@U012ABCDEF>

<@U012ABCDEF>
```

**Secrets.** Use a secret URI (`googlesecretmanager::`, `azurekeyvault::`, `env_secret::`) rather than `{{ env_var('SLACK_WEBHOOK') }}` — `env_var` renders when the config is loaded, which would bake the webhook into the execution plan sent to remote workers. The URI is resolved at send time, so a run that never notifies never touches the secret store.

**Mentions** must be raw Slack IDs: `<@U012ABCDEF>` for a user, `<!subteam^S012ABCDEF>` for a group. An incoming webhook cannot resolve display names. They are appended only to failure messages, never to a success digest.

**Per-pipeline mentions.** The same key works on a pipeline's own config, where it is appended to that pipeline's line instead of the whole digest — so a failure reaches whoever owns or is on call for it:

```yaml
# configs/shop/orders.yml
notifications:
  slack:
    mentions: ["<@U012ABCDEF>"]
```

The project-level list and a pipeline's own list compose rather than compete: the project list is pinged once at the bottom of any failure digest (the "tell ops" list), a pipeline's own appears next to its failure. Set it for a whole group through the usual [hierarchical config](#hierarchical-configuration) in `saga_project.yml`, where `+notifications:` merges and `notifications:` overrides:

```yaml
# saga_project.yml
pipelines:
  shop:
    +notifications:
      slack:
        mentions: ["<!subteam^S012ABCDEF>"]
```

**Muting a pipeline.** Whether a pipeline's failures reach Slack is decided on the pipeline, like who is mentioned for them. It opts out on its own config:

```yaml
# configs/shop/orders.yml
notifications:
  slack:
    enabled: false
```

It is then absent from every Slack digest, `saga notify` and `on_run_complete` alike: not listed as failing or recovered, not counted in the attempt totals, and a run or sweep whose only failures are muted posts nothing. Only Slack is muted — [`saga report`](CLI-Reference#saga-report) and its status summary keep showing the pipeline's real state. `saga notify` reads the setting from the pipeline's current config rather than the copy stored with each run, so muting applies to failures already recorded, and the sweep still marks those executions as reported, so lifting the mute later does not replay a backlog. Only a literal `false` mutes; anything else leaves the pipeline reported. Set it for a group through the same `+notifications:` hierarchy as mentions.

**Reminders instead of repeats.** `saga notify` runs on its own schedule, and a pipeline that keeps failing is otherwise in every digest that schedule produces — hourly sweeps mean an hourly message about the same failure all night. `repeat_after_hours` makes the digest report state changes instead:

```yaml
# saga_project.yml
notifications:
  slack:
    repeat_after_hours: 24

# configs/shop/orders.yml — override for one pipeline
notifications:
  slack:
    repeat_after_hours: 6
```

A pipeline that was not failing at the previous sweep and fails now is a **new failure**, posted at once. One that was already failing at the previous sweep is **still failing**, posted as a reminder once per interval, counted from when its failures began (`still failing since 2026-11-09 23:00 UTC, 31 attempts`), and left out of the digest in between — a sweep whose only failures are ongoing and not yet due is quiet. A pipeline that was failing at the previous sweep and passes now is **recovered** and always posts, including when it recovered between two sweeps. Unset, every sweep reports every current failure, as before. Nothing is stored for this: the previous state comes from the execution-plan rows the sweep already reads, the time of the previous sweep from `_saga_notify_log`, so the cadence needs the scheduled sweep (a chained `--execution-id` report and `--dry-run` write no sweep row). The `on_run_complete` digest is per command and does not apply it.

**Routing a pipeline to its owners.** A mention only reaches someone who is in the channel. When a pipeline's owners sit elsewhere, `channel` on the pipeline's config sends its lines there:

```yaml
# configs/shop/orders.yml
notifications:
  slack:
    channel: ["#shop-data", "#data-alerts"]   # a string or a list; a user ID posts a direct message
    mentions: ["<@U012ABCDEF>"]
```

The list is the complete set of channels the pipeline posts to: it replaces the project channel rather than adding to it, so name the project channel to keep receiving the pipeline there, and leave it off to route the pipeline away entirely. Each sweep or run then posts one digest per distinct channel, holding the pipelines routed to it; the project channel's digest holds everything unrouted. The project-level `mentions` are appended only to the project channel's digest, a pipeline's own ride on its line wherever it is posted. A routed digest's footer counts its own pipelines' attempts. `enabled` and `repeat_after_hours` apply as usual, whatever the channel. Routing needs the bot token: a webhook is bound to one channel, so under a webhook configuration `saga validate` reports a pipeline `channel` as an error and the notifier posts to the webhook with a warning. Public channels the app joins itself; a private channel needs the app invited once.

`saga validate` also warns about keys under a pipeline's `notifications.slack` that the notifier does not read, including a `+channel:` — the `+` merge marker works on a pipeline's top-level keys and one level into a block (`+notifications:`), not on keys nested below that, where it is stored literally and ignored.

Transport settings (`token`, `webhook_url`, `timeout_seconds`) and `on_run_complete` are project-level only — a pipeline chooses who hears about it, where, whether this notifier hears about it at all and how often while it keeps failing, not how the notifier authenticates or posts.

**Routing to several channels** is per pipeline with the bot token, see [Routing a pipeline to its owners](#routing-a-pipeline-to-its-owners). A webhook is bound to one channel, so with a webhook everything posts there.

> **Orchestrated runs need [`saga notify`](CLI-Reference#saga-notify).** This digest rides the `on_run_complete` event, which fires once per command — and on a fan-out run no container has a view of the whole thing, so none of them posts it. (The per-pipeline events do fire inside workers.) `saga notify` covers the summary by reading recorded state instead, and works for every way of running saga.

**Linking the report.** `saga report` publishes to a URI you choose (`--output gs://…`), and saga never learns how that bucket is served — so the browsable URL has to be configured:

```yaml
notifications:
  slack:
    report_url: https://storage.example.com/saga_report.html
```

It renders as a footer link on every digest, failing or recovered, labelled by saga rather than by you — saga knows what the URL is, so every project's digest says the same thing about it. Deriving the URL is not possible: a `gs://` URI is not browsable, and whether a bucket is reachable at `storage.googleapis.com`, behind a load balancer, or on a custom domain is a property of the deployment.

**Posting through a borrowed app.** `username` and `icon_emoji` default to `dlt-saga`, so a digest is attributable even when sent through an app installed for something else. With `token` that needs the `chat:write.customize` scope.

Without the scope Slack does not refuse — it posts the message under the app's own name and reports success, so the override silently does nothing. saga compares the name it asked for against the one Slack actually used and warns once per run:

```
Slack posted under the app's own name, not 'dlt-saga' — the app lacks the
chat:write.customize scope. Grant it to label these as dlt-saga, or set
notifications.slack.username to null to stop asking.
```

The message body identifies itself either way: the context line carries `dlt-saga`, as does the notification text.

**Which transport to pick.** A token is usually easier to operate: one credential covers every channel, the app **joins the channel itself** on `not_in_channel` rather than failing, and routing elsewhere is a config change rather than a new webhook. A webhook needs no app install and no scopes, so it is the lighter option when you only ever post to one channel. With a token the app needs `chat:write`, plus `chat:write.public` or membership of the target channel.

**Failure to notify never fails a run.** A Slack outage, a revoked webhook, or a malformed payload is logged as a warning and the run continues; requests are retried on timeouts, connection errors, `429`, and `5xx`, but not on other `4xx` (a bad payload would only fail again). An empty selection still posts an `on_run_complete` digest with `notify_on: always`, so a scheduled run whose selector stopped matching does not pass silently.

### Historize Placement

Controls where historized tables are created relative to their source tables. **This is effectively write-once** — changing `placement` after the first run orphans existing historized tables (no migration is performed automatically).

```yaml
historize:
  placement: table_suffix    # default
  table_suffix: _historized  # suffix appended to the table name
```

```yaml
historize:
  placement: schema_suffix   # parallel schema, same table name
  schema_suffix: _historized # suffix appended to the schema name
```

| Value | Result | Example |
|-------|--------|---------|
| `table_suffix` (default) | Same schema, suffixed table name | `dlt_google_sheets.customers_historized` |
| `schema_suffix` | Parallel schema, unchanged table name | `dlt_google_sheets_historized.customers` |

Per-pipeline `historize.schema_name` and `historize.table_name` always override the project-level placement strategy when set explicitly.

### Log Tables

Internal tracking table names. **Do not change after first run** — renaming these tables orphans existing tracking data and breaks incremental state:

```yaml
log_tables:
  load_info: "_saga_load_info"
  historize_log: "_saga_historize_log"
  execution_plans: "_saga_execution_plans"
  executions: "_saga_executions"
  native_load_log: "_saga_native_load_log"
  notify_log: "_saga_notify_log"
```
