# Pipeline Types

Each pipeline type is configured with a YAML file in `configs/<source_type>/`. The framework auto-discovers configs and resolves the correct implementation.

---

## API

REST API sources with pagination and incremental cursor support. Create a config in `configs/api/<api_name>/`.

The framework uses polymorphic pipeline loading — implementations resolve from most specific to least specific:

1. `pipelines/api/<api_name>/<endpoint>/pipeline.py` (config-specific)
2. `pipelines/api/<api_name>/pipeline.py` (API-specific)
3. `pipelines/api/pipeline.py` (base API pipeline)

### Basic

```yaml
# configs/api/myservice/users.yml
base_url: "https://api.example.com"
endpoint: "/users"
auth_type: "bearer"
auth_token: "googlesecretmanager::project::api-token"
response_path: "data"           # JSON path to the records array

write_disposition: "append"
tags: ["daily"]
```

### Authentication

Set `auth_type` and the matching credential field(s). Every credential accepts a
plain value or a secret URI (`googlesecretmanager::…`, `azurekeyvault::…`,
`env_secret::VAR`) — prefer secret URIs.

| `auth_type` | Fields | Header sent |
|-------------|--------|-------------|
| `none` (default) | — | none |
| `api_key` | `auth_token`, optional `auth_header_name` (default `X-API-Key`) | `<header_name>: <token>` (or `?<auth_param_name>=<token>` with `auth_location: query`) |
| `bearer` | `auth_token` | `Authorization: Bearer <token>` |
| `basic` | `auth_username`, `auth_password` | `Authorization: Basic <base64(user:pass)>` |
| `token_request` | `auth_token_request`, optional `auth_header_name` | `Authorization: Bearer <token>`, or `<header_name>: <token>` (the token is fetched first, see below) |

```yaml
# HTTP Basic authentication
auth_type: "basic"
auth_username: "env_secret::API_USER"
auth_password: "azurekeyvault::https://my-vault.vault.azure.net::api-password"
```

For APIs that read the key from the query string instead of a header, set
`auth_location: query` and name the parameter with `auth_param_name`:

```yaml
# Sends ?api_key=<token> on every request, including paginated ones
auth_type: "api_key"
auth_token: "googlesecretmanager::project::api-key"
auth_location: "query"          # header (default) | query
auth_param_name: "api_key"
```

Prefer the header when the API accepts both: a URL can end up in proxy and
server access logs outside saga's control.

The key is added to every request's query parameters, alongside pagination and
incremental params. A `next_url` link that already carries the parameter is left
as-is. Because a query-string key is part of the request URL, it is masked in
log output in both raw and URL-encoded form. Keep the key out of `query_params`
itself — a `{{ env_var() }}` there renders the key into the execution plan.

#### Token request (login step)

For APIs where a token has to be fetched before the data requests (a login
endpoint, or OAuth2 client credentials), set `auth_type: token_request` and
describe the request that returns the token:

```yaml
auth_type: "token_request"
auth_token_request:
  url: "https://api.example.com/v1/auth"    # absolute URL of the token endpoint
  body:
    client_id: "my-client"
    secret: "azurekeyvault::https://my-vault.vault.azure.net::client-secret"
  body_format: "json"                       # json (default) | form
  headers:                                  # optional
    X-Api-Key: "env_secret::EXAMPLE_API_KEY"
  token_path: "access_token"                # dot path in the JSON response (default)
auth_header_name: "X-Token"                 # optional; default is Authorization: Bearer <token>
```

| Key | Default | Description |
|-----|---------|-------------|
| `url` | required | Absolute URL of the token endpoint. Sent as a `POST`. |
| `body` | none | The request body. String values may be secret URIs, also in nested values. |
| `body_format` | `json` | `json` sends the body as JSON, `form` as `application/x-www-form-urlencoded`. |
| `headers` | none | Headers for the token request. Values may be secret URIs. |
| `token_path` | `access_token` | Dot path to the token in the JSON response, e.g. `data.token`. Not used when the response is the token itself (a bare JSON string). |

OAuth2 client credentials is the same block with a form body:

```yaml
auth_type: "token_request"
auth_token_request:
  url: "https://login.example.com/oauth/token"
  body_format: "form"
  body:
    grant_type: "client_credentials"
    client_id: "my-client"
    client_secret: "googlesecretmanager::project::client-secret"
```

- The token is requested on the first data request and reused for the rest of
  the run. The token request gets the same retries as any other request.
- Pipelines running in the same process with the same `auth_token_request`
  share one token, so a group of pipelines against one source authenticates
  once. Set the block once for the source through folder defaults in
  `saga_project.yml`; blocks that differ in any key get separate tokens.
- When the API answers `401`, a new token is requested and that request is
  repeated once, so a token that expires partway through a paginated run is
  renewed. A second `401` fails the run. If another pipeline has already
  renewed the shared token, it is reused instead of requested again.
- Secret URIs are resolved when the token request is sent, and the token itself
  is masked in log output.
- If the token request fails, or its response has no token at `token_path`, the
  error names the keys that were sent or received, never their values.
- With `auth_header_name` the token is sent as-is in that header, without the
  `Bearer` prefix.

Not covered: a token sent as a query parameter, and token endpoints that take
the client id and secret as an HTTP Basic header.

For auth schemes not covered here, override `_get_auth_headers()` (or
`_get_auth_params()` for query-string credentials) in a custom adapter (see
[Plugin Development](Plugin-Development)). An adapter that fetches its own token
can also override `_refresh_auth()` to discard it and return `True`: the
configured request is then repeated once after a `401`.

### With pagination

```yaml
# configs/api/myservice/events.yml
base_url: "https://api.example.com"
endpoint: "/events"
auth_type: "bearer"
auth_token: "googlesecretmanager::project::api-token"
response_path: "data"

pagination:
  type: cursor                  # offset, page, cursor, next_url
  cursor_path: "meta.next_cursor"
  cursor_param: "cursor"
  limit: 100
  limit_param: "per_page"

page_delay: 0.2                 # seconds between requests (rate limiting)

write_disposition: "append"
tags: ["daily"]
```

Every strategy stops on its natural end (empty page, exhausted cursor/URL, or a
reported `total_path`) and is capped by `max_pages` (default 10,000) as a
backstop — reaching the cap logs a truncation warning.

**Explicit stop condition.** Some APIs keep returning a cursor or `next_url`
even on the last page and instead signal completion in a separate field, which
would otherwise page all the way to the `max_pages` cap. Add `stop_path` (a
dot-path into the response) to end pagination after the current page:

```yaml
pagination:
  type: next_url
  next_url_path: "links.next"
  stop_path: "meta.is_last"     # stop when this value is truthy (e.g. is_last: true)
```

If the flag is inverted (e.g. `has_more: false`), pair it with `stop_value`:

```yaml
pagination:
  type: next_url
  next_url_path: "links.next"
  stop_path: "has_more"
  stop_value: false             # stop when the value equals this
```

`stop_path` works with every pagination type; the current page's records are
always yielded before stopping.

### Rate limits

When the API documents a request rate, declare it and the pipeline stays under
it instead of running into `429` responses and backing off:

```yaml
rate_limit:
  requests: 10        # at most 10 requests...
  per_seconds: 10     # ...in any 10 seconds
```

A request is sent when fewer than `requests` earlier requests are still waiting
for a response or got one within the last `per_seconds`; otherwise it waits for
a slot. Counting from the response rather than the send keeps the API's count
under the limit even when response times vary. The limit covers every request
the pipeline sends: pages, requests an adapter sends through `_send_request`,
retries and token requests, across all of the pipeline's threads.

The limit is per pipeline. Pipelines that share an API's budget (for example a
per-account limit) don't coordinate, so give each a share of it. Retries on
`429` still apply, for limits that are shared with other clients or not known in
advance.

How long a retry waits after a `429` is decided in this order, each wait capped
at 300 seconds:

1. The `Retry-After` header, when the response has one.
2. Otherwise the reset time in `RateLimit-Reset`, `X-RateLimit-Reset` or
   `X-Rate-Limit-Reset`, given as the seconds left or as a Unix timestamp. A
   reset is skipped when the matching `-Remaining` header shows requests left:
   the `429` then comes from another limit than the one the headers describe.
3. Otherwise the exponential backoff set by `retry_backoff_base`.

A limit that reopens later than the retries can wait for (`max_retries` waits of
up to 300 seconds) still fails the run, after those waits.

`page_delay` only spaces the pages of one paginated request; prefer
`rate_limit` when the API states its limit.

### Incremental loading

Enable `incremental` and name the column whose high-water mark seeds the cursor.
The resolved cursor is the max already-loaded value of `incremental_column`
(falling back to `initial_value` on the first run), substituted into
`query_params` wherever the `{incremental_value}` placeholder appears — so the
API only returns new rows. This is idempotent and self-healing: a missed run is
caught up on the next run.

```yaml
incremental: true
incremental_column: "created_at"   # column read from the destination for the watermark
initial_value: "2024-01-01"        # cursor for the first run

query_params:
  updated_since: "{incremental_value}"   # cursor is substituted here before the request
```

`{incremental_value}` is required somewhere in `query_params` when `incremental`
is enabled — without it the cursor cannot filter the request. `{incremental_column}`
is also available if the API expects the column name as a parameter.

Backfill from a chosen point with `--start-value-override` (this wins over the
tracked watermark for the run):

```bash
saga ingest --select "api__myservice__events" --start-value-override "2024-03-01"
```

> The `{incremental_value}` placeholder is for a single cursor on one filter
> param. If your API takes a **date range** (`from`/`to`, `startDate`/`endDate`),
> use the date-window adapter below instead — it handles the range, overlap and
> backfill for you.

### Date-window incremental (`dlt_saga.api.date_window`)

Most incremental APIs are queried by a date range: "give me everything between
`from` and `to`." The `dlt_saga.api.date_window` adapter does the bookkeeping —
resume from the warehouse high-water mark, re-fetch a small `overlap` to catch
late-arriving or corrected rows, and load a `[start, end]` window — so you never
hardcode "yesterday" (which can't recover from a missed run). For the common case
it needs **no Python**:

```yaml
# configs/api/myservice/events.yml
adapter: dlt_saga.api.date_window
tags: [daily]
write_disposition: "merge"          # delete-insert on the date column → idempotent re-runs
merge_key: "event_date"

base_url: "https://api.example.com"
endpoint: "/events"
response_path: "data"

incremental_column: "event_date"    # the warehouse column whose MAX seeds the cursor
initial_value: "2024-01-01"         # first-run start (or set on_first_run)
overlap: 2                          # days to re-fetch: 1 = just the watermark day
                                    # (inclusive, default), 2 = it + the day before, 0 = none

start_param: "from"                 # query params that receive the window bounds
end_param: "to"
date_format: "%Y-%m-%d"
# window_end: today | yesterday      (default: today)
# per_period_requests: true          (one request per day, for single-date APIs)
# load_batch_days: 90                (load and commit the window 90 days at a time)
# pagination: { ... }                (paginates the window when set)
```

> **Pair it with `merge`, `scd2`, or `+historize`.** `overlap` deliberately
> re-fetches already-loaded days to catch late/corrected rows, so every run
> re-emits those rows. With `merge` (delete-insert on the date column), `scd2`,
> or `+historize` the re-fetched rows reconcile against what's there; with plain
> `append` the overlap days **duplicate on every run**. The example above uses
> `merge` for exactly this reason.

Backfill a specific range with the standard override (wins over the watermark):

```bash
saga ingest --select "api__myservice__events" --start-value-override 2024-03-01 --end-value-override 2024-03-31
```

#### Long windows: `load_batch_days`

By default the whole window is one load, so nothing is committed until every
row has been fetched. On a first run or a backfill covering years, a failure
near the end loses all of it. `load_batch_days` splits the window into
consecutive batches of at most that many days, oldest first, and loads each
before the next is fetched:

```yaml
load_batch_days: 90
```

- A run that fails keeps the batches it had loaded. The next incremental run
  resumes from them, because the window starts at the newest date in the table.
- The log has one line per batch when it starts and one when it is committed.
- It combines with `per_period_requests` (one request per day inside each
  batch), with `pagination`, and with a `_fetch_window` override, which is
  called once per batch.
- Every batch is a complete load, also one with no rows, so many small batches
  add load overhead. Size it to how much work you can afford to redo, not to
  the request size.
- It is refused with `write_disposition: replace` (every batch would replace
  the table) and with `min_rows` (the row count is checked per load, so a batch
  covering a quiet period would fail the run).
- Load records in `_saga_load_info` are written when the run finishes. A run
  that fails partway leaves its committed batches without them.

A backfill with `--start-value-override` does **not** resume by itself: the
override wins over the watermark, so running the same command again starts from
the first batch. Take the last "committed" line from the failed run's log and
restart from the day after it. With `merge` a full rerun only costs time; with
`append` it loads the committed batches a second time.

When the API doesn't take the window as plain query params — a report body, a
custom cursor, per-row enrichment — subclass `DateWindowApiPipeline` and override
**`_fetch_window(start, end)`**. You keep the window resolution, `overlap`,
backfill and watermark logic; you only describe how to fetch one window:

```python
from dlt_saga.pipelines.api.date_window import DateWindowApiPipeline


class MyReportPipeline(DateWindowApiPipeline):
    def _fetch_window(self, start, end):
        report = self.client.run_report(start, end)  # your request shape
        return self._rows_from(report)
```

Other override points for less common needs: `resolve_window()` (e.g. ISO-week
periods instead of days), `iter_days()`, `_render_date()`.

#### Custom-client pipelines (no REST request layer)

The window logic is transport-agnostic. A pipeline that talks to its source
through its own SDK/HTTP/DB client (a plain `BasePipeline`, not `BaseApiPipeline`)
gets the same idempotent windowing, `load_batch_days` included, by mixing in
`DateWindowResolver` and returning `window_resources()` from `extract_data`. Use
the same `DateWindowConfig` fields (`overlap`, `timezone`, `window_end`,
`on_first_run`, `incremental_column`, `initial_value`, `load_batch_days`) on your
config, expose a `window_config` property pointing at it, and implement two
methods: `_fetch_window(start, end)` returns the records of one window, and
`_resource(records)` wraps them in the `(resource, description)` pair to load:

```python
from dlt_saga.pipelines.base_pipeline import BasePipeline
from dlt_saga.pipelines.date_window import DateWindowConfig, DateWindowResolver


class MySourceConfig(DateWindowConfig, MyBaseConfig): ...


class MySourcePipeline(DateWindowResolver, BasePipeline):
    @property
    def window_config(self):
        return self.source_config  # carries the DateWindowConfig fields

    def extract_data(self):
        return self.window_resources()

    def _fetch_window(self, start, end):
        for day in self.iter_days(start, end):
            yield from self.client.fetch(day)  # your client

    def _resource(self, records):
        return dlt.resource(records, name=self.table_name), "…"
```

`window_resources()` resolves the window, splits it into batches when
`load_batch_days` is set, and fetches each batch only after the one before it has
been loaded. Return it as is: collecting it into a list fetches every batch before
the first is loaded.

`resolve_window()` reads the watermark via `self.destination.get_max_column_value`,
so the host just needs the standard `BasePipeline` attributes (`destination`,
`pipeline`, `table_name`).

A pipeline that calls `resolve_window()` itself has to split the window with
`load_batches(start, end)` and yield one resource per batch, or `load_batch_days`
has no effect. Saga warns before the load when a window resolved under
`load_batch_days` was never split.

Some tables in the same adapter may not be windowed, for example a full dump of
reference data. To stamp them with the run's date, call `window_end_date()` (today
or yesterday per `window_end`, in the configured `timezone`) rather than
re-deriving it from `datetime.now()`.

#### `overlap` semantics

`overlap` is the number of already-loaded days to **re-fetch** to catch
late-arriving/corrected data: `0` = none (resume the day after the watermark),
`1` = re-fetch the watermark day itself (inclusive — the default), `N` = the
watermark day plus the `N-1` days before it.

> **`overlap: 0` is only safe with `window_end: yesterday`.** With the default
> `window_end: today` the watermark day is loaded only up to run time (a partial
> day), so resuming the day *after* it silently drops rows that arrive later the
> same day. The framework warns on the `overlap: 0` + `window_end: today`
> combination. Use `overlap >= 1` to re-fetch the watermark day, or
> `window_end: yesterday` to only ever load complete days.

---

## Database

SQL databases via [ConnectorX](https://github.com/sfu-db/connector-x) with Apache Arrow for high-performance extraction.

**Supported databases:** PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, SQLite, Redshift, ClickHouse, BigQuery, Trino

### Connection string

```yaml
# configs/database/mydb/customers.yml
connection_string: "postgresql://user:pass@host:5432/mydb"

source_table: "customers"

write_disposition: "merge"
primary_key: "customer_id"
tags: ["daily"]
```

### Individual components

```yaml
# configs/database/mydb/customers.yml
database_type: "postgres"  # postgres, mysql, mssql, oracle, etc.
host: "db.example.com"
port: 5432
source_database: "mydb"
username: "googlesecretmanager::project::db-user"
password: "googlesecretmanager::project::db-password"

source_table: "customers"
# OR: query: "SELECT * FROM customers WHERE active = true"

# Incremental loading (optional)
incremental: true
incremental_column: "updated_at"
initial_value: "2025-01-01"

write_disposition: "merge"
primary_key: "customer_id"
tags: ["daily"]
```

---

## Filesystem (GCS, SFTP, Google Drive, local)

Extracts files from cloud storage or local paths. Supports CSV, JSON, JSONL, and Parquet.

```yaml
# configs/filesystem/mybucket/events.yml
filesystem_type: "gs"  # gs (GCS), sftp, gdrive (Google Drive), file (local)
bucket_name: "my-bucket"
file_glob: "data/events/*.parquet"
file_type: "parquet"   # csv, json, jsonl, parquet

# CSV-specific
csv_separator: ","

# Incremental loading
incremental: true
incremental_column: "modification_date"
initial_value: "2024-01-01"

write_disposition: "append"
tags: ["hourly"]
```

### Change detection

The `filesystem`, `google_sheets` and `sharepoint` adapters skip extraction when the source is unchanged since the last load that wrote rows — no modified files, an untouched spreadsheet, an untouched SharePoint file. This is what keeps a frequently-scheduled pipeline over a rarely-changing source cheap.

The skip is only sound while an unchanged source implies a correct target, so it is confirmed against the target before being taken: a target that is **empty or missing** extracts anyway, logging

```
Extracting orders despite no source changes - the target is empty or missing
```

Without that confirmation an emptied target stayed empty indefinitely — every run saw an unchanged source, skipped, and reported success, and only `--force` broke the cycle. `min_rows` now prevents the most common way a target gets emptied ([Guarding against short loads](Configuration#guarding-against-short-loads-min_rows)), but a target can diverge from its watermark by other routes: a table dropped by hand, a `--full-refresh` that failed after the drop, an external truncate.

Two things worth knowing:

- **The check costs one metadata read.** On BigQuery it reads the table's row count from metadata with no query job; elsewhere it is a `SELECT 1 … LIMIT 1` probe. It runs only when change detection has already decided to skip.
- **An externally *dropped* table still needs `--full-refresh`.** The pipeline stops skipping, but dlt's own schema state still believes the table exists and the load fails against it. That is a loud failure rather than a silent one — which is the improvement — but recovery is not automatic.

`--force` bypasses change detection entirely and remains available.

### Snapshot date extraction

For snapshot-style pipelines where file paths encode the snapshot date (e.g. `snapshots/2024-03-15.parquet`):

```yaml
snapshot_date_regex: "\\d{4}-\\d{2}-\\d{2}"
snapshot_date_format: "%Y-%m-%d"
```

### GCS authentication

When `filesystem_type: gs` and no explicit `credentials:` are configured, the
filesystem client clears `GOOGLE_APPLICATION_CREDENTIALS` from the process
environment and falls through to **Application Default Credentials (ADC)** —
gcloud user credentials, the GCE/Cloud Run metadata server, or the active
profile's `run_as` impersonation. The active profile (and any `--target` you
selected) is therefore the single source of truth for identity. Run with
`--verbose` to see a debug log when GAC is cleared.

**Why this happens only for filesystem.** Other GCS-touching code paths
(BigQuery destination, `native_load`, the Cloud Run trigger, the Secret
Manager resolver) all route through `google.auth.default()`, which dlt-saga
monkey-patches inside `ImpersonationManager._activate_impersonation()` so
that GAC and `run_as` impersonation compose correctly. fsspec / gcsfs read
GAC directly at module load time and bypass that hook, so the env var is
cleared up-front instead.

**To use a specific service-account key file**, pass it explicitly through
the pipeline config:

```yaml
filesystem_type: "gs"
credentials:
  type: "service_account"
  project_id: "my-project"
  private_key: "googlesecretmanager::my-project::gcs-reader-key"
  client_email: "gcs-reader@my-project.iam.gserviceaccount.com"
```

This bypasses the GAC clearing and gives the resource the exact credentials
you specify.

### SFTP authentication

```yaml
filesystem_type: "sftp"
hostname: "sftp.example.com"
port: 22
bucket_name: "outgoing"          # remote directory
username: "googlesecretmanager::my-project::sftp-user"
password: "googlesecretmanager::my-project::sftp-password"
# or key-based: key_filename (path or key content) + key_passphrase
known_hosts: "googlesecretmanager::my-project::sftp-known-hosts"
```

`known_hosts` pins the server's host key: a path to a known_hosts file, or its content (e.g. the output of `ssh-keyscan -p <port> <hostname>`). When it's set, the connection is refused before any credential is sent unless the server presents a key listed for that host — for a port other than 22 the entry's host is written `[hostname]:port`, as `ssh-keyscan -p` does. Without `known_hosts`, any host key is accepted, so a server impersonating the host would receive the credentials.

### Google Drive

`filesystem_type: gdrive` reads files from Google Drive. Point it at either one file or a folder:

- **One file — `file_id`** (from the URL: `/file/d/<ID>/`). The file is fetched by ID, so only the file needs to be shared, and renaming or moving it doesn't break the pipeline. Leave out `bucket_name` and `file_glob`.
- **A folder — `bucket_name` + `file_glob`.** `bucket_name` is the folder ID (from the URL: `/folders/<ID>`) and `file_glob` is matched against file names below it (`**/` descends into sub-folders), through dlt's built-in Drive filesystem. The folder must be shared.

Shared Drives work. Everything else — CSV options, file metadata, incremental loading, change detection on the Drive `modifiedTime` — behaves as for any other filesystem.

**Requires:** `pip install "dlt-saga[google-sheets]"` (also included in `dlt-saga[gcp]`)

```yaml
# configs/filesystem/finance/budget_traffic.yml
filesystem_type: "gdrive"
file_id: "1K3inwXnusgjfDz9RQhqgziCuVUtmEx0O"
file_type: "csv"
csv_separator: "\t"
credentials: "googlesecretmanager::my-project::drive-reader-credentials"
write_disposition: "replace"
```

```yaml
# configs/filesystem/partner_drops/orders.yml
filesystem_type: "gdrive"
bucket_name: "1AbCdEfGhIjKlMnOpQrStUvWxYz"  # Drive folder ID
file_glob: "orders_*.csv"
file_type: "csv"
credentials: "googlesecretmanager::my-project::drive-reader-credentials"
incremental: true
write_disposition: "append"
```

Credentials always use the `drive.readonly` scope. `credentials` takes service account JSON — as an object, a JSON string, or a secret URI holding it — or a key file path; secret URIs are resolved wherever they appear, including inside the object. Without `credentials`, Application Default Credentials are used (including `run_as` impersonation). Share the file or folder with that identity — the scope alone grants no access to files.

Things to know:

- **Only binary files can be read.** Native Google files (Sheets, Docs) have no downloadable content; load Sheets with the [Google Sheets](#google-sheets) adapter. A `file_id` pointing at one fails with that advice; a glob with an extension (`*.csv`) skips them naturally.
- **Folder paths are resolved by name.** Drive allows several files with the same name in one folder; a path that matches more than one fails instead of picking one. Use `file_id` when a single file is all you need.

---

## Google Sheets

Extracts data from Google Sheets using the Drive API, with change detection to avoid redundant loads.

**Requires:** `pip install "dlt-saga[google-sheets]"` (also included in `dlt-saga[gcp]`)

Set `credentials` to the service account, typically once as a group default in `saga_project.yml`, and grant that service account Viewer access to the spreadsheets. `credentials` takes service account JSON — as an object, a JSON string, or a secret URI holding it — or a key file path. Without it, Application Default Credentials are used.

```yaml
# saga_project.yml
pipelines:
  google_sheets:
    credentials: "googlesecretmanager::my-project::sheets-reader"
```

`secret_id` (a bare Secret Manager secret name, resolved against `providers.google_secrets.project_id`) and the project-level `providers.google_secrets.sheets_secret_name` default are deprecated but still work, with a warning on each run. To migrate, replace `secret_id: <secret>` with `credentials: "googlesecretmanager::<project>::<secret>"`. A pipeline that has both uses `credentials` and ignores `secret_id`, with a warning — so a `credentials` group default overrides any per-pipeline `secret_id` left behind; give such a pipeline its own `credentials` instead.

```yaml
# configs/google_sheets/my_sheet.yml
spreadsheet_id: "YOUR_SPREADSHEET_ID"  # From the URL
sheet_name: "Sheet1"
range: "A:Z"

write_disposition: "replace"
tags: ["daily"]
```

Each config reads one tab, picked by `sheet_name` or `sheet_id` (set one). `sheet_id` is the tab's numeric ID — the `gid` in the URL (`.../edit#gid=0`) — and keeps working when someone renames the tab, where `sheet_name` would break the pipeline:

```yaml
spreadsheet_id: "YOUR_SPREADSHEET_ID"
sheet_id: 0  # gid of the first tab
```

The current tab name is looked up in the same metadata call that fetches the spreadsheet title, so `sheet_id` costs no extra API call. An unknown `sheet_id` fails with the available IDs and names.

---

## SharePoint

Downloads a file from SharePoint via the SharePoint REST API, authenticating
with Entra ID app-only (certificate) authentication.

**Requires:** `pip install "dlt-saga[sharepoint]"` (also included in `dlt-saga[azure]`)

```yaml
# configs/sharepoint/my_report.yml
adapter: dlt_saga.sharepoint

# Authentication — Entra ID app-only with a certificate (recommended)
client_id: "<entra-application-client-id>"
certificate: "azurekeyvault::https://my-vault.vault.azure.net::MY-SP-CERT"
# certificate_password: "..."   # only if the private key is encrypted
tenant_id: "<azure-ad-tenant-id>"

# File location
site_url: "https://contoso.sharepoint.com/sites/MyTeam"
file_path: "/sites/MyTeam/Shared Documents/reports/weekly.xlsx"
file_type: xlsx      # xlsx, csv, json, jsonl

# Excel-specific (optional)
sheet_name: "Data"
header_row: 1

write_disposition: "replace"
tags: ["daily"]
```

`certificate` must resolve to a PEM containing the certificate **and** its
private key. Register an Entra ID application, upload the certificate's public
key, and grant it the `Sites.Selected` (preferred) or `Sites.Read.All`
application permission on the target site(s). The `client_id` is that
application's ID.

### Legacy Azure ACS authentication (deprecated)

> **Deprecated.** Microsoft retired Azure ACS for SharePoint Online; it stopped
> working on **2 April 2026**. Use the certificate method above. This path
> remains only as a migration bridge and may no longer acquire tokens.

Instead of `client_id`/`certificate`, set a URL-encoded OAuth2 form body:

```yaml
token_request_body: "azurekeyvault::https://my-vault.vault.azure.net::MY-SP-TOKEN-BODY"
tenant_id: "<azure-ad-tenant-id>"
```

The `token_request_body` must resolve to:

```
grant_type=client_credentials&client_id=<app-id>@<tenant-id>&client_secret=<secret>&resource=00000003-0000-0ff1ce00-000000000000/<host>@<tenant-id>
```

> The key was previously named `auth_secret`. That name still works but is
> deprecated (it logs a warning) — rename it to `token_request_body`.

---

## Native cloud-storage loader

Bulk-loads Parquet, CSV, or JSONL files from cloud storage directly into the warehouse using destination-native mechanics (BigQuery external tables, Databricks `COPY INTO`). Designed for sources with >1 000 files or >1 GB per run where dlt's extract/normalize overhead would be prohibitive.

See the **[Native Cloud-Storage Loader](Native-Load)** page for full documentation.

```yaml
# configs/native_load/my_bucket/orders.yml
adapter: dlt_saga.native_load
tags: [daily]

source_uri: gs://my-bucket/exports/orders/
file_type: parquet                     # parquet | csv | jsonl

write_disposition: append+historize
primary_key: [order_id]

historize:
  track_deletions: true
```

Supported destinations: **BigQuery** (`gs://`) and **Databricks** (`gs://`, `abfss://`).

---

## Custom pipeline implementations

For sources not covered by built-in types, write a custom `BasePipeline` subclass and register it via `packages.yml`. See [Plugin Development](Plugin-Development).

```yaml
# configs/api/myservice/data.yml
adapter: myorg.api.myservice   # References your registered plugin namespace
tags: [daily]
write_disposition: append
```

See [Configuration](Configuration) for the full list of common config fields.
