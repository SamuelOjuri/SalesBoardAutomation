# Sales Board Automation

The backend implements the frozen Phase 0 safety contract through the Phase 8
validation and security gates. The FastAPI webhook and background worker run
as separate processes against the same PostgreSQL queue.

## Backend foundation

The FastAPI service uses Pydantic Settings, SQLAlchemy 2, Alembic, PostgreSQL,
`requests`, and `tenacity`. The installed dependency set also includes
`extract-msg` and `google-genai` for the extraction phases that follow.

Phase 1 persists four records:

- `webhook_events`: authenticated event intake with a unique idempotency key;
- `processing_items`: one durable state record per Sales item;
- `processing_jobs`: leased, retryable work with one active job per Sales item;
- `processing_audits`: append-only processing decisions and outcomes.

The database enforces one active `scheduled`, `running`, or `retry_wait` job for
each board/item pair. A job stores its canonical input asset manifest and a
SHA-256 revision derived from each asset's ID, filename, size, and creation
timestamp. PostgreSQL triggers prevent that identity from changing and prevent
audit rows from being updated or deleted.

## Behavioral contract

The immutable contract in `backend/app/behavioral_contract.py` requires the
pipeline to:

- process only current `.msg` and `.eml` email files;
- publish the alphabetic project postcode area;
- exclude Accounts carrying Duplicate label ID `1`;
- leave ambiguous Account matches unresolved;
- fill only empty Sales values and preserve different human values;
- process Postcode and Accounts independently; and
- treat email content and model output as untrusted data.

The reference implementation is pinned to commit
`ef321095ed96a7dde6543b89da58b2689e76a53d`.

## Startup schema gate

`backend/app/publication_gate.py` starts with publication disabled. During
FastAPI startup, the Monday client requests typed column `settings` for the
three configured contract columns and passes the authoritative board to
`validate_schema_at_startup`. `settings_str` is accepted only by the validator
to support the supplied legacy schema snapshot.

```python
publication_gate = validate_schema_at_startup(monday_client.load_sales_board_schema)
```

Publication is enabled only when the live schema matches all configured column
IDs and types, the Accounts relation targets only board `1654217230`, and all
123 configured Postcode labels retain their expected IDs. A schema fetch error
or any drift leaves intake and analysis available but keeps publication
disabled.

Every Monday mutation boundary must enforce the gate immediately before a
write:

```python
publication_gate.require_publication_enabled()
```

## Monday intake

Monday sends Email File changes to `POST /api/monday/webhooks`. Challenge
requests are echoed as required by Monday. Event requests require HTTPS and
either an expiring HS256 bearer token signed with `MONDAY_SIGNING_SECRET` or a
shared secret supplied as `X-Monday-Webhook-Secret` (the reference-compatible
`token` query parameter is also accepted).

The endpoint persists the authenticated event and its deterministic
idempotency key before fetching any item data. It then re-fetches the Sales item
from Monday and queues work only when the event and authoritative snapshot meet
all of these conditions:

- the board is the configured Sales board;
- the changed column is `file_mm5erpbb`;
- the item is not in a group listed by `PROCESSING_EXCLUDED_GROUP_IDS`
  (`group_mm5eqjq4`, Completed Folder, by default);
- the item is active; and
- the current Email File membership includes at least one `.msg` or `.eml`.

Only assets listed in the Email File column are inputs. The queue manifest is
sorted by numeric asset ID and its revision covers asset ID, filename, size,
and creation timestamp. Duplicate webhook delivery returns the existing event
without another Monday read or job. A changed snapshot coalesces with an active
job and records a supersession request without mutating that job's immutable
input identity.

`download_email_assets` provides the worker-facing download boundary. It uses
the freshly fetched, time-limited `public_url` through a session that carries no
Monday API credentials, checks the metadata size, computes SHA-256, and deletes
the temporary directory on every exit path.

## Email and postcode extraction

`backend/app/services/email_parser.py` parses verified `.eml` and `.msg` files.
It prefers plain-text message bodies and falls back to visible HTML text, then
extracts text from PDFs and non-inline supported images through an injected
multimodal client. Inline images are excluded by default so internal signature
logos cannot become requester-company evidence. DOCX text is extracted locally
from bounded WordprocessingML document, header, footer, footnote, and endnote
parts; archive-member, expanded-size, and XML-part limits fail closed on unsafe
or malformed files. If extraction of a supported PDF, DOCX, or non-inline image
fails, the worker retries the job instead of completing from partial evidence.
Files are processed in numeric asset-ID order, and their size and SHA-256 are
revalidated immediately before parsing.

`backend/app/services/postcode.py` sends the combined untrusted content to the
configured Gemini model using a strict Pydantic response schema that can
return only the project-location postcode, its supporting project/address
evidence, and an explicitly stated requester company. Trusted requester metadata
is derived before model extraction and is
kept outside the untrusted-content boundary. The prompt and schema explicitly
exclude sender, recipient, signature, and correspondence addresses from
postcode selection. Model-supplied company evidence is accepted only when it
occurs as consecutive whole tokens in the extracted content and is not listed
in `INTERNAL_COMPANY_ALIASES`. Company is secondary account-matching evidence
only. Malformed or augmented model output is rejected.

The model identifies the current project from the latest subject and unquoted
message, then uses older messages or attachments only for that same project.
`postcode_evidence.py` checks that the current-project quote comes from the
owning email's latest section, that a distinctive literal project name or stable
reference occurs in both project quotes, and that the source-project quote and
address quote occur in the same individual message or attachment. Quotes tolerate
case, whitespace, and reply-prefix differences; they cannot be stitched across
sources. The selected full postcode must occur in the address quote, and an
area-only selection must have an explicit structured Project-area suffix.
Simple unnamed enquiries still work with an address quote, provided there is
no quoted history, no competing email, and at most one processed attachment.
Identifying which named project is active and which address is a site address
remains a model decision; these checks validate its supporting evidence rather
than inferring locations from project names.

When the model omits a postcode, a deterministic fallback accepts only a
one- or two-letter area explicitly written as a comma-separated suffix in a
structured `Project`, `Project Name`, or `Project Details` field (for example,
`Project: Luton Sixth Form College, LU`). It never derives an area from a place
name, subject, filename, address, or prose. Conflicting structured candidates,
or a disagreement between the model and the structured field, fail closed.
The fallback runs within the evidenced current project's sources. Without model
evidence it is limited to the latest message; quoted/attachment candidates need
the project/address evidence even when the model's postcode itself is null.
An invalid model selection or invalid evidence cannot trigger a fallback from
another project. Existing normalization, dropdown mapping and fill-only
publication behavior remain in place.

The extracted postcode is reduced to its alphabetic area using the pinned
reference behavior. `MondayClient.load_postcode_dropdown_column` obtains the
live typed dropdown settings, and the resolver returns a value only for one
unambiguous existing label on `dropdown_mm60y5x8`; it never creates a label.
For example, `WA4 6NL`, `wa4 6nl`, and `wa46nl` all resolve to `WA`, then to
label ID `115` when that label is present in the live settings. Missing and
unmapped postcodes produce no Monday value.

Extraction results contain only the area, resolved label ID/value, normalized
company evidence, input asset IDs, and an extracted-text SHA-256. Raw email and
attachment content, including the model's supporting quotes, is not persisted
in results or logged. Every job's pipeline identity is
derived from the release, exact `GEMINI_MODEL`, postcode extraction,
normalization, and dropdown-label mapping revisions, requester-identity
revision, and Account matching revision. If `PROCESSING_PIPELINE_VERSION` is
set, it must exactly match that canonical identity or startup fails. Bump the
corresponding revision constant in `backend/app/config.py` whenever a prompt,
response schema, normalization, dropdown-label mapping, requester rule, or
matching rule changes.

## Requester identity and Accounts index

`backend/app/services/requester_identity.py` prefers an external top-level
sender, then inspects forwarded header blocks in newest-first order when the
top-level sender is internal. Addresses are lower-cased and IDNA-normalized;
registrable domains are derived from an offline public-suffix snapshot. Generic
email providers are retained as requester addresses but are never automatic
domain evidence. `REQUESTER_DOMAIN_ALIASES` is a JSON object of exact sender
hosts to verified business domains. Exact-host scope preserves tenant evidence
for approved relay services without treating every tenant on the relay's
registrable domain as the same company. The selected sender's message section
is also inspected deterministically for signature lines labelled `W`, `Web`, or
`Website`. Direct HTTP(S) destinations and known Cuda LinkProtect or Microsoft
Safe Links destinations are reduced to offline-normalized registrable domains;
unlabelled legal links and websites in older quoted messages are ignored.

`backend/app/services/accounts.py` loads every Accounts page through typed
Monday column values, including the final page whose cursor is null. Only
Duplicate label ID `1` excludes an item, while null and empty values remain
eligible. Complete indexes are cached for 15 minutes by default
(`REFERENCE_INDEX_CACHE_TTL_SECONDS`, previously five minutes), so a newly
created or edited Account or Contact can take up to that long to become
matchable. Workers share durable
PostgreSQL snapshots for both Accounts and Contacts. One worker refreshes all
pages under a database row lock; other workers reuse its complete snapshot.
Freshness is measured from that refresh using the database clock, so reads and
worker restarts do not extend the cache window. A failed refresh rolls
back without publishing partial data or serving an expired snapshot. Snapshots
are isolated by board, index format, API endpoint/version, and a hash of the
ingestion credential. Contacts snapshots contain email hashes rather than raw
email addresses. Forced refreshes and cache clears affect all workers using the
same snapshot. A selected Account is
always re-fetched, must belong to the configured Accounts board, and must still
be active and unflagged before publication.

When a direct requester domain belongs to multiple eligible Accounts and exact
company-name evidence does not resolve the ambiguity, the resolver loads the
complete Contacts board through typed Email and Accounts-relation values. It
matches only the exact normalized email address selected by the trusted
requester-identity rules. The address is retained across durable checkpoints
only as a SHA-256 digest. A Contact match resolves an Account only when exactly
one active Contact has that email, the Contact links to exactly one eligible
Account, that Account is one of the direct-domain candidates, and company-name
evidence does not conflict. Duplicate Contacts, multi-Account links, contacts
outside the candidate set, and malformed Contact data fail closed.

Direct domain matching remains the primary automatic Account rule.
When more than one eligible Account has the requester's direct domain, a unique
exact normalized company-name match within those domain candidates resolves the
Account; missing, unmatched, or non-unique name evidence remains unresolved.
`ACCOUNT_REQUESTER_DOMAIN_ALIASES` is a JSON object keyed by Account item ID;
each value is a list of independently verified requester domains. An
Account-specific alias can match only when the requester domain is approved and
an explicit signature website domain equals that eligible Account's stored
email domain. A unique exact company name may agree with that decision, but a
name identifying another Account blocks it. Alias-only, wrapper-only, and
conflicting evidence remains unresolved.

Generate a fresh JSON export of the complete Accounts board from the repository
root with:

```powershell
$env:PYTHONPATH = "backend"
python -m app.accounts_export --output data/AccountsBoardData.json
```

The command follows each returned cursor and stops only after Monday returns a
null cursor. The output includes active, archived, and duplicate-marked items,
along with a total `count`. Add `--eligible-only` to export only active Accounts
that are not marked with Duplicate label ID `1`. Omit `--output` to write the
JSON to standard output.

## Safe Monday publication

`backend/app/services/publication.py` is the Phase 6 write boundary. It
re-fetches the Sales item with the current Email File asset metadata and typed
`DropdownValue.values` and `BoardRelationValue.linked_item_ids`. The service
recomputes the immutable input revision, compares the full job asset manifest,
and rejects inactive, moved, excluded, or changed items before any mutation.
When there is an Account candidate, its live snapshot is always fetched in the
same GraphQL request as the Sales snapshot and passes the same board, item
identity, active-state, and Duplicate checks as a standalone selected-Account
read. It is used only when the fresh Sales relation is empty.

Postcode and Accounts are evaluated independently. Empty columns with valid
candidates are included in one selective `change_multiple_column_values`
mutation. Intended values already present are reported without a write, while
different existing values are preserved and returned as conflicts. An Account
candidate is omitted when its immediate revalidation finds it inactive,
duplicate-flagged, missing, or otherwise ineligible; a valid Postcode can still
be published in that case.

`MondayClient.change_sales_item_column_values` permits only
`dropdown_mm60y5x8` and `board_relation_mm64107r`, validates their complete
value shapes, and performs one HTTP attempt. The publication service enforces
the startup schema gate immediately before that attempt. The mutation returns
the same typed Sales snapshot as a publication read, so a successful write is
confirmed from its own response without another request. If that response
does not show both intended values or has an unexpected shape, including an
apparent input change, the service post-reads the Sales item; only that
authoritative read can confirm the write or declare the input stale.
Network-ambiguous mutations always use the post-read. An ambiguous
result is accepted only when the authoritative post-read confirms it;
otherwise the transient error is raised for a later worker retry.

The application remains available when schema loading fails, but `/health`
reports `publication_enabled: false` and the gate's issue codes. Alembic is the
only schema creation path; application startup never creates tables.

## Durable worker and operations

`backend/app/worker.py` is the separate background process. It claims due jobs
with PostgreSQL row locks and `SKIP LOCKED`, records lease ownership, sends
heartbeats from short independent transactions, and recovers expired leases.
Failures retain the last completed stage and use capped exponential retry.
Monday GraphQL calls make one HTTP attempt per worker attempt. Structured Monday
errors preserve their codes, HTTP status, request ID, and retry deadline without
logging response messages or inputs. Authentication, permission, invalid query,
and per-query complexity failures stop immediately; temporary platform and
server failures use the worker's bounded retry budget. Unknown GraphQL errors
also stop for investigation rather than repeatedly spending quota.

`Retry-After` (seconds or an HTTP date) and `retry_in_seconds` in Monday's error
metadata set the earliest retry time. The longest valid hint wins, even when it
exceeds the worker's backoff maximum. Missing hints default to 60 seconds for
limits and 30 seconds for temporary server/platform failures. Daily exhaustion
waits at least until midnight UTC, or longer when Monday asks for it, following
Monday's [error handling](https://developer.monday.com/api-reference/docs/error-handling)
and [rate limit guidance](https://developer.monday.com/api-reference/docs/rate-limits).

The API service, workers, and operator commands share durable cooldowns for the
same API endpoint and credential, including across API versions and restarts.
Workers leave due jobs unclaimed while a cooldown is active. Capacity failures
encountered during running work release the lease and defer the same checkpoint
without consuming a failure attempt, including on the last allowed attempt.
Concurrent cooldown updates can only extend the deadline. Already-running HTTP
requests may finish after another worker records a cooldown; every subsequent
GraphQL call checks it before sending.

Publication still checks authoritative input and existing values before writing.
An uncertain mutation with a cooldown resumes from the publishing checkpoint
after the deadline and reads live values before another write. Transport failures
without a cooldown retain immediate post-write confirmation. Asset HTTP limits
also respect retry deadlines; `MONDAY_REQUEST_MAX_ATTEMPTS` now controls only
asset transport and integrity retries. Gemini's retry policy is unchanged.

Failure logs include the persisted stage, attempt count, outcome, exception
type, safe reason code, and root-cause type. The same non-sensitive metadata is
stored on `worker_failure` audits; exception messages, email content, and model
output are never persisted in logs or error fields. Temporarily incomplete
Monday snapshots are retried, while malformed IDs, membership JSON, column
types, and insecure URLs remain terminal contract failures.

`backend/app/services/pipeline.py` commits checkpoints after `extracting`,
`matching_account`, `validating`, and `publishing`. A retry resumes from the
saved stage. Every checkpoint verifies lease ownership and the immutable input
identity. If Monday or a newer webhook exposes changed Email input, the worker
cancels the leased job and creates an immutable successor for the authoritative
snapshot. Revalidation after extraction requires the immutable asset identity,
but not an expiring download URL. Initial extraction remains download-ready and
requires a valid HTTPS URL. Each Gemini request independently retries transient
transport errors, HTTP 429 responses, and server errors up to three times with
bounded jitter. A retry after an ambiguous publication remains safe because
Phase 6 post-reads Monday and complete-value writes are idempotent.

Extraction fetches the Sales input and live Postcode dropdown settings in one
GraphQL request. Matching makes no Sales item read: it uses the extraction
checkpoint and the shared reference indexes, while the final validation or
publication read still checks the live input before completion or any write.
For publishing jobs, the validating checkpoint defers its live
input check to publication's authoritative pre-write read; shadow jobs retain
their final input read before completion. No live snapshots are persisted or
reused across stage boundaries, retries, or resumed work. The successful path
that fills both columns uses four GraphQL requests including webhook intake,
excluding reference-index refreshes, startup checks, and retries (previously
six, and nine before that). This request count is covered by a mocked
HTTP-boundary pipeline test; it does not estimate account-wide quota savings.

When another event or reconciliation queues unchanged Email input, the worker
reuses extraction evidence from the latest completed job for that same Sales
item, input manifest/revision, and pipeline version. Reuse also requires matching
runtime internal-domain, internal-company, and sender-alias rules. Legacy or
malformed checkpoints fall back to full extraction. The reused checkpoint contains
only postcode evidence metadata and requester identity; old Account matches and
publication decisions are discarded. The reuse path rechecks the authoritative
input and maps the postcode area against live dropdown settings in one combined
read without download URLs; matching and fill-only publication then run
normally. Accounts and Contacts retain the shared reference-cache policy, so
unresolved results and shadow completions can be reevaluated without
downloading and parsing the same email or calling Gemini again. A reuse costs
the same single Monday read as full extraction.
The result records `reusedExtractionJobId`, and the extraction stage audit records
`reused`.

Processing modes are enforced by the worker:

- `off` recovers expired leases but claims no work;
- `shadow` analyzes and validates all queued items but performs no mutations;
- `allowlist` analyzes and publishes only `PROCESSING_ALLOWLIST_ITEM_IDS`; and
- `enabled` analyzes and publishes all eligible queued items.

Group exclusion is enforced independently of processing mode. The web process
does not enqueue an authoritative item whose current group ID is listed in
`PROCESSING_EXCLUDED_GROUP_IDS`. The worker rechecks the group at extraction
and in the final validation or publication read, and cancels a queued job as
ineligible if the item has moved
into an excluded group. Publication performs the same authoritative check
immediately before any write. Excluded-group classification requires only the
authoritative item, board, group, and state; omitted Email File or publication
columns do not turn a Completed Folder move into a retryable processing error.
An item moved off the managed Sales board is handled the same way without
interpreting columns on the destination board. Reconciliation keeps the
original Sales board processing identity, marks the item ineligible, and
records the authoritative destination board in a `moved_from_managed_board`
audit.

Run a background worker from the repository root:

```powershell
python -m app.worker
```

Set `PYTHONPATH=backend` for that command, or use Render's worker start command:

```text
cd backend && python -m app.worker
```

Phase 1 already created all stage, lease, heartbeat, retry, result, and audit
columns used by the worker, so Phase 7 does not require another migration.

## Validation and security

`backend/tests/fixtures/phase8_golden_enquiries.json` is a manually reviewed,
sanitized corpus of representative enquiry patterns. It contains no production
email content and uses reserved example domains. The fixture-driven tests run
the real MIME parser, requester extraction, postcode normalization and live
label mapping, duplicate-safe Account matching, ambiguity handling, and fuzzy
non-matching decisions. Approved links must match exactly; every reviewed
non-link must remain unresolved.

The Phase 8 regression suite also proves that temporary email files are removed
on exceptional exits, raw email content is absent from persisted checkpoints
and worker logs, missing postcode output cannot clear a human value, shadow
processing performs no Monday mutation, and model output containing board IDs,
item IDs, column IDs, or mutation payloads is rejected by the strict response
schema.

Operator commands use the same queue and identity checks:

```powershell
$env:PYTHONPATH = "backend"
python -m app.operator enqueue 1234567890
python -m app.operator retry 00000000-0000-0000-0000-000000000000
python -m app.operator retry-webhook 00000000-0000-0000-0000-000000000000
python -m app.operator reconcile 1234567890
python -m app.operator reconcile 1234567890 --force-reprocess
python -m app.operator metrics
```

`enqueue` and `reconcile` accept `--force-reprocess` to bypass completed extraction
reuse and repeat downloading, parsing, and Gemini extraction. The option is
persisted for retries of the extraction stage. It requires the item to have no
active job; it never interrupts a leased worker or silently coalesces a forced
request. Forced requests are recorded in the intake audit.

Worker timing can be tuned with `WORKER_POLL_INTERVAL_SECONDS`,
`WORKER_HEARTBEAT_INTERVAL_SECONDS`, `WORKER_LEASE_TIMEOUT_SECONDS`,
`WORKER_RETRY_BASE_SECONDS`, and `WORKER_RETRY_MAX_SECONDS`. The heartbeat
interval must remain shorter than the lease timeout. Monday read volume can be
tuned with `WEBHOOK_INTAKE_SETTLE_SECONDS` and
`REFERENCE_INDEX_CACHE_TTL_SECONDS`.

The worker also uses the retry base and maximum for transient database connection
failures during its processing loop. Each retry starts a new polling iteration
with fresh sessions; delays double up to the maximum and reset after a successful
iteration. Shutdown interrupts the retry wait. An already-committed job lease is
left for normal stale-lease recovery rather than immediately replaying the job.
Connection warnings omit exception messages, SQL, and query parameters.

PostgreSQL intake uses `ON CONFLICT DO NOTHING` for concurrent processing-item
creation, then retrieves and locks the row before queueing or coalescing work.
The board/item uniqueness constraint remains enforced; non-PostgreSQL databases
retain the savepoint-based fallback.

## Local setup

Create a PostgreSQL database, install dependencies, and create a local `.env`
from `.env.example` with real credentials. At least one of
`MONDAY_SIGNING_SECRET` or `MONDAY_WEBHOOK_SHARED_SECRET` is required.

From the repository root:

```powershell
python -m pip install -r requirements.txt
python -m alembic -c alembic.ini upgrade head
python -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
$env:PYTHONPATH = "backend"
python -m app.worker
```

Check service and publication-gate status at `http://127.0.0.1:8000/health`.

## Tests

Run the complete Phase 0 through Phase 8 suite from the repository root:

```powershell
python -m pytest -q
```

The model tests use SQLite only as a fast local check. Release migrations and
runtime storage target PostgreSQL, including its partial unique index and
immutability triggers.

For shared reference indexes, run `python -m alembic upgrade head` with
`DATABASE_URL` set before deploying the updated workers. Migration
`0003_shared_reference_indexes` adds the snapshot table; the first lookup
populates it. Standalone Accounts exports continue to fetch a fresh complete
board. Incremental webhook-driven reference updates remain a later step and
would need complete reconciliation before replacing these board refreshes.

The shared-cache tests also run against PostgreSQL when
`REFERENCE_CACHE_TEST_DATABASE_URL` names a disposable test database:
`python -m pytest -q backend/tests/test_reference_cache.py`. Each test creates
and removes its own randomly named schema. Without that variable, these tests
use SQLite to check persistence and serialized refreshes locally.

Before deploying the retry changes, run `python -m alembic upgrade head` with
`DATABASE_URL` set. Migration `0004_monday_cooldowns` adds the shared cooldown
table. Deploy the updated API service and workers together so all processes
honor the shared deadlines. To exercise cooldown persistence and concurrent
updates against PostgreSQL, set `MONDAY_COOLDOWN_TEST_DATABASE_URL` to a disposable
test database and run `python -m pytest -q backend/tests/test_monday_cooldown.py`.
These tests create and remove isolated schemas; otherwise they use SQLite.

Before deploying durable webhook intake, run `python -m alembic upgrade head`.
Migration `0005_durable_webhook_intake` adds webhook retry deadlines and shared
Monday usage counters. Deploy the API and workers together. The endpoint now
returns `accepted` after committing the authenticated payload; job IDs and input
revisions become available after worker intake. The worker must run even when
processing mode is `off` to drain notifications into the processing queue.
The migration requeues legacy failed webhook intake that previously depended
on Monday redelivery.

Each intake transaction coalesces pending events for one item before a single
metadata read, queues work and records each event's audit atomically. Monday
sends each Email File change as events a few seconds apart, so an item is read
only after its oldest pending event is `WEBHOOK_INTAKE_SETTLE_SECONDS` old
(default 10, measured on the database clock); that read covers every event
already received for the item. Set it to `0` to read immediately. PostgreSQL
row and item advisory locks prevent concurrent snapshot fetches for that item.
Notifications arriving during a fetch remain pending. A crash rolls back the
transaction so another worker can recover it. Retryable failures use worker
backoff and Monday's deadline, whichever is later; quota deferrals do not spend
the three-attempt failure budget. Terminal events remain stored and can be
retried with `retry-webhook` after resolving the underlying failure.

`operator metrics` includes cumulative `mondayUsage` counters shared across API
and worker processes: requests, successes, failures, retryable failures,
cooldown skips, scheduled retries and reference-cache hits/misses. These count
application requests, not Monday's weighted quota units or account-wide usage.
Counters require the migration; HTTP metrics also emit payload-free
`monday_usage` logs and persistence failure does not repeat a successful request.
`webhookEventsByStatus` includes retained failures; a failed event with a
`next_retry_at` deadline is awaiting retry.

Only extraction requests download URLs. Later reads use typed `FileValue`
metadata scoped to Email File, retaining asset ID, filename, size, creation time
and membership checks. Required fields were verified by schema introspection
against API version `2026-07`. Publication no longer needs a relation-state
hint from matching: an Account candidate always uses the combined
Sales/Account read, and the fresh Sales relation decides whether the Account
snapshot is validated.

The PostgreSQL intake concurrency and crash-recovery tests use the same
disposable `REFERENCE_CACHE_TEST_DATABASE_URL` setting:
`python -m pytest -q backend/tests/test_webhook_intake_postgres.py`.
Without that setting they are skipped; the regular intake tests use SQLite.
