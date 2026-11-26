import csv
from collections import Counter
from tempfile import NamedTemporaryFile

from sqlalchemy import select

from app.config import get_settings
from app.database import create_database_engine
from app.input_revision import compute_input_revision
from app.models import ProcessingItem, ProcessingJob
from app.monday_client import MondayClient, _SALES_INTAKE_ITEM_FIELDS
from app.services.intake import IntakeContractError, parse_sales_item_snapshot

settings = get_settings()
board_id = str(settings.sales_board_id)
excluded = set(settings.processing_excluded_group_ids)
allowlist = set(settings.processing_allowlist_item_ids)
page_fields = "cursor items { name " + _SALES_INTAKE_ITEM_FIELDS.replace(
    "group { id title }", "group { id title archived deleted }"
) + " }"
variables = {"column_ids": [settings.board_contract.email_file_column_id]}
client = MondayClient.from_settings(settings)
live = {}
try:
    first = client._execute(
        "query ActiveSalesItems($board_ids: [ID!]!, $column_ids: [String!]!) {"
        " boards(ids: $board_ids) { id items_page(limit: 100) { " + page_fields + " } } }",
        {**variables, "board_ids": [board_id]},
    )["boards"]
    if len(first) != 1 or str(first[0]["id"]) != board_id:
        raise RuntimeError("The configured Sales board was not available to the Monday token")
    page = first[0]["items_page"]
    seen_cursors = set()
    while True:
        for raw in page["items"]:
            group = raw["group"]
            group_id = str(group["id"])
            if (
                raw["state"].lower() != "active" or group_id in excluded
                or group["archived"] or group["deleted"]
            ):
                continue
            issue = ""
            revision = None
            try:
                item = parse_sales_item_snapshot(
                    raw, contract=settings.board_contract, require_download_urls=False,
                    excluded_group_ids=settings.processing_excluded_group_ids,
                )
                if item.board_id != board_id:
                    continue
                if item.email_assets:
                    revision = compute_input_revision(asset.identity for asset in item.email_assets)
            except IntakeContractError as error:
                issue = error.code
            live[str(raw["id"])] = (group_id, group["title"], raw["name"], revision, issue)
        cursor = page["cursor"]
        if cursor is None:
            break
        if cursor in seen_cursors:
            raise RuntimeError("Monday repeated a page cursor")
        seen_cursors.add(cursor)
        page = client._execute(
            "query ActiveSalesItemsNext($cursor: String!, $column_ids: [String!]!) {"
            " next_items_page(cursor: $cursor, limit: 100) { " + page_fields + " } }",
            {**variables, "cursor": cursor},
        )["next_items_page"]
finally:
    client.close()

engine = create_database_engine(settings.database_url)
try:
    with engine.connect() as connection:
        connection.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        item_states = dict(connection.execute(
            select(ProcessingItem.item_id, ProcessingItem.state).where(ProcessingItem.board_id == board_id)
        ).all())
        job_rows = connection.execute(
            select(
                ProcessingJob.item_id, ProcessingJob.input_revision, ProcessingJob.id,
                ProcessingJob.status, ProcessingJob.stage, ProcessingJob.attempt_count,
                ProcessingJob.max_attempts, ProcessingJob.next_retry_at, ProcessingJob.last_error,
                ProcessingJob.result_json["publication"]["outcome"].as_string(),
            ).where(
                ProcessingJob.board_id == board_id,
                ProcessingJob.pipeline_version == settings.processing_pipeline_version,
            ).order_by(ProcessingJob.created_at.desc(), ProcessingJob.id.desc())
        )
        latest = {}
        for item_id, revision, *job in job_rows:
            if item_id in live and live[item_id][3] == revision:
                latest.setdefault(item_id, job)
finally:
    engine.dispose()

def spreadsheet_text(value):
    if value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


counts = Counter()
with NamedTemporaryFile(
    mode="w", encoding="utf-8", newline="", prefix="sales-active-processing-", suffix=".csv", delete=False,
) as report:
    writer = csv.writer(report)
    writer.writerow([
        "group_id", "group", "item_id", "name", "current_input_status", "worker_scope", "recorded_item_state",
        "job_id", "stage", "attempts", "max_attempts", "next_retry_at", "last_error", "publication_outcome",
    ])
    for item_id, (group_id, group, name, revision, issue) in sorted(
        live.items(), key=lambda row: (row[1][1], int(row[0]))
    ):
        job_id, status, stage, attempts, limit, retry_at, error, publication = latest.get(item_id, [None] * 8)
        if issue:
            status, error = "email_metadata_error", issue
        elif revision is None:
            status = "waiting_for_email"
        elif status is None:
            status = "current_input_not_queued" if item_id in item_states else "untracked"
        scope = settings.processing_mode
        if scope == "allowlist" and item_id not in allowlist:
            scope = "outside_allowlist"
        writer.writerow([
            group_id, spreadsheet_text(group), item_id, spreadsheet_text(name), status, scope,
            item_states.get(item_id), job_id, stage, attempts, limit, retry_at, error, publication,
        ])
        counts[group, group_id, status] += 1

print(f"{len(live)} active Sales items | worker mode: {settings.processing_mode}")
for (group, group_id, status), count in sorted(counts.items()):
    print(f"{group} ({group_id}) | {status} | {count}")
print(f"Item-level CSV: {report.name}")

