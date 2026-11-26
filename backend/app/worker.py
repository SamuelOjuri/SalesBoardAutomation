"""Background worker process for durable Sales item processing."""

from __future__ import annotations

import logging
import os
import signal
import socket
import threading
import uuid
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Iterator, cast

from psycopg import OperationalError as PsycopgOperationalError
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from app.config import Settings, get_settings
from app.database import create_database_engine, create_session_factory
from app.monday_client import MondayClient
from app.publication_gate import validate_schema_at_startup
from app.services.accounts import AccountsIndexService, ContactsIndexService
from app.services.pipeline import (
    PipelineDependencies,
    PipelineExecutionDisabled,
    ProcessingMode,
    run_pipeline_job,
)
from app.services.postcode import GeminiPostcodeClient
from app.services.monday_cooldown import SharedMondayCooldown
from app.services.reference_cache import SharedIndexCache, reference_cache_scope
from app.services.usage import UsageRecorder
from app.services.webhook_intake import process_next_webhook_intake
from app.services.worker import (
    JobLeaseError,
    claim_next_job,
    heartbeat_job,
    monday_failure,
    recover_stale_jobs,
    retry_or_fail_job,
    safe_error_details,
    utc_now,
)


logger = logging.getLogger(__name__)
PipelineRunner = Callable[..., object]


@dataclass(slots=True)
class WorkerRuntime:
    settings: Settings
    engine: Engine
    session_factory: sessionmaker[Session]
    monday_client: MondayClient
    dependencies: PipelineDependencies
    worker_id: str


class LeaseHeartbeat:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        job_id: uuid.UUID,
        *,
        worker_id: str,
        interval_seconds: float,
    ) -> None:
        self._session_factory = session_factory
        self._job_id = job_id
        self._worker_id = worker_id
        self._interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name=f"job-heartbeat-{job_id}",
            daemon=True,
        )

    def __enter__(self) -> LeaseHeartbeat:
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._stop.set()
        self._thread.join(timeout=self._interval_seconds + 1)

    def _run(self) -> None:
        while not self._stop.wait(self._interval_seconds):
            try:
                with self._session_factory() as session:
                    heartbeat_job(
                        session,
                        self._job_id,
                        worker_id=self._worker_id,
                    )
                    session.commit()
            except JobLeaseError:
                return
            except Exception as error:
                logger.warning(
                    "processing job heartbeat failed",
                    extra={
                        "job_id": str(self._job_id),
                        "error_type": type(error).__name__,
                    },
                )


@contextmanager
def create_worker_runtime(
    settings: Settings | None = None,
    *,
    worker_id: str | None = None,
) -> Iterator[WorkerRuntime]:
    runtime_settings = settings or get_settings()
    engine = create_database_engine(runtime_settings.database_url)
    session_factory = create_session_factory(engine)
    monday_client = MondayClient.from_settings(
        runtime_settings,
        cooldown=SharedMondayCooldown.from_settings(runtime_settings, session_factory),
        usage=UsageRecorder(session_factory),
    )
    gate = validate_schema_at_startup(
        monday_client.load_sales_board_schema,
        contract=runtime_settings.board_contract,
    )
    reference_cache = SharedIndexCache(
        session_factory=session_factory,
        source_scope=reference_cache_scope(
            api_url=runtime_settings.monday_api_url,
            api_version=runtime_settings.monday_api_version,
            access_token=runtime_settings.monday_ingestion_access_token.get_secret_value(),
        ),
    )
    accounts = AccountsIndexService(
        client=monday_client,
        board_id=runtime_settings.accounts_board_id,
        cache_ttl_seconds=runtime_settings.reference_index_cache_ttl_seconds,
        shared_cache=reference_cache,
    )
    contacts = ContactsIndexService(
        client=monday_client,
        board_id=runtime_settings.contacts_board_id,
        cache_ttl_seconds=runtime_settings.reference_index_cache_ttl_seconds,
        shared_cache=reference_cache,
    )
    dependencies = PipelineDependencies(
        monday=monday_client,
        postcode_client=GeminiPostcodeClient.from_settings(runtime_settings),
        accounts=accounts,
        contacts=contacts,
        publication_gate=gate,
        internal_email_domains=tuple(runtime_settings.internal_email_domains),
        excluded_group_ids=tuple(runtime_settings.processing_excluded_group_ids),
        internal_company_aliases=tuple(runtime_settings.internal_company_aliases),
        requester_domain_aliases=dict(runtime_settings.requester_domain_aliases),
        account_requester_domain_aliases={
            item_id: tuple(domains)
            for item_id, domains in runtime_settings.account_requester_domain_aliases.items()
        },
    )
    runtime = WorkerRuntime(
        settings=runtime_settings,
        engine=engine,
        session_factory=session_factory,
        monday_client=monday_client,
        dependencies=dependencies,
        worker_id=worker_id or default_worker_id(),
    )
    try:
        yield runtime
    finally:
        monday_client.close()
        engine.dispose()


def process_next_job(
    runtime: WorkerRuntime,
    *,
    pipeline_runner: PipelineRunner = run_pipeline_job,
    now: datetime | None = None,
) -> bool:
    processing_time = now or utc_now()
    settings = runtime.settings
    mode = cast(ProcessingMode, settings.processing_mode)
    if runtime.monday_client is not None and runtime.monday_client.cooldown_error(
        now=processing_time
    ) is not None:
        return False
    intake_processed = process_next_webhook_intake(
        runtime.session_factory, runtime.monday_client, settings=settings, now=processing_time,
    )
    with runtime.session_factory() as session:
        recovery = recover_stale_jobs(
            session,
            lease_timeout_seconds=settings.worker_lease_timeout_seconds,
            now=processing_time,
            retry_base_seconds=settings.worker_retry_base_seconds,
            retry_max_seconds=settings.worker_retry_max_seconds,
        )
        if recovery.retried or recovery.failed:
            logger.info(
                "recovered stale processing jobs",
                extra={
                    "retried": recovery.retried,
                    "failed": recovery.failed,
                },
            )
        if mode == "off":
            session.commit()
            return intake_processed
        # Leave due work untouched during a shared cooldown: no leases, failure
        # attempts, downloads, model calls, or preceding Monday reads to repeat.
        if runtime.monday_client is not None and runtime.monday_client.cooldown_error(
            now=processing_time
        ) is not None:
            session.commit()
            return intake_processed
        claim_item_ids = (
            settings.processing_allowlist_item_ids
            if mode == "allowlist"
            else None
        )
        job = claim_next_job(
            session,
            worker_id=runtime.worker_id,
            item_ids=claim_item_ids,
            now=processing_time,
        )
        session.commit()

    if job is None:
        return intake_processed

    logger.info(
        "claimed processing job",
        extra={
            "job_id": str(job.id),
            "item_id": job.item_id,
            "stage": job.stage,
            "attempt_count": job.attempt_count,
        },
    )
    try:
        with LeaseHeartbeat(
            runtime.session_factory,
            job.id,
            worker_id=runtime.worker_id,
            interval_seconds=settings.worker_heartbeat_interval_seconds,
        ):
            outcome = pipeline_runner(
                runtime.session_factory,
                job.id,
                worker_id=runtime.worker_id,
                dependencies=runtime.dependencies,
                mode=mode,
                allowlist_item_ids=settings.processing_allowlist_item_ids,
            )
        logger.info(
            "finished processing job",
            extra={
                "job_id": str(job.id),
                "item_id": job.item_id,
                "outcome": str(outcome),
            },
        )
    except Exception as error:
        failure_stage = job.stage
        failure_status = "unrecorded"
        attempt_count = job.attempt_count
        try:
            with runtime.session_factory() as session:
                failed_job = retry_or_fail_job(
                    session,
                    job.id,
                    worker_id=runtime.worker_id,
                    error=error,
                    retryable=_error_is_retryable(error),
                    retry_base_seconds=settings.worker_retry_base_seconds,
                    retry_max_seconds=settings.worker_retry_max_seconds,
                )
                failure_stage = failed_job.stage
                failure_status = failed_job.status
                attempt_count = failed_job.attempt_count
                session.commit()
        except JobLeaseError:
            logger.warning(
                "processing job failure could not update a lost lease",
                extra={"job_id": str(job.id)},
            )
            failure_status = "lease_lost"
        safe_details = safe_error_details(error)
        logger.error(
            "processing job failed job_id=%s item_id=%s stage=%s "
            "attempt_count=%s error_type=%s error_code=%s "
            "root_cause_type=%s outcome=%s sqlstate=%s constraint_name=%s",
            job.id,
            job.item_id,
            failure_stage,
            attempt_count,
            type(error).__name__,
            safe_details.get("errorCode", "none"),
            safe_details["rootCauseType"],
            failure_status,
            safe_details.get("sqlstate", "none"),
            safe_details.get("constraintName", "none"),
            extra={
                "job_id": str(job.id),
                "item_id": job.item_id,
                "stage": failure_stage,
                "attempt_count": attempt_count,
                "error_type": type(error).__name__,
                "error_code": safe_details.get("errorCode"),
                "root_cause_type": safe_details["rootCauseType"],
                "outcome": failure_status,
                "sqlstate": safe_details.get("sqlstate"),
                "constraint_name": safe_details.get("constraintName"),
            },
        )
    return True


def _error_is_retryable(error: BaseException) -> bool:
    if isinstance(error, PipelineExecutionDisabled):
        return False
    upstream = monday_failure(error)
    if upstream is not None:
        return upstream.retryable
    explicit = getattr(error, "retryable", None)
    if isinstance(explicit, bool):
        return explicit
    return not isinstance(error, ValueError)


def _is_transient_database_error(error: DBAPIError) -> bool:
    if error.connection_invalidated:
        return True
    sqlstate = getattr(error.orig, "sqlstate", None)
    if isinstance(sqlstate, str):
        return sqlstate.startswith("08") or sqlstate in {"57P01", "57P02", "57P03"}
    return isinstance(error.orig, PsycopgOperationalError)


def run_worker(
    runtime: WorkerRuntime,
    *,
    stop_event: threading.Event | None = None,
) -> None:
    stop = stop_event or threading.Event()
    logger.info(
        "background worker started",
        extra={
            "worker_id": runtime.worker_id,
            "processing_mode": runtime.settings.processing_mode,
        },
    )
    retry_base = min(
        runtime.settings.worker_retry_base_seconds,
        runtime.settings.worker_retry_max_seconds,
    )
    retry_delay = retry_base
    while not stop.is_set():
        try:
            processed = process_next_job(runtime)
        except DBAPIError as error:
            if not _is_transient_database_error(error):
                raise
            logger.warning(
                "worker database connection failed error_type=%s retry_in_seconds=%s",
                type(error).__name__,
                retry_delay,
                extra={"worker_id": runtime.worker_id},
            )
            stop.wait(retry_delay)
            retry_delay = min(
                retry_delay * 2,
                runtime.settings.worker_retry_max_seconds,
            )
            continue
        retry_delay = retry_base
        if not processed:
            stop.wait(runtime.settings.worker_poll_interval_seconds)
    logger.info("background worker stopped", extra={"worker_id": runtime.worker_id})


def default_worker_id() -> str:
    instance = (
        os.getenv("RENDER_INSTANCE_ID")
        or os.getenv("HOSTNAME")
        or socket.gethostname()
    )
    return f"{instance}:{os.getpid()}"[:255]


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    stop = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    with create_worker_runtime() as runtime:
        run_worker(runtime, stop_event=stop)


if __name__ == "__main__":
    main()
