#!/bin/bash
# Axon Source Reconstruction Script
# Generated automatically to reflect rebranding and modularization.

mkdir -p src

mkdir -p src/axon
mkdir -p src/axon/builders/alerts
mkdir -p src/axon/builders/assets
mkdir -p src/axon/builders/io_managers
mkdir -p src/axon/builders/jobs
mkdir -p src/axon/builders/resources
mkdir -p src/axon/builders/schedules
mkdir -p src/axon/builders/sensors
mkdir -p src/axon/core
mkdir -p src/axon/core/casting
mkdir -p src/axon/core/components
mkdir -p src/axon/core/components/database
mkdir -p src/axon/core/components/email
mkdir -p src/axon/core/components/file
mkdir -p src/axon/core/config
mkdir -p src/axon/core/exceptions
mkdir -p src/axon/core/models
mkdir -p src/axon/core/utils
mkdir -p src/axon/defs
mkdir -p src/axon_cli
mkdir -p src/axon_cli/templates
mkdir -p src/axon_cli/templates/app
mkdir -p src/axon_cli/templates/app/ops
mkdir -p src/axon_cli/templates/pipelines
mkdir -p src/axon_cli/templates/pipelines/ops
mkdir -p src/axon_cli/templates/pipelines/shared
mkdir -p src/axon_cli/ui

echo "Creating src/axon/__init__.py..."
cat << 'EOF' > src/axon/__init__.py
"""Axon Framework — A configuration-driven Dagster pipeline orchestrator."""

__all__ = []
EOF

echo "Creating src/axon/builders/alerts/__init__.py..."
cat << 'EOF' > src/axon/builders/alerts/__init__.py
"""Axon alert builders — assembles the alert dispatcher and monitors runs."""
from .alert_builder import AlertBuilder
from .base import AlertDispatcher, AlertEvent, AlertObserver
from .email_alert import EmailAlertObserver
from .run_monitor import build_run_monitor_sensor

__all__ = [
    "AlertBuilder",
    "AlertDispatcher",
    "AlertEvent",
    "AlertObserver",
    "EmailAlertObserver",
    "build_run_monitor_sensor",
]
EOF

echo "Creating src/axon/builders/alerts/alert_builder.py..."
cat << 'EOF' > src/axon/builders/alerts/alert_builder.py
"""Alert builder — assembles the alert dispatcher with configured observers (e.g., email)."""
import logging
from typing import TYPE_CHECKING

from axon.builders.alerts.base import AlertDispatcher
from axon.builders.alerts.email_alert import EmailAlertObserver
from axon.core.models import AlertConfig, PipelineConfig
from axon.core.exceptions import UnknownTypeError

if TYPE_CHECKING:
    from axon.core.models import AlertChannelConfig

logger = logging.getLogger("axon.builders.alerts.alert_builder")


class AlertBuilder:
    """Builds an AlertDispatcher with all configured observers."""

    @classmethod
    def build(
        cls,
        alert_config: AlertConfig,
        pipeline_config: PipelineConfig,
    ) -> AlertDispatcher:
        """Create an AlertDispatcher from the alert config section."""
        dispatcher = AlertDispatcher()

        for channel in alert_config.channels:
            if channel.type == "email":
                observer = cls._build_email_observer(channel, pipeline_config)
                dispatcher.register(observer)
            else:
                logger.warning(
                    "Unsupported alert channel type '%s' (channel skipped). "
                    "Supported types: ['email']",
                    channel.type,
                )

        logger.info(
            "Built AlertDispatcher with %d observer(s)", dispatcher.observer_count
        )
        return dispatcher

    @classmethod
    def _build_email_observer(
        cls, channel: "AlertChannelConfig", pipeline_config: PipelineConfig
    ) -> EmailAlertObserver:
        """Build an EmailAlertObserver from a channel config."""
        # Resolve email resource from pipeline config
        resource_config = pipeline_config.flat_resources.get(channel.resource)
        if not resource_config:
            raise UnknownTypeError(
                f"Alert channel references unknown resource: {channel.resource}"
            )

        email_settings = resource_config.config

        return EmailAlertObserver(
            smtp_host=email_settings.get("smtp_host", "localhost"),
            smtp_port=email_settings.get("smtp_port", 587),
            sender=email_settings.get("sender", "axon@localhost"),
            recipients=email_settings.get("recipients", []),
            use_tls=email_settings.get("use_tls", True),
            trigger_on=channel.notify_on,
            template=channel.template,
        )
EOF

echo "Creating src/axon/builders/alerts/base.py..."
cat << 'EOF' > src/axon/builders/alerts/base.py
"""Alert base classes — defines the event model, observer interface, and central dispatcher."""
import logging
import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from axon.config import DEFAULT_EXECUTION_TIMEZONE
from axon.core.models import AlertTrigger

_DEFAULT_TZ = ZoneInfo(DEFAULT_EXECUTION_TIMEZONE)


def _now_default() -> datetime:
    """Return the current datetime localized to the default execution timezone."""
    return datetime.now(_DEFAULT_TZ)


@dataclass
class AlertEvent:
    """Data object describing an alertable event."""
    trigger: AlertTrigger
    pipeline_name: str
    job_name: str
    run_id: str
    timestamp: datetime = field(default_factory=_now_default)
    error_message: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class AlertObserver(ABC):
    """Abstract base for alert notification handlers."""
    @abstractmethod
    def supports_trigger(self, trigger: AlertTrigger) -> bool:
        """Return True if this observer should react to the given trigger."""

    @abstractmethod
    def notify(self, event: AlertEvent) -> None:
        """Dispatch the notification. Must be idempotent."""


logger = logging.getLogger("axon.builders.alerts.dispatcher")


class AlertDispatcher:
    """Central dispatcher that routes AlertEvents to matching observers."""

    def __init__(self) -> None:
        """Initialise with an empty observer list and a concurrency lock."""
        self._observers: list[AlertObserver] = []
        self._lock = threading.Lock()

    def register(self, observer: AlertObserver) -> None:
        """Add an observer to the notification chain."""
        with self._lock:
            self._observers.append(observer)
        logger.info("Registered alert observer: %s", type(observer).__name__)

    def dispatch(self, event: AlertEvent) -> None:
        """Dispatch an event to all matching observers."""
        with self._lock:
            observers = list(self._observers)
        for observer in observers:
            if observer.supports_trigger(event.trigger):
                try:
                    observer.notify(event)
                except Exception:
                    logger.exception(
                        "Observer %s failed while handling event for run %s",
                        type(observer).__name__,
                        event.run_id,
                    )

    @property
    def observers(self) -> list[AlertObserver]:
        """Return a snapshot of the registered observers."""
        return list(self._observers)

    @property
    def observer_count(self) -> int:
        """Return the number of registered observers."""
        return len(self._observers)
EOF

echo "Creating src/axon/builders/alerts/email_alert.py..."
cat << 'EOF' > src/axon/builders/alerts/email_alert.py
"""Email alert observer implementation using Axon EmailSender."""
import logging

from axon.builders.alerts.base import AlertEvent, AlertObserver
from axon.core.components.email import EmailSender
from axon.core.models import AlertTrigger, EmailResourceConfig

logger = logging.getLogger("axon.builders.alerts.email")


class EmailAlertObserver(AlertObserver):
    """Observer that sends email notifications for pipeline events."""

    def __init__(
        self,
        smtp_host: str,
        smtp_port: int,
        sender: str,
        recipients: list[str],
        use_tls: bool = True,
        password: str | None = None,
        trigger_on: list[AlertTrigger] | None = None,
        template: str = "",
    ) -> None:
        """Initialize the email alert observer with SMTP settings and triggers."""
        self.recipients = recipients
        self.trigger_on: list[AlertTrigger] = trigger_on or [AlertTrigger.FAILURE]
        self.template = template

        config = EmailResourceConfig(
            smtp_host=smtp_host,
            smtp_port=smtp_port,
            sender=sender,
            recipients=recipients,
            use_tls=use_tls,
            password=password,
        )
        self._sender = EmailSender(config)

    def supports_trigger(self, trigger: AlertTrigger) -> bool:
        """Return True if this observer is configured to trigger on the given alert type."""
        return trigger in self.trigger_on

    def notify(self, event: AlertEvent) -> None:
        """Dispatch an email notification for the given alert event."""
        subject = self._build_subject(event)
        body = self._build_body(event)

        try:
            self._sender.send(subject=subject, body=body, body_type="html")
        except Exception:
            logger.exception("Failed to send alert email for run %s", event.run_id)

    def _build_subject(self, event: AlertEvent) -> str:
        """Construct a descriptive email subject line including the trigger type and job name."""
        emoji = "❌" if event.trigger == AlertTrigger.FAILURE else "✅"
        return (
            f"{emoji} Axon [{event.trigger.value}] "
            f"Pipeline: {event.pipeline_name} | Job: {event.job_name}"
        )

    def _build_body(self, event: AlertEvent) -> str:
        """Construct the HTML email body using either a custom template or the default layout."""
        if self.template:
            return self.template.format(
                trigger=event.trigger.value,
                pipeline_name=event.pipeline_name,
                job_name=event.job_name,
                run_id=event.run_id,
                timestamp=event.timestamp.strftime("%b %d, %Y %I:%M %p %Z"),
                error_message=event.error_message or "N/A",
            )
        # ... (rest of the default body logic)

        error_section = ""
        if event.error_message:
            error_section = f"""
            <tr>
                <td style="padding: 8px; font-weight: bold;">Error</td>
                <td style="padding: 8px; color: #cc0000;">{event.error_message}</td>
            </tr>
            """

        return f"""
        <html>
        <body style="font-family: Arial, sans-serif;">
        <h2 style="color: {'#cc0000' if event.trigger == AlertTrigger.FAILURE else '#00aa00'};">
            Axon Alert: {event.trigger.value}
        </h2>
        <table style="border-collapse: collapse; border: 1px solid #ddd;">
            <tr>
                <td style="padding: 8px; font-weight: bold;">Pipeline</td>
                <td style="padding: 8px;">{event.pipeline_name}</td>
            </tr>
            <tr>
                <td style="padding: 8px; font-weight: bold;">Job</td>
                <td style="padding: 8px;">{event.job_name}</td>
            </tr>
            <tr>
                <td style="padding: 8px; font-weight: bold;">Run ID</td>
                <td style="padding: 8px;"><code>{event.run_id}</code></td>
            </tr>
            <tr>
                <td style="padding: 8px; font-weight: bold;">Time</td>
                <td style="padding: 8px;">{event.timestamp.strftime("%b %d, %Y %I:%M %p %Z")}</td>
            </tr>
            {error_section}
        </table>
        </body>
        </html>
        """
EOF

echo "Creating src/axon/builders/alerts/run_monitor.py..."
cat << 'EOF' > src/axon/builders/alerts/run_monitor.py
"""Run monitor sensor — watches all Dagster runs and dispatches alerts based on status Changes."""
import logging
from datetime import datetime
from zoneinfo import ZoneInfo

from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunsFilter,
    SensorDefinition,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)

from axon.config import DEFAULT_EXECUTION_TIMEZONE
from axon.builders.alerts.base import AlertEvent, AlertDispatcher
from axon.core.models import AlertTrigger

logger = logging.getLogger("axon.builders.alerts.run_monitor")

try:
    _DEFAULT_TZ = ZoneInfo(DEFAULT_EXECUTION_TIMEZONE)
except Exception:
    import logging as _logging
    _logging.getLogger("axon.builders.alerts.run_monitor").warning(
        "Invalid timezone '%s'. Falling back to UTC.", DEFAULT_EXECUTION_TIMEZONE
    )
    _DEFAULT_TZ = ZoneInfo("UTC")



def _now_default() -> datetime:
    """Return the current time in the default execution timezone."""
    return datetime.now(_DEFAULT_TZ)

_FIRST_TICK_GRACE_SECONDS = 300


def build_run_monitor_sensor(
    dispatcher: AlertDispatcher,
    interval_seconds: int = 60,
    pipeline_name: str | None = None,
    name: str | None = None,
    default_status: DefaultSensorStatus = DefaultSensorStatus.RUNNING,
    sla_seconds: int = 10800,
) -> SensorDefinition:
    """Build a run monitor sensor."""
    sensor_name = name or (
        f"run_monitor_{pipeline_name}" if pipeline_name else "axon_run_monitor"
    )
    desc = (
        f"Run monitor for {pipeline_name}"
        if pipeline_name
        else "Global run monitor — watches all Dagster runs and dispatches alerts"
    )

    @sensor(
        name=sensor_name,
        minimum_interval_seconds=interval_seconds,
        description=desc,
        default_status=default_status,
    )
    def run_monitor_sensor(context: SensorEvaluationContext) -> SensorResult:
        """The core sensor function that evaluates recent runs and dispatches events."""
        latest_runs = context.instance.get_runs(limit=25)

        if not latest_runs:
            return SensorResult(run_requests=[], cursor=context.cursor)

        new_runs = _resolve_new_runs(context, latest_runs)
        new_runs.reverse()

        for run in new_runs:
            trigger, error_message = _map_run_to_trigger(run)
            if not trigger:
                continue

            display_name = _resolve_display_name(run)

            event = AlertEvent(
                trigger=trigger,
                pipeline_name=run.tags.get("pipeline", "unknown"),
                job_name=display_name,
                run_id=run.run_id,
                timestamp=_now_default(),
                error_message=error_message,
            )
            dispatcher.dispatch(event)
            context.log.info(
                "Dispatched %s alert for run %s (job: %s)",
                trigger.value, run.run_id, display_name,
            )

        _check_sla_violations(context, dispatcher, sla_seconds, interval_seconds)

        new_cursor = latest_runs[0].run_id
        return SensorResult(run_requests=[], cursor=new_cursor)

    return run_monitor_sensor


def _resolve_new_runs(context, latest_runs):
    """Filter the list of latest runs to only those that haven't been processed yet based on the cursor."""
    last_cursor = context.cursor

    if not last_cursor:
        cutoff = _now_default().timestamp() - _FIRST_TICK_GRACE_SECONDS
        recent = [
            r for r in latest_runs
            if getattr(r, "start_time", 0) >= cutoff
        ]
        if recent:
            context.log.info("First tick: Found %d recent runs.", len(recent))
            return recent
        if latest_runs:
            context.log.info("First tick: No recent runs. Setting cursor.")
        return []

    new_runs = []
    for run in latest_runs:
        if run.run_id == last_cursor:
            break
        new_runs.append(run)
    return new_runs


def _map_run_to_trigger(run):
    """Map a Dagster run status to an Axon AlertTrigger (SUCCESS, FAILURE, RETRY)."""
    status = run.status
    if status == DagsterRunStatus.SUCCESS:
        if run.tags.get("dagster/is_resume_retry") == "true":
            return AlertTrigger.RETRY, None
        return AlertTrigger.SUCCESS, None
    if status == DagsterRunStatus.FAILURE:
        return AlertTrigger.FAILURE, None
    if status == DagsterRunStatus.CANCELED:
        return AlertTrigger.FAILURE, "Run canceled"
    return None, None


def _resolve_display_name(run) -> str:
    """Resolve a human-readable name for a Dagster run, handling ad-hoc asset jobs."""
    job_name = run.job_name or "unknown"
    if job_name != "__ASSET_JOB":
        return job_name
    pipeline_name = run.tags.get("pipeline", "unknown")
    return f"{pipeline_name} (Ad-hoc)" if pipeline_name != "unknown" else "Ad-hoc Asset Job"


def _check_sla_violations(context, dispatcher, sla_seconds, interval_seconds):
    """Check for active runs that have exceeded their configured SLA and dispatch alerts."""
    if sla_seconds <= 0:
        return

    runs_filter = RunsFilter(statuses=[DagsterRunStatus.STARTED])
    active_runs = context.instance.get_runs(limit=50, filters=runs_filter)
    now = _now_default().timestamp()

    for run in active_runs:
        try:
            stats = context.instance.get_run_stats(run.run_id)
        except Exception:
            continue

        if not stats.start_time:
            continue

        elapsed = now - stats.start_time

        if sla_seconds < elapsed < sla_seconds + interval_seconds * 2:
            event = AlertEvent(
                trigger=AlertTrigger.SLA_MISS,
                pipeline_name=run.tags.get("pipeline", "unknown"),
                job_name=run.job_name or "unknown",
                run_id=run.run_id,
                timestamp=_now_default(),
                error_message=f"Run exceeded SLA of {sla_seconds}s (elapsed: {int(elapsed)}s)",
            )
            dispatcher.dispatch(event)
            context.log.info("Dispatched SLA_MISS alert for run %s", run.run_id)
EOF

echo "Creating src/axon/builders/assets/__init__.py..."
cat << 'EOF' > src/axon/builders/assets/__init__.py
"""Axon asset builders — generates Dagster assets for various compute kinds."""
from dagster import AssetsDefinition

from axon.core.models import AssetConfig, PipelineConfig
from .base import AbstractAssetFactory
from .database import DatabaseAssetBuilder
from .executable import ExecutableAssetBuilder
from .file import FileAssetBuilder

__all__ = [
    "AbstractAssetFactory",
    "AssetBuilder",
    "DatabaseAssetBuilder",
    "ExecutableAssetBuilder",
    "FileAssetBuilder",
    "get_asset_builder",
]

_ASSET_BUILDERS: dict[str, type[AbstractAssetFactory]] = {
    "oracle": DatabaseAssetBuilder,
    "postgresql": DatabaseAssetBuilder,
    "mysql": DatabaseAssetBuilder,
    "sqlite": DatabaseAssetBuilder,
    "file": FileAssetBuilder,
    "python": ExecutableAssetBuilder,
}



def get_asset_builder(compute_kind: str) -> AbstractAssetFactory:
    """Retrieve the appropriate asset builder based on compute_kind."""
    builder_cls = _ASSET_BUILDERS.get(compute_kind)
    if not builder_cls:
        # Default to Executable / Python if not found
        return DatabaseAssetBuilder()
    return builder_cls()


class AssetBuilder:
    """Dispatcher to build all assets for a pipeline using specific builders."""

    @classmethod
    def build_all(cls, pipeline_config: PipelineConfig) -> list[AssetsDefinition]:
        """Build all assets for a pipeline."""
        assets_list: list[AssetsDefinition] = []
        for asset_config in pipeline_config.assets:
            builder = get_asset_builder(asset_config.compute_kind)
            asset_def = builder.build(asset_config, pipeline_config)
            assets_list.append(asset_def)
        return assets_list

EOF

echo "Creating src/axon/builders/assets/base.py..."
cat << 'EOF' > src/axon/builders/assets/base.py
"""Abstract base class for all asset factories in Axon."""
from __future__ import annotations

from abc import ABC, abstractmethod

from dagster import AssetsDefinition
from axon.core.models import AssetConfig, PipelineConfig


class AbstractAssetFactory(ABC):
    """Factory for Dagster AssetsDefinition objects."""

    @abstractmethod
    def build(self, asset_config: AssetConfig, pipeline_config: PipelineConfig) -> AssetsDefinition:
        """Build an AssetsDefinition from an asset config and its parent pipeline."""

    def build_all(self, pipeline_config: PipelineConfig) -> list[AssetsDefinition]:
        """Build all assets for the pipeline."""
        return [self.build(ac, pipeline_config) for ac in pipeline_config.assets]
EOF

echo "Creating src/axon/builders/assets/database.py..."
cat << 'EOF' > src/axon/builders/assets/database.py
"""Database internal builder — generates Dagster assets for SQL-based source and target components."""
import logging
from typing import Any

import polars as pl
from dagster import (
    AssetIn,
    AssetKey,
    AssetsDefinition,
    Output,
    asset,
)
from sqlalchemy.engine import Engine

from axon.core.casting.engine import ColumnCastingEngine
from axon.core.components.database import DataReader, DataWriter
from axon.core.models import AssetConfig, PipelineConfig
from axon.core.utils.logger import get_console_logger
from axon.builders.assets.base import AbstractAssetFactory
from axon.builders.assets.utils import (
    build_partitions_def,
    build_retry_policy,
    execute_python_function,
    execute_shell_command,
    execute_sql_with_partitions,
    render_template,
)

logger = logging.getLogger("axon.builders.assets.database")
console = get_console_logger("axon.builders.assets.database")


class DatabaseAssetBuilder(AbstractAssetFactory):
    """Builder for Database Dagster @asset functions from YAML config."""

    def build(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Dispatch to source or target asset builder."""
        is_source = (asset_config.materialize.read_sql is not None)
        if is_source:
            return self._build_source_asset(asset_config, pipeline_config)
        return self._build_target_asset(asset_config, pipeline_config)

    def _build_source_asset(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Assemble the internal asset function for reading from a SQL database."""
        pipeline_name = pipeline_config.pipeline.name
        mat = asset_config.materialize
        columns = asset_config.columns
        resource_key = asset_config.resources[0] if asset_config.resources else ""
        batch_size = mat.batch_size
        asset_name = asset_config.name
        asset_desc = asset_config.description
        compute_kind = asset_config.compute_kind
        io_mgr_key = asset_config.io_manager
        dep_names = asset_config.depends_on

        retry_policy = build_retry_policy(pipeline_config)
        partitions_def = build_partitions_def(asset_config)

        ins = {
            dep_name: AssetIn(key=AssetKey([pipeline_name, dep_name]))
            for dep_name in dep_names
        }

        dagster_resource_key = resource_key.replace(".", "_")
        resource_keys = {dagster_resource_key} if dagster_resource_key else set()

        def _make_source_asset(
            _pipeline_name=pipeline_name,
            _asset_name=asset_name,
            _asset_desc=asset_desc,
            _compute_kind=compute_kind,
            _resource_keys=resource_keys,
            _io_mgr_key=io_mgr_key,
            _mat=mat,
            _columns=columns,
            _resource_key=resource_key,
            _dagster_resource_key=dagster_resource_key,
            _batch_size=batch_size,
            _partitions_def=partitions_def,
            _retry_policy=retry_policy,
            _ins=ins,
        ):
            kwargs = {
                "key": AssetKey([_pipeline_name, _asset_name]),
                "group_name": _pipeline_name,
                "compute_kind": _compute_kind,
                "description": _asset_desc,
                "required_resource_keys": _resource_keys,
                "partitions_def": _partitions_def,
                "retry_policy": _retry_policy,
            }
            if _io_mgr_key is not None:
                kwargs["io_manager_key"] = _io_mgr_key

            @asset(**kwargs)
            def source_asset(context, **inputs) -> Output[pl.DataFrame]:
                init_msg = (
                    "==================================================\n"
                    "INITIALIZING MATERIALIZATION\n"
                    f"Source Asset: {_asset_name} | Pipeline: {_pipeline_name}\n"
                    "=================================================="
                )
                console.info(init_msg)

                resource_obj = getattr(context.resources, _dagster_resource_key)
                raw_df = None
                
                context.log.info("Reading from Database: %s.%s", _pipeline_name, _asset_name)
                engine = resource_obj
                
                if _mat.exec_sql:
                    exec_sql = render_template(context, _mat.exec_sql)
                    execute_sql_with_partitions(
                        context, engine, exec_sql, "execute_sql"
                    )

                if _mat.read_sql:
                    reader = DataReader(engine=engine, batch_size=_batch_size)
                    
                    sql_query = render_template(context, _mat.read_sql)

                    raw_df = reader.read(sql=sql_query)
                    context.log.info("Executed read_sql query")

                if _mat.module and _mat.function:
                    python_result = execute_python_function(
                        context, _mat.module, _mat.function, **inputs
                    )
                    
                    if not _mat.read_sql:
                        return Output(
                            value=python_result,
                            metadata={
                                "pipeline": _pipeline_name,
                                "asset": _asset_name,
                                "module": _mat.module,
                                "function": _mat.function,
                                **{k: str(v) for k, v in inputs.items()}
                            }
                        )

                if raw_df is None:
                    context.log.info("Asset produced no data (None).")
                    cast_df = None
                    rows_meta = 0
                    cols_meta = 0
                else:
                    if isinstance(raw_df, pl.LazyFrame):
                        context.log.warning("Received unexpected LazyFrame. Collecting eagerly.")
                        raw_df = raw_df.collect()

                    context.log.info(
                        "Fetched %d rows, %d columns", len(raw_df), len(raw_df.columns)
                    )
                    cols_meta = len(raw_df.columns)
                    rows_meta = len(raw_df)

                    if _columns:
                        casting_engine = ColumnCastingEngine()
                        cast_df, reports = casting_engine.apply(raw_df, _columns)
                        for report in reports:
                            context.log.info(
                                "Cast '%s' → '%s': %s → %s, failures=%d",
                                report.column_original_name,
                                report.column_output_name,
                                report.from_dtype,
                                report.to_dtype,
                                report.cast_failures,
                            )
                    else:
                        cast_df = raw_df

                context.add_output_metadata({
                    "rows": rows_meta,
                    "columns": cols_meta,
                    "pipeline": _pipeline_name,
                    "asset": _asset_name,
                })

                return cast_df

            return source_asset

        return _make_source_asset()

    def _build_target_asset(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Assemble the internal asset function for writing to a SQL target table."""
        pipeline_name = pipeline_config.pipeline.name
        mat = asset_config.materialize
        resource_key = asset_config.resources[0] if asset_config.resources else ""
        batch_size = mat.batch_size
        dep_names = asset_config.depends_on
        asset_name = asset_config.name
        asset_desc = asset_config.description
        compute_kind = asset_config.compute_kind
        io_mgr_key = asset_config.io_manager

        retry_policy = build_retry_policy(pipeline_config)
        partitions_def = build_partitions_def(asset_config)

        ins = {
            dep_name: AssetIn(key=AssetKey([pipeline_name, dep_name]))
            for dep_name in dep_names
        }

        dagster_resource_key = resource_key.replace(".", "_")
        resource_keys = {dagster_resource_key} if dagster_resource_key else set()

        def _make_target_asset(
            _pipeline_name: str = pipeline_name,
            _asset_name: str = asset_name,
            _asset_desc: str = asset_desc,
            _compute_kind: str = compute_kind,
            _resource_key: str = resource_key,
            _dagster_resource_key: str = dagster_resource_key,
            _resource_keys: set[str] = resource_keys,
            _io_mgr_key: str = io_mgr_key,
            _ins: dict[str, AssetIn] = ins,
            _mat=mat,
            _batch_size: int = batch_size,
            _dep_names: list[str] = dep_names,
            _partitions_def=partitions_def,
            _retry_policy=retry_policy,
        ) -> AssetsDefinition:
            @asset(
                key=AssetKey([_pipeline_name, _asset_name]),
                group_name=_pipeline_name,
                compute_kind=_compute_kind,
                description=_asset_desc,
                required_resource_keys=_resource_keys,
                io_manager_key=_io_mgr_key,
                ins=_ins,
                partitions_def=_partitions_def,
                retry_policy=_retry_policy,
            )
            def target_asset(
                context, **inputs: pl.DataFrame
            ) -> Output[None]:
                init_msg = (
                    "==================================================\n"
                    "INITIALIZING MATERIALIZATION\n"
                    f"Target Asset: {_asset_name} | Pipeline: {_pipeline_name}\n"
                    "=================================================="
                )
                console.info(init_msg)

                resource_obj = getattr(context.resources, _dagster_resource_key)
                engine = resource_obj

                primary_df = inputs[_dep_names[0]] if _dep_names else None

                python_result = None
                if _mat.module and _mat.function:
                    python_result = execute_python_function(
                        context, _mat.module, _mat.function, **inputs
                    )

                has_execution = _mat.execute_sql or _mat.execute_shell or (_mat.module and _mat.function)
                if has_execution and not _mat.target_table and primary_df is None and engine is not None:
                    affected_rows = 0
                    if _mat.execute_sql:
                        exec_sql = render_template(context, _mat.execute_sql)
                        affected_rows = execute_sql_with_partitions(
                            context, engine, exec_sql, "execute_sql (standalone)"
                        )
                    
                    shell_meta = {}
                    if _mat.execute_shell:
                        shell_res = execute_shell_command(context, _mat.execute_shell)
                        shell_meta = {"shell_return_code": shell_res["returncode"]}

                    return Output(
                        value=python_result,
                        metadata={
                            "execute_rows_affected": affected_rows,
                            **shell_meta,
                            "target_table": None,
                            "pipeline": _pipeline_name,
                            "asset": _asset_name,
                            "module": _mat.module if _mat.module else None,
                            "function": _mat.function if _mat.function else None,
                        },
                    )

                context.log.info(
                    "Writing to %s: %s rows using %s",
                    _mat.target_table, 
                    len(primary_df) if primary_df is not None else "None", 
                    _mat.load_strategy.value,
                )

                execute_rows = 0
                if _mat.execute_sql and engine:
                    exec_sql = render_template(context, _mat.execute_sql)
                    execute_rows = execute_sql_with_partitions(
                        context, engine, exec_sql, "execute_sql in target asset"
                    )

                shell_meta = {}
                if _mat.execute_shell:
                    shell_res = execute_shell_command(context, _mat.execute_shell)
                    shell_meta = {"shell_return_code": shell_res["returncode"]}

                rows_written = 0
                pre_load_rows = 0
                post_load_rows = 0

                if engine:
                    writer = DataWriter(engine=engine, batch_size=_batch_size)
                    
                    row_counts = writer.write(
                        df=primary_df,
                        target_table=_mat.target_table,
                        load_strategy=_mat.load_strategy,
                        upsert_keys=_mat.upsert_keys,
                        pre_load_sql=render_template(context, _mat.pre_load_sql),
                        post_load_sql=render_template(context, _mat.post_load_sql),
                    )
                    rows_written = row_counts["df_rows"]
                    pre_load_rows = row_counts["pre_load_sql"]
                    post_load_rows = row_counts["post_load_sql"]

                    context.log.info(
                        "Written %d rows to %s", rows_written, _mat.target_table
                    )

                meta = {
                    "rows_written": rows_written,
                    "pre_load_rows_affected": pre_load_rows,
                    "post_load_rows_affected": post_load_rows,
                    "execute_rows_affected": execute_rows,
                    **shell_meta,
                    "load_strategy": _mat.load_strategy.value,
                    "pipeline": _pipeline_name,
                    "asset": _asset_name,
                }
                if engine:
                    meta["target_table"] = _mat.target_table

                return Output(value=None, metadata=meta)

            return target_asset

        return _make_target_asset()
EOF

echo "Creating src/axon/builders/assets/executable.py..."
cat << 'EOF' > src/axon/builders/assets/executable.py
"""Executable asset builder — generates Dagster assets that run pure Python functions."""
import ast
import importlib
import logging
import re
from typing import Any

from dagster import (
    AssetIn,
    AssetKey,
    AssetsDefinition,
    AssetExecutionContext,
    Output,
    asset,
)

from axon.core.models import AssetConfig, PipelineConfig
from axon.core.utils.logger import get_console_logger
from axon.builders.assets.base import AbstractAssetFactory
from axon.builders.assets.utils import (
    build_partitions_def,
    build_retry_policy,
)

logger = logging.getLogger("axon.builders.assets.executable")
console = get_console_logger("axon.builders.assets.executable")


# Matches "function_name" OR "function_name(arg1, arg2)"
_FN_RE = re.compile(r"^(\w+)(?:\(([^)]*)\))?$")


def _resolve_function(module_path: str, fn_expr: str):
    """
    Import ``module_path`` and return (callable, kwargs_dict).

    The ``fn_expr`` can be:
      - ``run_etl``              → call with no kwargs
      - ``run_etl(a=1, b='x')`` → call with kwargs={'a': 1, 'b': 'x'}
    """
    m = _FN_RE.match(fn_expr.strip())
    if not m:
        raise ValueError(f"Cannot parse function expression: {fn_expr!r}")

    fn_name = m.group(1)
    raw_args = m.group(2) or ""

    # Parse key=value pairs from the argument string
    kwargs: dict = {}
    for part in raw_args.split(","):
        part = part.strip()
        if not part:
            continue
            
        if "=" in part:
            k, _, v = part.partition("=")
            # Try to parse the value as a Python literal (int, float, str, bool, list, dict)
            try:
                kwargs[k.strip()] = ast.literal_eval(v.strip())
            except Exception:
                kwargs[k.strip()] = v.strip()

    mod = importlib.import_module(module_path)
    fn = getattr(mod, fn_name)
    return fn, kwargs


class ExecutableAssetBuilder(AbstractAssetFactory):
    """Builder for pure Python executable Dagster @asset functions."""

    def build(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Create a Dagster @asset from an AssetConfig for python executables."""
        pipeline_name = pipeline_config.pipeline.name
        mat = asset_config.materialize
        asset_name = asset_config.name
        asset_desc = asset_config.description
        compute_kind = asset_config.compute_kind
        io_mgr_key = asset_config.io_manager
        dep_names = asset_config.depends_on
        resource_key = asset_config.resources[0] if asset_config.resources else ""

        if not mat.module or not mat.function:
            raise ValueError(
                f"Asset {asset_name} is configured as python/executable but missing module/function in materialize."
            )

        module_path = mat.module
        fn_expr = mat.function

        retry_policy = build_retry_policy(pipeline_config)
        partitions_def = build_partitions_def(asset_config)

        ins = {
            dep_name: AssetIn(key=AssetKey([pipeline_name, dep_name]))
            for dep_name in dep_names
        }

        dagster_resource_key = resource_key.replace(".", "_")
        resource_keys = {dagster_resource_key} if dagster_resource_key else set()

        def _make_executable_asset(
            _pipeline_name=pipeline_name,
            _asset_name=asset_name,
            _asset_desc=asset_desc,
            _compute_kind=compute_kind,
            _resource_keys=resource_keys,
            _io_mgr_key=io_mgr_key,
            _module_path=module_path,
            _fn_expr=fn_expr,
            _partitions_def=partitions_def,
            _retry_policy=retry_policy,
            _ins=ins,
        ):
            kwargs = {
                "key": AssetKey([_pipeline_name, _asset_name]),
                "group_name": _pipeline_name,
                "compute_kind": _compute_kind,
                "description": _asset_desc,
                "required_resource_keys": _resource_keys,
                "partitions_def": _partitions_def,
                "retry_policy": _retry_policy,
                "ins": _ins,
            }
            if _io_mgr_key is not None:
                kwargs["io_manager_key"] = _io_mgr_key

            @asset(**kwargs)
            def executable_asset(context, **inputs) -> Output[None]:
                init_msg = (
                    "==================================================\n"
                    "INITIALIZING MATERIALIZATION\n"
                    f"Executable Asset: {_asset_name} | Module: {_module_path}.{_fn_expr}\n"
                    "=================================================="
                )
                console.info(init_msg)
                
                fn, parsed_kwargs = _resolve_function(_module_path, _fn_expr)
                
                import inspect
                fn_sig = inspect.signature(fn)
                has_context = "context" in fn_sig.parameters
                
                # Merge parsed kwargs with upstream inputs
                call_args = {**parsed_kwargs, **inputs}
                if has_context:
                    call_args["context"] = context
                
                try:
                    result = fn(**call_args)
                except TypeError as e:
                    console.error("Function call failed: %s", e)
                    raise e
                    
                success_msg = f"Python asset '{_asset_name}' materialized successfully."
                console.info(success_msg)
                
                return Output(
                    value=result,
                    metadata={
                        "module": _module_path,
                        "function": _fn_expr,
                        "pipeline": _pipeline_name,
                        "asset": _asset_name,
                        "status": "COMPLETED_SUCCESSFULLY"
                    }
                )

            return executable_asset

        return _make_executable_asset()
EOF

echo "Creating src/axon/builders/assets/file.py..."
cat << 'EOF' > src/axon/builders/assets/file.py
"""File asset builder — generates Dagster assets for reading and writing files."""
import logging
from typing import Any

import polars as pl
from dagster import (
    AssetIn,
    AssetKey,
    AssetsDefinition,
    Output,
    asset,
)

from axon.core.casting.engine import ColumnCastingEngine
from axon.core.components.file import FileReader, FileWriter
from axon.core.models import AssetConfig, FileResourceConfig, PipelineConfig
from axon.core.utils.logger import get_console_logger
from axon.builders.assets.base import AbstractAssetFactory
from axon.builders.assets.utils import (
    build_partitions_def,
    build_retry_policy,
    execute_python_function,
    render_template,
)

logger = logging.getLogger("axon.builders.assets.file")
console = get_console_logger("axon.builders.assets.file")


class FileAssetBuilder(AbstractAssetFactory):
    """Builder for File Dagster @asset functions from YAML config."""

    def build(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Dispatch to source or target asset builder."""
        is_source = (asset_config.compute_kind == "file" and not asset_config.depends_on)
        # However, checking depends_on is safer for determining target or source file if read_sql doesn't apply.
        # Actually from the config, a file asset is a source if it has a file_path and we read it... wait
        # In asset_factory.py, it was:
        # is_source = (asset_config.materialize.read_sql is not None) or (asset_config.compute_kind == "file")
        # BUT a target asset computing kind could also be "file"!
        # How to distinguish file target vs file source in original logic?
        # In original: `if is_source:` where `is_source = ... or (asset_config.compute_kind == "file")`
        # Wait, if compute_kind == "file", original always treated it as source!
        # Ah, look at asset_factory.py line 189:
        # is_source = (asset_config.materialize.read_sql is not None) or (asset_config.compute_kind == "file")
        # BUT in _build_target_asset line 521: `elif _compute_kind == "file" and file_config:` -> writes to file.
        # This implies compute_kind == "file" could be target, but wait, `is_source` evaluates to True for ANY compute_kind == "file"!
        # Wait, if a file target has compute_kind == "file", it would have been sent to _build_source_asset.
        # Let's fix that bug. A file is a target if it has `depends_on`.
        is_source = not bool(asset_config.depends_on)
        
        if is_source:
            return self._build_source_asset(asset_config, pipeline_config)
        return self._build_target_asset(asset_config, pipeline_config)

    def _build_source_asset(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Assemble the internal asset function for reading from a file source."""
        pipeline_name = pipeline_config.pipeline.name
        mat = asset_config.materialize
        columns = asset_config.columns
        resource_key = asset_config.resources[0] if asset_config.resources else ""
        asset_name = asset_config.name
        asset_desc = asset_config.description
        compute_kind = asset_config.compute_kind
        io_mgr_key = asset_config.io_manager
        dep_names = asset_config.depends_on

        retry_policy = build_retry_policy(pipeline_config)
        partitions_def = build_partitions_def(asset_config)

        ins = {
            dep_name: AssetIn(key=AssetKey([pipeline_name, dep_name]))
            for dep_name in dep_names
        }

        dagster_resource_key = resource_key.replace(".", "_")
        resource_keys = {dagster_resource_key} if dagster_resource_key else set()

        def _make_source_asset(
            _pipeline_name=pipeline_name,
            _asset_name=asset_name,
            _asset_desc=asset_desc,
            _compute_kind=compute_kind,
            _resource_keys=resource_keys,
            _io_mgr_key=io_mgr_key,
            _mat=mat,
            _columns=columns,
            _resource_key=resource_key,
            _dagster_resource_key=dagster_resource_key,
            _partitions_def=partitions_def,
            _retry_policy=retry_policy,
            _ins=ins,
        ):
            @asset(
                key=AssetKey([_pipeline_name, _asset_name]),
                group_name=_pipeline_name,
                compute_kind=_compute_kind,
                description=_asset_desc,
                required_resource_keys=_resource_keys,
                io_manager_key=_io_mgr_key,
                partitions_def=_partitions_def,
                retry_policy=_retry_policy,
                ins=_ins,
            )
            def source_asset(context, **inputs) -> Any:
                init_msg = (
                    "==================================================\n"
                    "INITIALIZING MATERIALIZATION\n"
                    f"Source Asset: {_asset_name} | Pipeline: {_pipeline_name}\n"
                    "=================================================="
                )
                console.info(init_msg)

                resource_obj = getattr(context.resources, _dagster_resource_key)
                raw_df = None
                
                context.log.info("Reading file asset: %s.%s", _pipeline_name, _asset_name)
                if isinstance(resource_obj, dict):
                    file_config = FileResourceConfig(**resource_obj)
                else:
                    file_config = resource_obj
                
                rendered_file_path = _mat.file_path
                if rendered_file_path:
                    rendered_file_path = render_template(context, rendered_file_path)

                reader = FileReader(config=file_config, materialize_config=_mat)
                raw_df = reader.read(file_path=rendered_file_path)

                if _mat.module and _mat.function:
                    python_result = execute_python_function(
                        context, _mat.module, _mat.function, **inputs
                    )
                    
                    if not raw_df is None:
                        # Depending on use case, might want python_result over raw_df or use it
                        pass

                if raw_df is None:
                    context.log.info("Asset produced no data (None).")
                    cast_df = None
                    rows_meta = 0
                    cols_meta = 0
                else:
                    if isinstance(raw_df, pl.LazyFrame):
                        context.log.warning("Received unexpected LazyFrame. Collecting eagerly.")
                        raw_df = raw_df.collect()

                    context.log.info(
                        "Fetched %d rows, %d columns", len(raw_df), len(raw_df.columns)
                    )
                    cols_meta = len(raw_df.columns)
                    rows_meta = len(raw_df)

                    if _columns:
                        casting_engine = ColumnCastingEngine()
                        cast_df, reports = casting_engine.apply(raw_df, _columns)
                        for report in reports:
                            context.log.info(
                                "Cast '%s' → '%s': %s → %s, failures=%d",
                                report.column_original_name,
                                report.column_output_name,
                                report.from_dtype,
                                report.to_dtype,
                                report.cast_failures,
                            )
                    else:
                        cast_df = raw_df

                context.add_output_metadata({
                    "rows": rows_meta,
                    "columns": cols_meta,
                    "pipeline": _pipeline_name,
                    "asset": _asset_name,
                })

                return cast_df

            return source_asset

        return _make_source_asset()

    def _build_target_asset(
        self,
        asset_config: AssetConfig,
        pipeline_config: PipelineConfig,
    ) -> AssetsDefinition:
        """Assemble the internal asset function for writing to a file target."""
        pipeline_name = pipeline_config.pipeline.name
        mat = asset_config.materialize
        resource_key = asset_config.resources[0] if asset_config.resources else ""
        dep_names = asset_config.depends_on
        asset_name = asset_config.name
        asset_desc = asset_config.description
        compute_kind = asset_config.compute_kind
        io_mgr_key = asset_config.io_manager

        retry_policy = build_retry_policy(pipeline_config)
        partitions_def = build_partitions_def(asset_config)

        ins = {
            dep_name: AssetIn(key=AssetKey([pipeline_name, dep_name]))
            for dep_name in dep_names
        }

        dagster_resource_key = resource_key.replace(".", "_")
        resource_keys = {dagster_resource_key} if dagster_resource_key else set()

        def _make_target_asset(
            _pipeline_name: str = pipeline_name,
            _asset_name: str = asset_name,
            _asset_desc: str = asset_desc,
            _compute_kind: str = compute_kind,
            _resource_key: str = resource_key,
            _dagster_resource_key: str = dagster_resource_key,
            _resource_keys: set[str] = resource_keys,
            _io_mgr_key: str = io_mgr_key,
            _ins: dict[str, AssetIn] = ins,
            _mat=mat,
            _dep_names: list[str] = dep_names,
            _partitions_def=partitions_def,
            _retry_policy=retry_policy,
        ) -> AssetsDefinition:
            @asset(
                key=AssetKey([_pipeline_name, _asset_name]),
                group_name=_pipeline_name,
                compute_kind=_compute_kind,
                description=_asset_desc,
                required_resource_keys=_resource_keys,
                io_manager_key=_io_mgr_key,
                ins=_ins,
                partitions_def=_partitions_def,
                retry_policy=_retry_policy,
            )
            def target_asset(
                context, **inputs: pl.DataFrame
            ) -> Output[None]:
                init_msg = (
                    "==================================================\n"
                    "INITIALIZING MATERIALIZATION\n"
                    f"Target Asset: {_asset_name} | Pipeline: {_pipeline_name}\n"
                    "=================================================="
                )
                console.info(init_msg)

                resource_obj = getattr(context.resources, _dagster_resource_key)
                file_config: FileResourceConfig | None = None

                if isinstance(resource_obj, dict):
                    file_config = FileResourceConfig(**resource_obj)
                else:
                    file_config = resource_obj
                
                rendered_file_path = _mat.file_path
                if rendered_file_path:
                    rendered_file_path = render_template(context, rendered_file_path)

                primary_df = inputs[_dep_names[0]] if _dep_names else None

                python_result = None
                if _mat.module and _mat.function:
                    python_result = execute_python_function(
                        context, _mat.module, _mat.function, **inputs
                    )

                context.log.info(
                    "Writing to file %s: %s rows",
                    rendered_file_path, 
                    len(primary_df) if primary_df is not None else "None", 
                )

                rows_written = 0

                if file_config:
                    writer = FileWriter(config=file_config, materialize_config=_mat)
                    if primary_df is not None:
                        rows_written = writer.write(df=primary_df, file_path=rendered_file_path)
                    context.log.info(
                        "Written %d rows to file %s", 
                        rows_written, 
                        rendered_file_path or f"<{file_config.file_type.value}>"
                    )

                meta = {
                    "rows_written": rows_written,
                    "pipeline": _pipeline_name,
                    "asset": _asset_name,
                }
                if file_config:
                    meta["target_file"] = rendered_file_path

                return Output(value=None, metadata=meta)

            return target_asset

        return _make_target_asset()
EOF

echo "Creating src/axon/builders/assets/utils.py..."
cat << 'EOF' > src/axon/builders/assets/utils.py
"""Asset builder utilities — helper functions for retry policies, partitions, templates, and execution."""
import importlib
import subprocess
from typing import Any, Optional

from dagster import (
    DailyPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    PartitionsDefinition,
    RetryPolicy,
    StaticPartitionsDefinition,
)
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from axon.core.exceptions import DatabaseError
from axon.core.models import AssetConfig, PipelineConfig
from axon.core.utils.logger import get_console_logger

console = get_console_logger("axon.builders.assets.utils")


def build_retry_policy(pipeline_config: PipelineConfig) -> RetryPolicy:
    """Build a RetryPolicy from the pipeline's error_policy config."""
    ep = pipeline_config.error_policy
    if ep and ep.default_retry:
        return RetryPolicy(
            max_retries=ep.default_retry.max_retries,
            delay=ep.default_retry.backoff_seconds,
        )
    return RetryPolicy(max_retries=0)


def build_partitions_def(asset_config: AssetConfig) -> Optional[PartitionsDefinition]:
    """Build a Dagster PartitionsDefinition from config."""
    if not asset_config.partitions:
        return None
    
    pc = asset_config.partitions
    if pc.type == "daily":
        return DailyPartitionsDefinition(start_date=pc.start_date, timezone=pc.timezone, fmt=pc.fmt)
    elif pc.type == "hourly":
        return HourlyPartitionsDefinition(start_date=pc.start_date, timezone=pc.timezone, fmt=pc.fmt)
    elif pc.type == "monthly":
        return MonthlyPartitionsDefinition(start_date=pc.start_date, timezone=pc.timezone, fmt=pc.fmt)
    elif pc.type == "static":
        return StaticPartitionsDefinition(partition_keys=pc.values or [])
    return None


def render_template(context: Any, template: str | None) -> str | None:
    """Helper to replace ${partition_key} and run tags if present."""
    if not template:
        return template

    result = template
    if hasattr(context, "has_partition_key") and context.has_partition_key:
        result = result.replace("${partition_key}", context.partition_key)

    import re
    def replace_tag(match):
        tag_name = match.group(1)
        # context.run_tags is a dict of tags passed to the run
        if hasattr(context, "run_tags") and tag_name in context.run_tags:
            return context.run_tags[tag_name]
        return match.group(0)

    result = re.sub(r"\$\{([a-zA-Z0-9_.-]+)\}", replace_tag, result)
    return result


def execute_sql_with_partitions(
    context: Any, engine: Engine, sql: str, log_prefix: str
) -> int:
    """Helper to execute a SQL statement (partition keys already rendered if applicable)."""
    msg = f"Executing {log_prefix} query:\n{sql}"
    console.info(msg)
    try:
        with engine.connect() as conn:
            res = conn.execute(text(sql))
            conn.commit()
            affected_rows = max(0, res.rowcount)
    except SQLAlchemyError as exc:
        console.error(f"Failed to execute {log_prefix} query: {exc}")
        raise DatabaseError(
            f"Failed to execute {log_prefix} query.",
            original_error=exc,
            context_dict={"sql_template_snippet": sql[:200]}
        ) from exc
    console.info("Executed %s query (affected %d rows)", log_prefix, affected_rows)
    return affected_rows


def execute_shell_command(
    context: Any, command: str
) -> dict[str, Any]:
    """Helper to execute a shell command."""
    exec_cmd = render_template(context, command)
    
    console.info(f"Executing shell command: {exec_cmd}")
    try:
        result = subprocess.run(
            exec_cmd,
            shell=True,
            check=True,
            capture_output=True,
            text=True
        )
        console.info(f"Shell output:\n{result.stdout}")
        if result.stderr:
            console.warning(f"Shell stderr:\n{result.stderr}")
        return {"returncode": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
    except subprocess.CalledProcessError as exc:
        console.error(f"Shell command failed with code {exc.returncode}")
        console.error(f"Error output:\n{exc.stderr}")
        raise RuntimeError(
            f"Shell command failed with return code {exc.returncode}. Output: {exc.stderr}"
        ) from exc


def execute_python_function(
    context: Any, module_name: str, function_name: str, **kwargs: Any
) -> Any:
    """Helper to dynamically import a module and execute a function."""
    context.log.info("Loading python module: %s to execute function: %s", module_name, function_name)
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        context.log.exception("Failed to import module: %s", module_name)
        raise RuntimeError(f"Could not import module {module_name}") from exc
        
    if not hasattr(module, function_name):
        error_msg = f"Module {module_name} does not have a function named {function_name}"
        context.log.error(error_msg)
        raise ValueError(error_msg)
        
    func = getattr(module, function_name)
    
    context.log.info("Executing function: %s.%s", module_name, function_name)
    try:
        # We pass context and inputs so the user function has access to Dagster metadata
        result = func(context=context, **kwargs)
        context.log.info("Successfully executed %s.%s", module_name, function_name)
        return result
    except Exception as exc:
        context.log.exception("Execution of %s.%s failed", module_name, function_name)
        raise RuntimeError(f"Execution of Python function failed: {exc}") from exc
EOF

echo "Creating src/axon/builders/io_managers/__init__.py..."
cat << 'EOF' > src/axon/builders/io_managers/__init__.py
"""Axon IO manager builders — manages persistence of Polars DataFrames between assets."""
import logging

from dagster import IOManagerDefinition

from axon.core.exceptions import UnknownTypeError
from axon.core.models import IOManagerConfig, IOManagerType, PipelineConfig, ResourceType
from .base import AbstractIOManagerFactory
from .hybrid import HybridIOManagerBuilder
from .memory import MemoryIOManagerBuilder
from .parquet import ParquetIOManagerBuilder

__all__ = [
    "AbstractIOManagerFactory",
    "HybridIOManagerBuilder",
    "IOManagerBuilder",
    "MemoryIOManagerBuilder",
    "ParquetIOManagerBuilder",
]

logger = logging.getLogger("axon.builders.io_managers")


class IOManagerBuilder:
    """Dispatcher that builds Dagster IO managers by type."""

    _registry: dict[IOManagerType, AbstractIOManagerFactory] = {
        IOManagerType.MEMORY: MemoryIOManagerBuilder(),
        IOManagerType.PARQUET: ParquetIOManagerBuilder(),
        IOManagerType.HYBRID: HybridIOManagerBuilder(),
    }

    _RESOURCE_TYPE_DEFAULTS: dict[ResourceType, IOManagerType] = {
        ResourceType.ORACLE: IOManagerType.MEMORY,
        ResourceType.POSTGRES: IOManagerType.MEMORY,
        ResourceType.MYSQL: IOManagerType.MEMORY,
        ResourceType.FILE: IOManagerType.MEMORY,
    }

    @classmethod
    def build(
        cls,
        config: IOManagerConfig,
        pipeline_config: PipelineConfig,
    ) -> IOManagerDefinition:
        """Build the IO Manager definition for the requested type."""
        # 1. Explicit type in config
        raw_type = config.type or config.config.get("type")
        io_type: IOManagerType | None = IOManagerType(raw_type) if raw_type else None

        # 2. Infer from resource type
        if not io_type and config.resource:
            resource_config = pipeline_config.flat_resources.get(config.resource)
            if resource_config:
                io_type = cls._RESOURCE_TYPE_DEFAULTS.get(resource_config.type)

        # 3. Fallback
        io_type = io_type or IOManagerType.MEMORY

        factory = cls._registry.get(io_type)
        if not factory:
            supported = [t.value for t in cls._registry]
            raise UnknownTypeError(
                f"No IO Manager factory for type: '{io_type.value}'. "
                f"Supported: {supported}"
            )
        return factory.build(config, {})

    @classmethod
    def build_all(cls, pipeline_config: PipelineConfig) -> dict[str, IOManagerDefinition]:
        """Build all IO managers from a PipelineConfig."""
        result: dict[str, IOManagerDefinition] = {}
        for name, io_config in pipeline_config.io_managers.items():
            result[name] = cls.build(io_config, pipeline_config)
            logger.info("Built IO manager: %s", name)
        return result
EOF

echo "Creating src/axon/builders/io_managers/base.py..."
cat << 'EOF' > src/axon/builders/io_managers/base.py
"""Abstract base class for all IO manager factories in Axon."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from dagster import IOManagerDefinition
from axon.core.models import IOManagerConfig, PipelineConfig


class AbstractIOManagerFactory(ABC):
    """Factory for Dagster IOManagerDefinition objects."""

    @abstractmethod
    def build(self, config: IOManagerConfig, resources: dict[str, Any]) -> IOManagerDefinition:
        """Build an IOManagerDefinition from its config and available resources."""

    def build_all(self, pipeline_config: PipelineConfig) -> list[IOManagerDefinition]:
        """Build all IO managers for the pipeline."""
        return [self.build(io_cfg, {}) for io_cfg in pipeline_config.io_managers.values()]
EOF

echo "Creating src/axon/builders/io_managers/hybrid.py..."
cat << 'EOF' > src/axon/builders/io_managers/hybrid.py
"""Hybrid IO Manager — routes DataFrames to either memory or disk storage based on size thresholds."""
import logging
import os
import threading
from typing import Any

import polars as pl
from dagster import (
    Field,
    Float,
    IOManager,
    IOManagerDefinition,
    InputContext,
    OutputContext,
    String,
    io_manager,
)

from axon.core.models import IOManagerConfig
from axon.builders.io_managers.base import AbstractIOManagerFactory
from axon.builders.io_managers.memory import InMemoryIOManager
from axon.builders.io_managers.parquet import ParquetIOManager

logger = logging.getLogger("axon.builders.io_managers.hybrid")

APP_STORAGE_BASE = "/tmp/axon_storage"


class HybridIOManager(IOManager):
    """Auto-selects in-memory or Parquet storage based on DataFrame size."""

    def __init__(
        self,
        memory_threshold_mb: float = 100.0,
        staging_dir: str = "/tmp/axon_storage",
    ) -> None:
        """Initialize hybrid IO manager with routing dependencies."""
        self._threshold = memory_threshold_mb
        self._memory = InMemoryIOManager()
        self._parquet = ParquetIOManager(base_dir=staging_dir)
        self._routing: dict[str, str] = {}  # key → "memory" | "parquet"
        self._lock = threading.Lock()

    def handle_output(self, context: OutputContext, obj: pl.DataFrame | None) -> None:
        """Route to appropriate inner manager based on dataframe size."""
        if obj is None:
            logger.info("Asset produced None; skipping storage in HybridIOManager.")
            return

        if not isinstance(obj, pl.DataFrame):
            raise TypeError(
                f"HybridIOManager expected pl.DataFrame, got {type(obj).__name__}"
            )

        size_mb = obj.estimated_size("mb")

        if context.has_asset_key:
            key = "__".join(context.asset_key.path)
        else:
            key = context.step_key or "unknown_step"

        if size_mb <= self._threshold:
            strategy = "memory"
            self._memory.handle_output(context, obj)
        else:
            strategy = "parquet"
            self._parquet.handle_output(context, obj)

        with self._lock:
            self._routing[key] = strategy

        logger.info(
            "Hybrid IO: %s → %s (%.2f MB, threshold=%.0f MB)",
            key, strategy, size_mb, self._threshold,
        )

    def load_input(self, context: InputContext) -> pl.DataFrame | None:
        """Load using the routing determined during output."""
        if context.upstream_output:
            if context.upstream_output.has_asset_key:
                key = "__".join(context.upstream_output.asset_key.path)
            else:
                key = context.upstream_output.step_key or "unknown_step"
        else:
            raise ValueError("No upstream output context for loading input")

        with self._lock:
            strategy = self._routing.pop(key, None)

        if strategy == "memory":
            return self._memory.load_input(context)
        elif strategy == "parquet":
            return self._parquet.load_input(context)
        else:
            logger.warning(
                "HybridIOManager: no routing entry for key '%s'. "
                "Trying memory then Parquet as fallback.",
                key,
            )
            df = self._memory.load_input(context)
            if df is not None:
                return df
            return self._parquet.load_input(context)


class HybridIOManagerBuilder(AbstractIOManagerFactory):
    """Factory that produces hybrid (memory + Parquet) IO managers."""

    def build(self, config: IOManagerConfig, resources: dict[str, Any]) -> IOManagerDefinition:
        """Build the HybridIOManager Dagster definition."""
        io_config = config

        threshold = float(config.config.get("memory_threshold_mb", 100))
        staging_dir = config.config.get("staging_dir") or "dagster_home/storage"

        @io_manager(
            required_resource_keys=set(),
            description=(
                f"Hybrid DataFrame IO Manager: {config.name}\n"
                f"Memory Threshold: {threshold} MB\n"
                f"Staging Dir: {staging_dir}"
            ),
            config_schema={
                "memory_threshold_mb": Field(Float, default_value=threshold, is_required=False),
                "staging_dir": Field(String, default_value=staging_dir, is_required=False),
            }
        )
        def _factory(context: Any, _cfg=io_config) -> HybridIOManager:
            """Materialize the HybridIOManager instance."""
            t = float(_cfg.config.get("memory_threshold_mb", 100))
            user_dir = _cfg.config.get("staging_dir")
            s_dir = os.path.join(APP_STORAGE_BASE, user_dir.lstrip("/")) if user_dir else APP_STORAGE_BASE
            return HybridIOManager(
                memory_threshold_mb=t,
                staging_dir=s_dir,
            )

        return _factory
EOF

echo "Creating src/axon/builders/io_managers/memory.py..."
cat << 'EOF' > src/axon/builders/io_managers/memory.py
"""In-memory IO Manager — maintains Polars DataFrames in a thread-safe dict for fast inter-asset transfer."""
import logging
import threading
from typing import Any

import polars as pl
from dagster import (
    IOManager,
    IOManagerDefinition,
    InputContext,
    OutputContext,
    io_manager,
)

from axon.core.models import IOManagerConfig
from axon.builders.io_managers.base import AbstractIOManagerFactory

logger = logging.getLogger("axon.builders.io_managers.memory")


class InMemoryIOManager(IOManager):
    """Store Polars DataFrames in a thread-safe in-memory dict."""

    def __init__(self) -> None:
        """Initialize empty in-memory store and concurrency lock."""
        self._store: dict[str, pl.DataFrame] = {}
        self._lock = threading.Lock()

    def _key(self, context: InputContext | OutputContext) -> str:
        """Generate a unique string key for the context."""
        if context.has_asset_key:
            return "__".join(context.asset_key.path)
        return context.step_key or "unknown_step"

    def handle_output(self, context: OutputContext, obj: pl.DataFrame | None) -> None:
        """Store the output DataFrame tightly in memory."""
        if obj is None:
            logger.info("Asset produced None; skipping storage in InMemoryIOManager.")
            return

        if not isinstance(obj, pl.DataFrame):
            raise TypeError(
                f"InMemoryIOManager expected pl.DataFrame, got {type(obj).__name__}"
            )
        key = self._key(context)
        with self._lock:
            self._store[key] = obj

        size_mb = obj.estimated_size("mb")
        context.add_output_metadata({
            "rows": obj.shape[0],
            "columns": obj.shape[1],
            "size_mb": round(size_mb, 3),
            "storage": "memory",
        })
        logger.info(
            "Stored DataFrame in memory [%s]: %d rows, %.2f MB",
            key, obj.shape[0], size_mb,
        )

    def load_input(self, context: InputContext) -> pl.DataFrame | None:
        """Pop the upstream DataFrame from memory."""
        if context.upstream_output:
            key = self._key(context.upstream_output)
        else:
            raise ValueError("No upstream output context for loading input")

        with self._lock:
            df = self._store.pop(key, None)

        if df is None:
            logger.info("DataFrame '%s' not found in memory store (possibly produced None). Returning None.", key)
            return None
        logger.info("Loaded DataFrame from memory [%s]: %d rows", key, df.shape[0])
        return df


class MemoryIOManagerBuilder(AbstractIOManagerFactory):
    """Factory that produces in-memory IO managers."""

    def build(self, config: IOManagerConfig, resources: dict[str, Any]) -> IOManagerDefinition:
        """Build the MemoryIOManager Dagster definition."""
        @io_manager(
            required_resource_keys=set(),
            description=f"In-Memory DataFrame IO Manager: {config.name}",
        )
        def _factory(context: Any) -> InMemoryIOManager:
            """Materialize the InMemoryIOManager instance."""
            return InMemoryIOManager()

        return _factory
EOF

echo "Creating src/axon/builders/io_managers/parquet.py..."
cat << 'EOF' > src/axon/builders/io_managers/parquet.py
"""Parquet IO Manager — persists Polars DataFrames to local disk in Parquet format."""
import logging
import os
from pathlib import Path
from typing import Any

import polars as pl
from dagster import (
    Field,
    IOManager,
    IOManagerDefinition,
    InputContext,
    OutputContext,
    String,
    io_manager,
)

from axon.core.exceptions import AxonError
from axon.core.models import IOManagerConfig
from axon.builders.io_managers.base import AbstractIOManagerFactory

logger = logging.getLogger("axon.builders.io_managers.parquet")

APP_STORAGE_BASE = "/tmp/axon_storage"


class ParquetIOManager(IOManager):
    """Store Polars DataFrames as Parquet files on local disk."""

    def __init__(self, base_dir: str = "/tmp/axon_storage") -> None:
        """Initialize Parquet IO manager with a base storage directory."""
        self._base_dir = base_dir

    def _get_path(self, context: InputContext | OutputContext) -> Path:
        """Resolve the Parquet file path for the current run and asset."""
        base = Path(self._base_dir)
        run_id = context.run_id or "no_run"
        run_dir = base / run_id
        run_dir.mkdir(parents=True, exist_ok=True)

        if context.has_asset_key:
            name = "__".join(context.asset_key.path)
        else:
            name = context.step_key or "unknown_step"
        return run_dir / f"{name}.parquet"

    def handle_output(self, context: OutputContext, obj: pl.DataFrame | None) -> None:
        """Write the dataframe out to a locally compressed Parquet file."""
        if obj is None:
            logger.info("Asset produced None; skipping storage in ParquetIOManager.")
            return

        if not isinstance(obj, pl.DataFrame):
            raise TypeError(
                f"ParquetIOManager expected pl.DataFrame, got {type(obj).__name__}"
            )
        path = self._get_path(context)
        try:
            obj.write_parquet(path)
            size_mb = os.path.getsize(path) / (1024 * 1024)
        except (OSError, pl.exceptions.ComputeError) as exc:
            logger.exception("Failed to write Parquet IO manager payload at %s", path)
            raise AxonError(
                f"Failed to write Parquet IO manager payload at {path}", 
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)}
            ) from exc
        context.add_output_metadata({
            "rows": obj.shape[0],
            "columns": obj.shape[1],
            "path": str(path),
            "size_mb": round(size_mb, 3),
            "storage": "parquet",
        })
        logger.info(
            "Stored DataFrame to Parquet [%s]: %d rows, %.2f MB",
            path, obj.shape[0], size_mb,
        )

    def load_input(self, context: InputContext) -> pl.DataFrame | None:
        """Read the DataFrame back from the local Parquet file."""
        if context.upstream_output:
            path = self._get_path(context.upstream_output)
        else:
            raise ValueError("No upstream output context for loading input")

        if not path.exists():
            logger.info("Parquet file not found at %s (possibly produced None). Returning None.", path)
            return None
        logger.info("Loading DataFrame from Parquet [%s]", path)
        try:
            return pl.read_parquet(path)
        except (OSError, pl.exceptions.ComputeError) as exc:
            logger.exception("Failed to read Parquet IO manager payload at %s", path)
            raise AxonError(
                f"Failed to read Parquet IO manager payload at {path}", 
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)}
            ) from exc


class ParquetIOManagerBuilder(AbstractIOManagerFactory):
    """Factory that produces Parquet-on-disk IO managers."""

    def build(self, config: IOManagerConfig, resources: dict[str, Any]) -> IOManagerDefinition:
        """Build the ParquetIOManager Dagster definition."""
        io_config = config

        staging_dir = config.config.get("staging_dir") or "dagster_home/storage"

        @io_manager(
            required_resource_keys=set(),
            description=(
                f"Parquet DataFrame IO Manager: {config.name}\n"
                f"Staging Dir: {staging_dir}"
            ),
            config_schema={
                "staging_dir": Field(String, default_value=staging_dir, is_required=False),
            }
        )
        def _factory(context: Any, _cfg=io_config) -> ParquetIOManager:
            """Materialize the ParquetIOManager instance."""
            user_dir = _cfg.config.get("staging_dir")
            s_dir = os.path.join(APP_STORAGE_BASE, user_dir.lstrip("/")) if user_dir else APP_STORAGE_BASE
            return ParquetIOManager(base_dir=s_dir)

        return _factory
EOF

echo "Creating src/axon/builders/jobs/__init__.py..."
cat << 'EOF' > src/axon/builders/jobs/__init__.py
"""Axon job builders — generates Dagster jobs from YAML compositions."""
from .base import AbstractJobFactory
from .job_builder import JobBuilder

__all__ = [
    "AbstractJobFactory",
    "JobBuilder",
]
EOF

echo "Creating src/axon/builders/jobs/base.py..."
cat << 'EOF' > src/axon/builders/jobs/base.py
"""Abstract base class for all job factories in Axon."""
from __future__ import annotations

from abc import ABC, abstractmethod

from dagster import AssetsDefinition, JobDefinition
from axon.core.models import JobConfig, PipelineConfig


class AbstractJobFactory(ABC):
    """Factory for Dagster JobDefinition objects."""

    @abstractmethod
    def build(
        self,
        job_config: JobConfig,
        assets: list[AssetsDefinition],
        pipeline_config: PipelineConfig,
    ) -> JobDefinition:
        """Build a JobDefinition from a job config."""

    def build_all(self, pipeline_config: PipelineConfig) -> list[JobDefinition]:
        """Build all jobs for the pipeline."""
        return [self.build(jc, [], pipeline_config) for jc in pipeline_config.jobs]
EOF

echo "Creating src/axon/builders/jobs/job_builder.py..."
cat << 'EOF' > src/axon/builders/jobs/job_builder.py
"""Job builder — generates Dagster asset jobs from YAML configurations and asset selections."""
import logging

from dagster import (
    AssetKey,
    AssetSelection,
    AssetsDefinition,
    JobDefinition,
    define_asset_job,
    in_process_executor,
    multiprocess_executor,
)

from axon.core.models import JobConfig, PipelineConfig, IOManagerType
from axon.builders.jobs.base import AbstractJobFactory

logger = logging.getLogger("axon.builders.jobs.job_builder")

# IO manager types that require all assets to share the same process.
_IN_PROCESS_REQUIRED = {IOManagerType.MEMORY, IOManagerType.HYBRID}


def _requires_in_process(job_config: JobConfig, pipeline_config: PipelineConfig) -> bool:
    """Return True if any asset in this job uses a memory-dependent IO manager."""
    asset_configs_by_name = {a.name: a for a in pipeline_config.assets}

    for asset_name in job_config.asset_selection:
        asset_cfg = asset_configs_by_name.get(asset_name)
        if asset_cfg is None:
            return True  # conservative fallback

        io_mgr_cfg = pipeline_config.io_managers.get(asset_cfg.io_manager)
        if io_mgr_cfg is None:
            return True  # conservative fallback

        # Resolve type
        raw_type = io_mgr_cfg.type or io_mgr_cfg.config.get("type")
        try:
            io_type = IOManagerType(raw_type) if raw_type else IOManagerType.MEMORY
        except ValueError:
            return True  # unrecognised type — be conservative

        if io_type in _IN_PROCESS_REQUIRED:
            return True

    return False


class JobBuilder(AbstractJobFactory):
    """Creates Dagster JobDefinitions from YAML configuration."""

    def build(
        self,
        job_config: JobConfig,
        assets: list[AssetsDefinition],
        pipeline_config: PipelineConfig,
    ) -> JobDefinition:
        """Build a Dagster JobDefinition from a JobConfig."""
        pipeline_name = pipeline_config.pipeline.name

        selection_keys = [
            AssetKey([pipeline_name, asset_name])
            for asset_name in job_config.asset_selection
        ]

        selection = AssetSelection.assets(*selection_keys)

        selection_keys_set = set(selection_keys)
        partitions_def = next(
            (
                spec.partitions_def
                for asset_def in assets
                for spec in asset_def.specs
                if spec.key in selection_keys_set and spec.partitions_def
            ),
            None,
        )

        tags = job_config.tags.copy()
        tags["pipeline"] = pipeline_name

        use_in_process = _requires_in_process(job_config, pipeline_config)
        executor = in_process_executor if use_in_process else multiprocess_executor

        job_def = define_asset_job(
            name=job_config.name,
            selection=selection,
            description=job_config.description or f"Job: {job_config.name}",
            tags=tags,
            partitions_def=partitions_def,
            executor_def=executor,
        )

        logger.info(
            "Built job '%s' selecting %d assets from pipeline '%s'",
            job_config.name,
            len(job_config.asset_selection),
            pipeline_name,
        )

        return job_def

    def build_all(
        self,
        pipeline_config: PipelineConfig,
        assets: list[AssetsDefinition] | None = None,
    ) -> list[JobDefinition]:
        """Build all jobs for a pipeline."""
        return [
            self.build(jc, assets or [], pipeline_config)
            for jc in pipeline_config.jobs
        ]
EOF

echo "Creating src/axon/builders/resources/__init__.py..."
cat << 'EOF' > src/axon/builders/resources/__init__.py
"""Axon resource builders — manages connections to databases, files, and email services."""
import logging

from dagster import ResourceDefinition

from axon.core.exceptions import UnknownTypeError
from axon.core.models import PipelineConfig, ResourceConfig, ResourceType
from .base import AbstractResourceFactory
from .database import (
    MySQLResourceBuilder,
    OracleResourceBuilder,
    PostgresResourceBuilder,
)
from .email import EmailResourceBuilder
from .file import FileResourceBuilder

__all__ = [
    "AbstractResourceFactory",
    "EmailResourceBuilder",
    "FileResourceBuilder",
    "MySQLResourceBuilder",
    "OracleResourceBuilder",
    "PostgresResourceBuilder",
    "ResourceBuilder",
]

logger = logging.getLogger("axon.builders.resources")


class ResourceBuilder:
    """Top-level dispatcher that builds Dagster resources by type."""

    _registry: dict[ResourceType, AbstractResourceFactory] = {
        ResourceType.ORACLE: OracleResourceBuilder(),
        ResourceType.POSTGRES: PostgresResourceBuilder(),
        ResourceType.MYSQL: MySQLResourceBuilder(),
        ResourceType.FILE: FileResourceBuilder(),
        ResourceType.EMAIL: EmailResourceBuilder(),
    }

    @classmethod
    def register(cls, resource_type: ResourceType, factory: AbstractResourceFactory) -> None:
        """Register a new resource factory for a given type."""
        cls._registry[resource_type] = factory
        logger.info("Registered resource factory for type: %s", resource_type.value)

    @classmethod
    def build(cls, config: ResourceConfig) -> ResourceDefinition:
        """Build a ResourceDefinition by dispatching to the correct factory."""
        factory = cls._registry.get(config.type)
        if not factory:
            supported = [t.value for t in cls._registry.keys()]
            raise UnknownTypeError(
                f"No factory for resource type '{config.type.value}'. "
                f"Supported: {supported}",
                context_dict={"type": config.type.value, "supported": supported},
            )
        return factory.build(config)

    @classmethod
    def build_all(cls, pipeline_config: PipelineConfig) -> dict[str, ResourceDefinition]:
        """Build all resources from a PipelineConfig."""
        result: dict[str, ResourceDefinition] = {}
        for dot_key, resource_config in pipeline_config.flat_resources.items():
            result[dot_key] = cls.build(resource_config)
            logger.info("Built resource: %s (type=%s)", dot_key, resource_config.type.value)
        return result
EOF

echo "Creating src/axon/builders/resources/base.py..."
cat << 'EOF' > src/axon/builders/resources/base.py
"""Abstract base class for all resource factories in Axon."""
from __future__ import annotations

from abc import ABC, abstractmethod

from dagster import ResourceDefinition
from axon.core.models import PipelineConfig, ResourceConfig


class AbstractResourceFactory(ABC):
    """Factory for Dagster ResourceDefinition objects."""

    RESOURCE_TYPE: str = ""

    @abstractmethod
    def build(self, config: ResourceConfig) -> ResourceDefinition:
        """Build a ResourceDefinition from a ResourceConfig."""

    def build_all(self, pipeline_config: PipelineConfig) -> list[ResourceDefinition]:
        """Build all resources for the pipeline."""
        return [self.build(rc) for rc in pipeline_config.flat_resources.values()]

    def get_resource_type(self) -> str:
        """Return the ResourceType this factory handles."""
        return self.RESOURCE_TYPE
EOF

echo "Creating src/axon/builders/resources/database.py..."
cat << 'EOF' > src/axon/builders/resources/database.py
"""Database resource builders — manages SQLAlchemy engine connections for various dialects."""
import logging
from typing import Optional

from dagster import ConfigurableResource, EnvVar, InitResourceContext, ResourceDefinition, StringSource
from pydantic import Field
from sqlalchemy import Engine

from axon.core.models import (
    MySQLResourceConfig,
    OracleResourceConfig,
    PostgresResourceConfig,
    ResourceConfig,
    ResourceType,
)
from axon.core.components.database import EngineFactory
from axon.builders.resources.base import AbstractResourceFactory

logger = logging.getLogger("axon.builders.resources.database")


class OracleClientResource(ConfigurableResource):
    """Dagster resource that manages an Oracle database connection."""

    host: str
    port: int = 1521
    service_name: Optional[str] = None
    sid: Optional[str] = None
    user: str
    password: StringSource = Field()
    pool_size: int = 5
    pool_timeout: int = 30

    def create_resource(self, context: InitResourceContext) -> Engine:
        """Create and return the Oracle database Engine."""
        config_dict = self.model_dump()
        if isinstance(self.password, EnvVar):
            config_dict["password"] = self.password.get_value()
        oracle_config = OracleResourceConfig(**config_dict)
        engine = EngineFactory.build(oracle_config)
        context.log.info("Oracle resource created.")
        return engine


class PostgresClientResource(ConfigurableResource):
    """Dagster resource that manages a PostgreSQL database connection."""

    host: str
    port: int = 5432
    database: str
    user: str
    password: StringSource = Field()
    schema: Optional[str] = None
    sslmode: Optional[str] = None
    pool_size: int = 5
    pool_timeout: int = 30

    def create_resource(self, context: InitResourceContext) -> Engine:
        """Create and return the PostgreSQL database Engine."""
        config_dict = self.model_dump()
        if isinstance(self.password, EnvVar):
            config_dict["password"] = self.password.get_value()
        pg_config = PostgresResourceConfig(**config_dict)
        engine = EngineFactory.build(pg_config)
        context.log.info("PostgreSQL resource created.")
        return engine


class MySQLClientResource(ConfigurableResource):
    """Dagster resource that manages a MySQL database connection."""

    host: str
    port: int = 3306
    database: str
    user: str
    password: StringSource = Field()
    charset: str = "utf8mb4"
    pool_size: int = 5
    pool_timeout: int = 30

    def create_resource(self, context: InitResourceContext) -> Engine:
        """Create and return the MySQL database Engine."""
        config_dict = self.model_dump()
        if isinstance(self.password, EnvVar):
            config_dict["password"] = self.password.get_value()
        mysql_config = MySQLResourceConfig(**config_dict)
        engine = EngineFactory.build(mysql_config)
        context.log.info("MySQL resource created.")
        return engine


class OracleResourceBuilder(AbstractResourceFactory):
    """Factory for Oracle ResourceDefinitions."""
    RESOURCE_TYPE = ResourceType.ORACLE

    def build(self, config: ResourceConfig) -> ResourceDefinition:
        """Build the OracleClientResource definition."""
        return OracleClientResource(**config.config)


class PostgresResourceBuilder(AbstractResourceFactory):
    """Factory for PostgreSQL ResourceDefinitions."""
    RESOURCE_TYPE = ResourceType.POSTGRES

    def build(self, config: ResourceConfig) -> ResourceDefinition:
        """Build the PostgresClientResource definition."""
        return PostgresClientResource(**config.config)


class MySQLResourceBuilder(AbstractResourceFactory):
    """Factory for MySQL ResourceDefinitions."""
    RESOURCE_TYPE = ResourceType.MYSQL

    def build(self, config: ResourceConfig) -> ResourceDefinition:
        """Build the MySQLClientResource definition."""
        return MySQLClientResource(**config.config)
EOF

echo "Creating src/axon/builders/resources/email.py..."
cat << 'EOF' > src/axon/builders/resources/email.py
"""Email resource builder — manages SMTP configuration for alert dispatching."""
import logging
from typing import Any, Optional

from dagster import ConfigurableResource, EnvVar, InitResourceContext, ResourceDefinition, StringSource
from pydantic import Field

from axon.core.models import ResourceConfig, ResourceType
from axon.builders.resources.base import AbstractResourceFactory

logger = logging.getLogger("axon.builders.resources.email")


class EmailClientResource(ConfigurableResource):
    """Dagster resource describing email SMTP configuration."""

    smtp_host: str
    smtp_port: int = 587
    sender: str
    recipients: list[str]
    use_tls: bool = True
    password: Optional[StringSource] = Field()

    def create_resource(self, context: InitResourceContext) -> dict[str, Any]:
        """Create and return the email resource configuration dict."""
        context.log.info("Email resource created.")
        config_dict = self.model_dump()
        if self.password and isinstance(self.password, EnvVar):
            config_dict["password"] = self.password.get_value()
        return config_dict


class EmailResourceBuilder(AbstractResourceFactory):
    """Factory for Email ResourceDefinitions."""
    RESOURCE_TYPE = ResourceType.EMAIL

    def build(self, config: ResourceConfig) -> ResourceDefinition:
        """Build the EmailClientResource definition."""
        return EmailClientResource(**config.config)
EOF

echo "Creating src/axon/builders/resources/file.py..."
cat << 'EOF' > src/axon/builders/resources/file.py
"""File resource builder — manages configuration for delimited, excel, and parquet file sources."""
import logging
from typing import Any

from dagster import ConfigurableResource, InitResourceContext, ResourceDefinition

from axon.core.models import ResourceConfig, ResourceType
from axon.builders.resources.base import AbstractResourceFactory

logger = logging.getLogger("axon.builders.resources.file")


class FileClientResource(ConfigurableResource):
    """Dagster resource describing a file data source/target.

    Wraps a FileResourceConfig so that FileReader/FileWriter can
    consume it downstream.
    """

    file_type: str  # delimited | excel | parquet

    def create_resource(self, context: InitResourceContext) -> dict[str, Any]:
        """Create and return the file resource configuration dict."""
        context.log.info(
            "File resource created: (%s)", self.file_type
        )
        return self.model_dump()


class FileResourceBuilder(AbstractResourceFactory):
    """Factory for File ResourceDefinitions."""
    RESOURCE_TYPE = ResourceType.FILE

    def build(self, config: ResourceConfig) -> ResourceDefinition:
        """Build the FileClientResource definition."""
        return FileClientResource(**config.config)
EOF

echo "Creating src/axon/builders/schedules/__init__.py..."
cat << 'EOF' > src/axon/builders/schedules/__init__.py
"""Axon schedule builders — generates Dagster schedules from YAML cron definitions."""
from .base import AbstractScheduleFactory
from .schedule_builder import ScheduleBuilder

__all__ = [
    "AbstractScheduleFactory",
    "ScheduleBuilder",
]
EOF

echo "Creating src/axon/builders/schedules/base.py..."
cat << 'EOF' > src/axon/builders/schedules/base.py
"""Abstract base class for all schedule factories in Axon."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Mapping

from dagster import JobDefinition, ScheduleDefinition
from axon.core.models import PipelineConfig, ScheduleConfig


class AbstractScheduleFactory(ABC):
    """Factory for Dagster ScheduleDefinition objects."""

    @abstractmethod
    def build(
        self,
        schedule_config: ScheduleConfig,
        job: JobDefinition,
    ) -> ScheduleDefinition:
        """Build a ScheduleDefinition from a schedule config and its target job."""

    def build_all_with_jobs(
        self,
        pipeline_config: PipelineConfig,
        jobs_by_name: Mapping[str, JobDefinition],
    ) -> list[ScheduleDefinition]:
        """Build all schedules for the pipeline, resolving job references."""
        schedules: list[ScheduleDefinition] = []
        for sched_cfg in pipeline_config.schedules:
            job = jobs_by_name.get(sched_cfg.job)
            if job:
                schedules.append(self.build(sched_cfg, job))
        return schedules
EOF

echo "Creating src/axon/builders/schedules/schedule_builder.py..."
cat << 'EOF' > src/axon/builders/schedules/schedule_builder.py
"""Schedule builder — generates Dagster schedules from YAML cron configurations."""
import logging

from dagster import (
    DefaultScheduleStatus,
    JobDefinition,
    ScheduleDefinition,
    build_schedule_from_partitioned_job,
)

from axon.core.models import PipelineConfig, ScheduleConfig
from axon.core.exceptions import ConfigurationError
from axon.builders.schedules.base import AbstractScheduleFactory

logger = logging.getLogger("axon.builders.schedules.schedule_builder")


def _parse_minute_of_hour(cron: str) -> int:
    """Extract the minute field from a cron expression."""
    minute_field = cron.split(" ")[0] if cron else "0"
    if minute_field.isdigit():
        return int(minute_field)
    logger.warning(
        "Cannot parse minute_of_hour from cron field '%s'; defaulting to 0. "
        "Verify the schedule tick time is correct.",
        minute_field,
    )
    return 0


class ScheduleBuilder(AbstractScheduleFactory):
    """Creates Dagster ScheduleDefinitions from YAML configuration."""

    def build(
        self,
        schedule_config: ScheduleConfig,
        job: JobDefinition,
    ) -> ScheduleDefinition:
        """Build a ScheduleDefinition from a ScheduleConfig and its target job."""
        default_status = (
            DefaultScheduleStatus.RUNNING
            if schedule_config.status == "active"
            else DefaultScheduleStatus.STOPPED
        )

        try:
            if job.partitions_def:
                minute = _parse_minute_of_hour(schedule_config.cron)
                cron_parts = schedule_config.cron.split(" ")
                hour = int(cron_parts[1]) if len(cron_parts) > 1 and cron_parts[1].isdigit() else 0
                
                schedule_def = build_schedule_from_partitioned_job(
                    job,
                    name=schedule_config.name,
                    description=f"Partitioned schedule for {job.name} (cron: {schedule_config.cron})",
                    default_status=default_status,
                    execution_timezone=schedule_config.execution_timezone,
                    minute_of_hour=minute,
                    hour_of_day=hour,
                )
            else:
                schedule_def = ScheduleDefinition(
                    name=schedule_config.name,
                    job=job,
                    cron_schedule=schedule_config.cron,
                    execution_timezone=schedule_config.execution_timezone,
                    default_status=default_status,
                )
        except Exception as exc:
            logger.exception("Failed to build schedule '%s' for job '%s'", schedule_config.name, job.name)
            raise ConfigurationError(
                f"Failed to build schedule '{schedule_config.name}' for job '{job.name}'",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc), "cron": schedule_config.cron}
            ) from exc

        logger.info(
            "Built schedule '%s' (cron=%s, tz=%s, status=%s) for job '%s'",
            schedule_config.name,
            schedule_config.cron,
            schedule_config.execution_timezone,
            schedule_config.status,
            job.name,
        )

        return schedule_def

    def build_all_with_jobs(
        self,
        pipeline_config: PipelineConfig,
        jobs_by_name: dict[str, JobDefinition],
    ) -> list[ScheduleDefinition]:
        """Build all schedules for a pipeline, resolving job references."""
        schedules: list[ScheduleDefinition] = []
        for sched_cfg in pipeline_config.schedules:
            if sched_cfg.status != "active":
                logger.info("Schedule '%s' is inactive, skipping", sched_cfg.name)
                continue
            job = jobs_by_name.get(sched_cfg.job)
            if job:
                schedules.append(self.build(sched_cfg, job))
            else:
                logger.warning(
                    "Schedule '%s' references unknown job '%s', skipping",
                    sched_cfg.name, sched_cfg.job,
                )
        return schedules
EOF

echo "Creating src/axon/builders/sensors/__init__.py..."
cat << 'EOF' > src/axon/builders/sensors/__init__.py
"""Axon sensor builders — generates Dagster sensors for various triggers."""
from .base import AbstractSensorFactory
from .sensor_builder import SensorBuilder

__all__ = [
    "AbstractSensorFactory",
    "SensorBuilder",
]
EOF

echo "Creating src/axon/builders/sensors/base.py..."
cat << 'EOF' > src/axon/builders/sensors/base.py
"""Abstract base class for all sensor factories in Axon."""
from __future__ import annotations

from abc import ABC, abstractmethod

from dagster import JobDefinition, SensorDefinition
from axon.core.models import PipelineConfig, SensorConfig


class AbstractSensorFactory(ABC):
    """Factory for Dagster SensorDefinition objects."""

    @abstractmethod
    def build(
        self,
        sensor_config: SensorConfig,
        job: JobDefinition,
    ) -> SensorDefinition:
        """Build a SensorDefinition from a sensor config and its target job."""

    def build_all_with_jobs(
        self,
        pipeline_config: PipelineConfig,
        jobs_by_name: dict[str, JobDefinition],
    ) -> list[SensorDefinition]:
        """Build all sensors for the pipeline, resolving job references."""
        sensors: list[SensorDefinition] = []
        for sensor_cfg in pipeline_config.sensors:
            job = jobs_by_name.get(sensor_cfg.job)
            if job:
                sensors.append(self.build(sensor_cfg, job))
        return sensors
EOF

echo "Creating src/axon/builders/sensors/sensor_builder.py..."
cat << 'EOF' > src/axon/builders/sensors/sensor_builder.py
"""Sensor builder — generates Dagster sensors for file and database triggers."""
import glob
import logging
import shutil
from typing import Any

from dagster import (
    DefaultSensorStatus,
    JobDefinition,
    RunRequest,
    SensorDefinition,
    SensorEvaluationContext,
    sensor,
)

from axon.core.models import (
    DBRowSensorConfig,
    FileSensorConfig,
    PipelineConfig,
    SensorConfig,
    SensorType,
)
from axon.core.exceptions import UnknownTypeError, DatabaseError
from axon.builders.sensors.base import AbstractSensorFactory

logger = logging.getLogger("axon.builders.sensors.sensor_builder")


class SensorBuilder(AbstractSensorFactory):
    """Creates Dagster SensorDefinitions from YAML SensorConfig."""

    def build(
        self,
        sensor_config: SensorConfig,
        job: JobDefinition,
    ) -> SensorDefinition:
        """Dispatch to the appropriate sensor builder based on type."""
        if sensor_config.type == SensorType.FILE_TRIGGER:
            return self._build_file_sensor(sensor_config, job)
        elif sensor_config.type == SensorType.DB_ROW_TRIGGER:
            return self._build_db_row_sensor(sensor_config, job)
        else:
            raise UnknownTypeError(
                f"Unknown sensor type: {sensor_config.type}",
                context_dict={"sensor_name": sensor_config.name},
            )

    def _build_file_sensor(
        self,
        sensor_config: SensorConfig,
        job: JobDefinition,
    ) -> SensorDefinition:
        """Build a sensor that monitors a filesystem path for matching files."""
        typed_config = FileSensorConfig(**sensor_config.config)
        sensor_name = sensor_config.name

        default_status = (
            DefaultSensorStatus.RUNNING
            if sensor_config.status == "active"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=sensor_name,
            job=job,
            minimum_interval_seconds=typed_config.interval_seconds,
            description=f"File trigger: {typed_config.target_path}/{typed_config.file_pattern}",
            default_status=default_status,
        )
        def file_sensor(
            context: SensorEvaluationContext,
            _config: FileSensorConfig = typed_config,
            _sensor_name: str = sensor_name,
        ) -> Any:
            """Check for files matching the pattern and trigger a run."""
            import os

            search_pattern = os.path.join(_config.target_path, _config.file_pattern)
            matching_files = glob.glob(search_pattern)

            if matching_files:
                import time
                timestamp = str(int(time.time()))
                
                context.log.info(
                    "Sensor '%s' found %d files matching '%s'",
                    _sensor_name, len(matching_files), search_pattern,
                )

                for file_path in matching_files:
                    process_path = file_path
                    if _config.move_after_detect:
                        process_path = os.path.join(
                            _config.move_after_detect, os.path.basename(file_path)
                        )
                        shutil.move(file_path, process_path)
                        context.log.info("Moved %s → %s", file_path, process_path)

                    yield RunRequest(
                        run_key=f"{_sensor_name}_{os.path.basename(file_path)}_{timestamp}",
                        tags={
                            "trigger": "file", 
                            "sensor": _sensor_name,
                            "sensor.file_path": process_path,
                        },
                    )
            else:
                context.log.debug(
                    "Sensor '%s' found no matching files", _sensor_name
                )

        return file_sensor

    def _build_db_row_sensor(
        self,
        sensor_config: SensorConfig,
        job: JobDefinition,
    ) -> SensorDefinition:
        """Build a sensor that polls a DB query and evaluates a trigger condition."""
        typed_config = DBRowSensorConfig(**sensor_config.config)
        sensor_name = sensor_config.name
        resource_key = typed_config.resource.replace(".", "_")

        default_status = (
            DefaultSensorStatus.RUNNING
            if sensor_config.status == "active"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=sensor_name,
            job=job,
            minimum_interval_seconds=typed_config.interval_seconds,
            required_resource_keys={resource_key},
            description=f"DB row trigger: {typed_config.poll_sql[:50]}...",
            default_status=default_status,
        )
        def db_row_sensor(
            context: SensorEvaluationContext,
            _config: DBRowSensorConfig = typed_config,
            _sensor_name: str = sensor_name,
            _resource_key: str = resource_key,
        ) -> Any:
            """Poll the query and trigger based on the configuration logic."""
            from sqlalchemy import text
            from sqlalchemy.exc import SQLAlchemyError

            engine = getattr(context.resources, _resource_key.replace(".", "_"))

            try:
                with engine.connect() as conn:
                    result = conn.execute(text(_config.poll_sql))
                    row = result.fetchone()
                    row_count = row[0] if row else 0
            except SQLAlchemyError as exc:
                context.log.exception("Sensor '%s' failed polling query.", _sensor_name)
                raise DatabaseError(
                    f"Sensor '{_sensor_name}' polling failed.", 
                    original_error=exc, 
                    context_dict={"sql_snippet": _config.poll_sql[:200]}
                ) from exc

            context.log.info(
                "Sensor '%s' polled: row_count=%d", _sensor_name, row_count
            )

            safe_globals = {"__builtins__": {}}
            safe_locals = {"row_count": row_count, "CNT": row_count}
            try:
                should_trigger = eval(  # noqa: S307 — restricted builtins
                    _config.trigger_when, safe_globals, safe_locals
                )
            except (NameError, TypeError, SyntaxError, ZeroDivisionError) as exc:
                context.log.error(
                    "Sensor '%s' trigger_when eval failed: %s", _sensor_name, exc
                )
                return

            if should_trigger:
                context.log.info(
                    "Sensor '%s' triggered: condition '%s' met with row_count=%d",
                    _sensor_name, _config.trigger_when, row_count,
                )
                yield RunRequest(
                    run_key=f"{_sensor_name}_{row_count}",
                    tags={"trigger": "db_row", "sensor": _sensor_name},
                )

        return db_row_sensor

    def build_all_with_jobs(
        self,
        pipeline_config: PipelineConfig,
        jobs_by_name: dict[str, JobDefinition],
    ) -> list[SensorDefinition]:
        """Build all sensors for a pipeline, resolving job references."""
        sensors: list[SensorDefinition] = []
        for sensor_cfg in pipeline_config.sensors:
            if sensor_cfg.status != "active":
                logger.info("Sensor '%s' is inactive, skipping", sensor_cfg.name)
                continue
            job = jobs_by_name.get(sensor_cfg.job)
            if job:
                sensors.append(self.build(sensor_cfg, job))
            else:
                logger.warning(
                    "Sensor '%s' references unknown job '%s', skipping",
                    sensor_cfg.name, sensor_cfg.job,
                )
        return sensors
EOF

echo "Creating src/axon/config.py..."
cat << 'EOF' > src/axon/config.py
"""Global configuration constants."""

DEFAULT_EXECUTION_TIMEZONE = "US/Eastern"

EOF

echo "Creating src/axon/core/__init__.py..."
cat << 'EOF' > src/axon/core/__init__.py
"""Axon core package — models, components, casting engine, alerts.

Provides the foundational building blocks:
  - models:      Pydantic config schemas (enums, resources, assets, jobs, etc.)
  - components:  Reusable I/O components (database, file, email)
  - config:      YAML config loader
  - casting:     Vectorised column-casting engine
  - alerts:      Observer-pattern alert system (email, run monitor)
  - exceptions:  Axon exception hierarchy
"""

from . import casting
from . import components
from . import config
from . import exceptions
from . import models

__all__ = [
    "casting",
    "components",
    "config",
    "exceptions",
    "models",
]

EOF

echo "Creating src/axon/core/casting/__init__.py..."
cat << 'EOF' > src/axon/core/casting/__init__.py
"""Axon column casting — type casters and casting engine."""

from .engine import ColumnCastingEngine

__all__ = [
    "ColumnCastingEngine",
]

EOF

echo "Creating src/axon/core/casting/casters.py..."
cat << 'EOF' > src/axon/core/casting/casters.py
"""Concrete column type-casters for the Axon casting engine.

Each caster converts a Polars Series to a target type using vectorised
Polars operations — no row-by-row Python loops.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

import polars as pl

from axon.core.exceptions import CastError
from axon.core.models import CastType, ColumnCastConfig


# ──────────────────────────────────────────────
# Abstract base
# ──────────────────────────────────────────────

class BaseCaster(ABC):
    """Abstract base for all column type-casters."""

    CAST_TYPE: CastType

    @abstractmethod
    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Apply the type cast strictly. Raise CastError on failure."""

    @abstractmethod
    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Best-effort cast — return type default for unparseable values."""

    def _get_null_series(self, series: pl.Series, dtype: pl.DataType) -> pl.Series:
        """Return a null-filled series of the given dtype, same length as input."""
        return pl.Series(series.name, [None] * len(series), dtype=dtype)


# ──────────────────────────────────────────────
# String
# ──────────────────────────────────────────────

class StringCaster(BaseCaster):
    """Cast any series to UTF-8 string."""

    CAST_TYPE = CastType.STRING

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Cast series to pl.Utf8."""
        return series.cast(pl.Utf8)

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Cast to string with null fill for failures."""
        return series.cast(pl.Utf8, strict=False).fill_null("")


# ──────────────────────────────────────────────
# Integer
# ──────────────────────────────────────────────

class IntegerCaster(BaseCaster):
    """Cast series to 64-bit integer."""

    CAST_TYPE = CastType.INTEGER

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Strict cast to pl.Int64."""
        try:
            return series.cast(pl.Int64)
        except Exception as exc:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot cast column '{series.name}' to integer",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type="integer",
                sample_value=sample,
                on_failure=config.on_failure.value,
            ) from exc

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Best-effort cast to Int64, filling failures with 0."""
        return series.cast(pl.Int64, strict=False).fill_null(0)


# ──────────────────────────────────────────────
# Float
# ──────────────────────────────────────────────

class FloatCaster(BaseCaster):
    """Cast series to 64-bit float."""

    CAST_TYPE = CastType.FLOAT

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Strict cast to pl.Float64."""
        try:
            return series.cast(pl.Float64)
        except Exception as exc:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot cast column '{series.name}' to float",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type="float",
                sample_value=sample,
                on_failure=config.on_failure.value,
            ) from exc

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Best-effort cast to Float64, filling failures with 0.0."""
        return series.cast(pl.Float64, strict=False).fill_null(0.0)


# ──────────────────────────────────────────────
# Decimal
# ──────────────────────────────────────────────

class DecimalCaster(BaseCaster):
    """Cast series to Polars Decimal with specified precision and scale."""

    CAST_TYPE = CastType.DECIMAL

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Strict cast to pl.Decimal(precision, scale)."""
        precision = config.precision or 18
        scale = config.scale or 4
        try:
            return series.cast(pl.Decimal(precision=precision, scale=scale))
        except Exception as exc:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot cast column '{series.name}' to decimal({precision},{scale})",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type=f"decimal({precision},{scale})",
                sample_value=sample,
                on_failure=config.on_failure.value,
            ) from exc

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Coerce via Float64 intermediate, filling failures with 0.0."""
        precision = config.precision or 18
        scale = config.scale or 4
        return (
            series
            .cast(pl.Float64, strict=False)
            .fill_null(0.0)
            .cast(pl.Decimal(precision=precision, scale=scale))
        )


# ──────────────────────────────────────────────
# Date
# ──────────────────────────────────────────────

class DateCaster(BaseCaster):
    """Cast string series to pl.Date using a format string."""

    CAST_TYPE = CastType.DATE

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Parse strings to dates using the configured format."""
        if series.dtype == pl.Date:
            return series
        try:
            return series.cast(pl.Utf8).str.to_date(format=config.format, strict=True)
        except Exception as exc:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot cast column '{series.name}' to date with format '{config.format}'",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type="date",
                sample_value=sample,
                on_failure=config.on_failure.value,
            ) from exc

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Parse dates with non-strict mode — failures become null."""
        if series.dtype == pl.Date:
            return series
        return series.cast(pl.Utf8).str.to_date(format=config.format, strict=False)


# ──────────────────────────────────────────────
# Timestamp
# ──────────────────────────────────────────────

class TimestampCaster(BaseCaster):
    """Cast string series to pl.Datetime, optionally with timezone."""

    CAST_TYPE = CastType.TIMESTAMP

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Parse strings to datetime using format, optionally localise."""
        if series.dtype == pl.Datetime or str(series.dtype).startswith("Datetime"):
            return series
        try:
            ts_series = series.cast(pl.Utf8).str.to_datetime(
                format=config.format, strict=True
            )
            if config.timezone:
                ts_series = ts_series.dt.replace_time_zone(config.timezone)
            return ts_series
        except Exception as exc:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot cast column '{series.name}' to timestamp "
                f"with format '{config.format}'",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type="timestamp",
                sample_value=sample,
                on_failure=config.on_failure.value,
            ) from exc

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Parse timestamps with non-strict mode — failures become null."""
        if series.dtype == pl.Datetime or str(series.dtype).startswith("Datetime"):
            return series
        ts_series = series.cast(pl.Utf8).str.to_datetime(
            format=config.format, strict=False
        )
        if config.timezone:
            ts_series = ts_series.dt.replace_time_zone(config.timezone)
        return ts_series


# ──────────────────────────────────────────────
# Boolean
# ──────────────────────────────────────────────

class BooleanCaster(BaseCaster):
    """Map string values to boolean using configurable true/false value lists."""

    CAST_TYPE = CastType.BOOLEAN

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Map true_values → True, false_values → False.

        Raises CastError if any values fall outside both lists (strict mode).
        """
        true_upper = [v.upper() for v in config.true_values]
        false_upper = [v.upper() for v in config.false_values]

        str_col = series.cast(pl.Utf8).str.to_uppercase()
        # Evaluate expression via a temporary DataFrame to get a Series
        temp_df = pl.DataFrame({"_val": str_col})
        result_series = temp_df.select(
            pl.when(pl.col("_val").is_in(true_upper))
            .then(True)
            .when(pl.col("_val").is_in(false_upper))
            .then(False)
            .otherwise(None)
            .alias(series.name)
        )[series.name]

        original_nulls = series.null_count()
        if result_series.null_count() > original_nulls:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot cast column '{series.name}' to boolean: "
                f"found values not in true_values or false_values",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type="boolean",
                sample_value=sample,
                on_failure=config.on_failure.value,
            )

        return result_series

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Map values to boolean — unknowns become null."""
        true_upper = [v.upper() for v in config.true_values]
        false_upper = [v.upper() for v in config.false_values]

        str_col = series.cast(pl.Utf8).str.to_uppercase()
        temp_df = pl.DataFrame({"_val": str_col})
        return temp_df.select(
            pl.when(pl.col("_val").is_in(true_upper))
            .then(True)
            .when(pl.col("_val").is_in(false_upper))
            .then(False)
            .otherwise(None)
            .alias(series.name)
        )[series.name]


# ──────────────────────────────────────────────
# JSON
# ──────────────────────────────────────────────

class JsonCaster(BaseCaster):
    """Parse string column as JSON struct using Polars str.json_decode()."""

    CAST_TYPE = CastType.JSON

    def cast(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Parse each value as JSON. Returns a Struct series."""
        try:
            return series.cast(pl.Utf8).str.json_decode()
        except Exception as exc:
            sample = str(series[0]) if len(series) > 0 else ""
            raise CastError(
                f"Cannot parse column '{series.name}' as JSON",
                column_name=series.name,
                from_type=str(series.dtype),
                to_type="json",
                sample_value=sample,
                on_failure=config.on_failure.value,
            ) from exc

    def coerce(self, series: pl.Series, config: ColumnCastConfig) -> pl.Series:
        """Attempt JSON parse; return null strings on failure."""
        try:
            return series.cast(pl.Utf8).str.json_decode()
        except Exception:
            return self._get_null_series(series, pl.Utf8)

EOF

echo "Creating src/axon/core/casting/engine.py..."
cat << 'EOF' > src/axon/core/casting/engine.py
"""Column casting engine — orchestrates per-column type casts and renames.

ColumnCastingEngine applies a list of ColumnCastConfig transformations
to a Polars DataFrame, producing a transformed DataFrame and a list
of CastReport summaries.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import polars as pl

from axon.core.casting.casters import (
    BaseCaster,
    BooleanCaster,
    DateCaster,
    DecimalCaster,
    FloatCaster,
    IntegerCaster,
    JsonCaster,
    StringCaster,
    TimestampCaster,
)
from axon.core.exceptions import CastError
from axon.core.models import CastType, ColumnCastConfig, OnFailure

logger = logging.getLogger("axon.casting.engine")

# Map each CastType to its target Polars dtype for null-series construction.
# Used by OnFailure.NULL to produce a correctly-typed null column when a
# cast fails entirely.
_CAST_TYPE_TO_POLARS_DTYPE: dict[CastType, pl.DataType] = {
    CastType.STRING: pl.Utf8,
    CastType.INTEGER: pl.Int64,
    CastType.FLOAT: pl.Float64,
    CastType.DECIMAL: pl.Float64,  # closest non-parameterized dtype
    CastType.DATE: pl.Date,
    CastType.TIMESTAMP: pl.Datetime,
    CastType.BOOLEAN: pl.Boolean,
    CastType.JSON: pl.Utf8,
}


@dataclass
class CastReport:
    """Summary of casting results for one column."""

    column_original_name: str
    column_output_name: str
    from_dtype: str
    to_dtype: str
    total_rows: int
    null_count_before: int
    null_count_after: int
    cast_failures: int
    on_failure_action: str


class ColumnCastingEngine:
    """Applies column casts and renames to a Polars DataFrame.

    Maintains a registry of CastType → BaseCaster instances.
    """

    _caster_registry: dict[CastType, BaseCaster] = {
        CastType.STRING: StringCaster(),
        CastType.INTEGER: IntegerCaster(),
        CastType.FLOAT: FloatCaster(),
        CastType.DECIMAL: DecimalCaster(),
        CastType.DATE: DateCaster(),
        CastType.TIMESTAMP: TimestampCaster(),
        CastType.BOOLEAN: BooleanCaster(),
        CastType.JSON: JsonCaster(),
    }

    def apply(
        self,
        df: pl.DataFrame,
        columns: list[ColumnCastConfig],
    ) -> tuple[pl.DataFrame, list[CastReport]]:
        """Apply all column casts and renames to the DataFrame.

        Returns the transformed DataFrame and a list of CastReports.
        Processes each ColumnCastConfig in order.
        """
        reports: list[CastReport] = []
        result_df = df

        for config in columns:
            # Step 1 — Check column exists
            if config.name not in result_df.columns:
                raise CastError(
                    f"Column '{config.name}' not found in DataFrame. "
                    f"Available: {result_df.columns}",
                    column_name=config.name,
                    from_type="N/A",
                    to_type=config.to.value,
                    on_failure=config.on_failure.value,
                )

            # Step 2 — Extract series
            series = result_df[config.name]
            null_count_before = series.null_count()
            from_dtype = str(series.dtype)

            # Step 3 — Get the caster
            caster = self._caster_registry.get(config.to)
            if caster is None:
                raise CastError(
                    f"No caster registered for type '{config.to.value}'",
                    column_name=config.name,
                    to_type=config.to.value,
                )

            # Step 4 — Apply cast based on on_failure mode

            if config.on_failure == OnFailure.ERROR:
                series = caster.cast(series, config)
            elif config.on_failure == OnFailure.NULL:
                try:
                    series = caster.cast(series, config)
                except CastError:
                    # Write nulls typed to the target dtype, not the source dtype
                    target_dtype = _CAST_TYPE_TO_POLARS_DTYPE.get(config.to, series.dtype)
                    series = caster._get_null_series(series, target_dtype)
            elif config.on_failure == OnFailure.COERCE:
                series = caster.coerce(series, config)

            # Step 5 — Rename
            output_name = config.as_ if config.as_ else config.name
            series = series.alias(output_name)

            # Step 6 — Record CastReport
            null_count_after = series.null_count()
            cast_failures = max(0, null_count_after - null_count_before)

            reports.append(CastReport(
                column_original_name=config.name,
                column_output_name=output_name,
                from_dtype=from_dtype,
                to_dtype=str(series.dtype),
                total_rows=len(series),
                null_count_before=null_count_before,
                null_count_after=null_count_after,
                cast_failures=cast_failures,
                on_failure_action=config.on_failure.value,
            ))

            # Step 7 — Replace column in DataFrame
            if output_name != config.name:
                result_df = result_df.drop(config.name).with_columns(series)
            else:
                result_df = result_df.with_columns(series)

            logger.debug(
                "Cast '%s' → '%s': %s → %s (failures=%d)",
                config.name, output_name, from_dtype, series.dtype, cast_failures,
            )

        return result_df, reports

EOF

echo "Creating src/axon/core/components/__init__.py..."
cat << 'EOF' > src/axon/core/components/__init__.py
"""Axon core components."""

from . import database
from . import email
from . import file

__all__ = ["database", "email", "file"]



EOF

echo "Creating src/axon/core/components/database/__init__.py..."
cat << 'EOF' > src/axon/core/components/database/__init__.py
"""Database components — engine factory, data reader, data writer."""

from .engine import EngineFactory
from .reader import DataReader
from .writer import DataWriter

__all__ = ["EngineFactory", "DataReader", "DataWriter"]

EOF

echo "Creating src/axon/core/components/database/engine.py..."
cat << 'EOF' > src/axon/core/components/database/engine.py
"""Engine factory — build and verify SQLAlchemy engines for any supported database."""

from __future__ import annotations

import logging
import re
from typing import Any

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.pool import QueuePool

from axon.core.models import (
    DatabaseResourceConfig,
    MySQLResourceConfig,
    OracleResourceConfig,
    PostgresResourceConfig,
)
from axon.core.exceptions import ConfigurationError

logger = logging.getLogger("axon.components.db.engine")


class EngineFactory:
    """Build SQLAlchemy engines for any supported database type."""

    @staticmethod
    def build(config: DatabaseResourceConfig) -> Engine:
        """Dispatch to the correct builder based on config type."""
        if isinstance(config, OracleResourceConfig):
            return _build_oracle_engine(config)
        if isinstance(config, PostgresResourceConfig):
            return _build_postgres_engine(config)
        if isinstance(config, MySQLResourceConfig):
            return _build_mysql_engine(config)
        raise ConfigurationError(
            f"Unsupported database config type: {type(config).__name__}",
            context_dict={"type": type(config).__name__},
        )


# ── Per-dialect builders ───────────────────────────────────


def _build_oracle_engine(config: OracleResourceConfig) -> Engine:
    """Build a SQLAlchemy Engine for Oracle using oracledb."""
    import oracledb  # noqa: F401 — needed for oracle+oracledb:// dialect

    connect_args: dict[str, Any] = {}
    if config.sid:
        connection_url = f"oracle+oracledb://{config.user}:{config.password}@/"
        connect_args["dsn"] = oracledb.makedsn(config.host, config.port, sid=config.sid)
    else:
        connection_url = (
            f"oracle+oracledb://{config.user}:{config.password}"
            f"@{config.host}:{config.port}"
            f"/?service_name={config.service_name}"
        )

    engine = create_engine(
        connection_url,
        connect_args=connect_args,
        poolclass=QueuePool,
        pool_size=config.pool_size,
        pool_timeout=config.pool_timeout,
        pool_pre_ping=True,
        echo=False,
    )

    _verify_connection(engine, "Oracle", config, ping_sql="SELECT 1 FROM DUAL")
    return engine


def _build_postgres_engine(config: PostgresResourceConfig) -> Engine:
    """Build a SQLAlchemy Engine for PostgreSQL using psycopg2."""
    connection_url = (
        f"postgresql+psycopg2://{config.user}:{config.password}"
        f"@{config.host}:{config.port}/{config.database}"
    )

    connect_args: dict[str, Any] = {}
    if config.sslmode:
        connect_args["sslmode"] = config.sslmode
    if config.schema_name:
        connect_args["options"] = f"-c search_path={config.schema_name}"

    engine = create_engine(
        connection_url,
        connect_args=connect_args,
        poolclass=QueuePool,
        pool_size=config.pool_size,
        pool_timeout=config.pool_timeout,
        pool_pre_ping=True,
        echo=False,
    )

    _verify_connection(engine, "PostgreSQL", config)
    return engine


def _build_mysql_engine(config: MySQLResourceConfig) -> Engine:
    """Build a SQLAlchemy Engine for MySQL using PyMySQL."""
    connection_url = (
        f"mysql+pymysql://{config.user}:{config.password}"
        f"@{config.host}:{config.port}/{config.database}"
        f"?charset={config.charset}"
    )

    engine = create_engine(
        connection_url,
        poolclass=QueuePool,
        pool_size=config.pool_size,
        pool_timeout=config.pool_timeout,
        pool_pre_ping=True,
        echo=False,
    )

    _verify_connection(engine, "MySQL", config)
    return engine


# ── Connection verification ────────────────────────────────


def _verify_connection(
    engine: Engine,
    db_type: str,
    config: DatabaseResourceConfig,
    ping_sql: str = "SELECT 1",
) -> None:
    """Verify that the engine can connect, log the result."""
    try:
        with engine.connect() as conn:
            conn.execute(text(ping_sql))
        logger.info(
            "Connected to %s: %s@%s:%s",
            db_type, config.user, config.host, config.port,
        )
    except Exception as exc:
        raise ConfigurationError(
            f"Failed to connect to {db_type}: {config.user}@{config.host}:{config.port}",
            context_dict={
                "host": config.host,
                "port": config.port,
                "user": config.user,
                "error_type": type(exc).__name__,
                "error_message": str(exc),
            },
        ) from exc

EOF

echo "Creating src/axon/core/components/database/reader.py..."
cat << 'EOF' > src/axon/core/components/database/reader.py
"""DataReader — fetch SQL results into Polars DataFrames."""

from __future__ import annotations

import hashlib
import logging

import polars as pl
from sqlalchemy import Engine, text
from sqlalchemy.exc import SQLAlchemyError
from axon.core.exceptions import DatabaseError
from axon.core.utils.logger import get_console_logger

logger = logging.getLogger("axon.components.db.reader")
console = get_console_logger("axon.components.db.reader")


class DataReader:
    """Read SQL results into a Polars DataFrame via any SQLAlchemy engine."""

    def __init__(self, engine: Engine, batch_size: int = 1000) -> None:
        """Initialize DataReader mapping to a database engine."""
        self.engine = engine
        self.batch_size = batch_size

    def read(self, sql: str) -> pl.DataFrame:
        """Execute SQL and return the full result as a Polars DataFrame."""
        msg = f"Executing SQL:\n{sql}"
        console.info(msg)
        with self.engine.connect() as conn:
            try:
                result = conn.execute(text(sql))
            except SQLAlchemyError as exc:
                logger.exception("Database execution error during read.")
                query_fingerprint = hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
                raise DatabaseError(
                    "Failed to execute read_sql query",
                    original_error=exc,
                    context_dict={
                        "query_fingerprint": query_fingerprint,
                        "query_length": len(sql),
                    },
                ) from exc

            columns = list(result.keys())
            all_rows: list[list] = []

            while True:
                rows = result.fetchmany(self.batch_size)
                if not rows:
                    break
                all_rows.extend([list(row) for row in rows])

        if not all_rows:
            return pl.DataFrame(schema={col: pl.Utf8 for col in columns})

        # Build a single DataFrame from all rows so Polars infers the schema
        # across the full result set — avoids per-batch type mismatches that
        # cause ComputeError ("could not append value … infer_schema_length").
        df = pl.DataFrame(
            all_rows,
            schema=columns,
            orient="row",
            infer_schema_length=len(all_rows),
        )
        logger.info("Fetched %d rows", len(df))
        return df

EOF

echo "Creating src/axon/core/components/database/writer.py..."
cat << 'EOF' > src/axon/core/components/database/writer.py
"""DataWriter — write Polars DataFrames to SQL databases with dialect-aware upsert."""

from __future__ import annotations

import hashlib
import logging
import polars as pl
import re
from sqlalchemy import text, Table, Column, MetaData
from sqlalchemy.engine import Engine, Connection
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql import insert
from axon.core.models import LoadStrategy
from axon.core.exceptions import ConfigurationError, DatabaseError
from axon.core.utils.logger import get_console_logger

console = get_console_logger("axon.components.db.writer")


from axon.core.utils.helpers import is_privilege_error


class DataWriter:
    """Write a Polars DataFrame to any SQL database via SQLAlchemy."""

    def __init__(self, engine: Engine, batch_size: int = 500) -> None:
        """Initialize DataWriter with database connection details and settings."""
        self.engine = engine
        self.batch_size = batch_size
        self._SAFE_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
        self._SAFE_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

    def _validate_table_name(self, name: str) -> None:
        """Validate table name against safe regex pattern to prevent SQL injection."""
        if not self._SAFE_TABLE_RE.match(name):
            raise ConfigurationError(
                f"Unsafe table name: {name!r}",
                context_dict={"table": name},
            )

    def write(
        self,
        df: pl.DataFrame | pl.LazyFrame | None,
        target_table: str | None,
        load_strategy: LoadStrategy,
        upsert_keys: list[str],
        pre_load_sql: str | None,
        post_load_sql: str | None,
    ) -> dict[str, int]:
        """Write DataFrame to table. Returns a dict of affected rowcounts."""
        if target_table:
            self._validate_table_name(target_table)
        
        if df is not None:
            for col in df.columns:
                if not self._SAFE_COLUMN_RE.match(col):
                    raise ValueError(f"Unsafe column name: {col!r}")

        dialect = self.engine.dialect.name
        counts = {
            "df_rows": len(df) if df is not None else 0,
            "pre_load_sql": 0,
            "post_load_sql": 0,
        }

        with self.engine.connect() as conn:
            if pre_load_sql:
                counts["pre_load_sql"] = self._execute_sql_statement(
                    conn,
                    pre_load_sql,
                    "pre_load_sql",
                )

            if df is not None:
                if load_strategy == LoadStrategy.REPLACE:
                    truncate_sql = f"TRUNCATE TABLE {target_table}" if dialect != "mysql" else f"TRUNCATE {target_table}"
                    try:
                        conn.execute(text(truncate_sql))
                        conn.commit()
                    except SQLAlchemyError as exc:
                        if is_privilege_error(exc):
                            console.warning(
                                "Insufficient privileges to TRUNCATE table %s — skipping truncation. "
                                "To clear the table manually before loading, use the 'pre_load_sql' "
                                "option in your pipeline config (e.g. pre_load_sql: \"DELETE FROM %s\"). "
                                "Original error: %s",
                                target_table,
                                target_table,
                                exc,
                            )
                        else:
                            console.error("Failed to truncate table %s: %s", target_table, exc)
                            raise DatabaseError(
                                f"Truncate failed on table {target_table}",
                                original_error=exc,
                                context_dict={"sql": truncate_sql},
                            ) from exc
                    self._insert_batches(conn, df, target_table)
                elif load_strategy == LoadStrategy.APPEND:
                    self._insert_batches(conn, df, target_table)
                elif load_strategy == LoadStrategy.UPSERT:
                    self._upsert_batches(conn, df, target_table, upsert_keys, dialect)
            else:
                console.info("No data (None) to write to %s; skipping load strategy execution.", target_table)

            if post_load_sql:
                counts["post_load_sql"] = self._execute_sql_statement(
                    conn,
                    post_load_sql,
                    "post_load_sql",
                )

        return counts

    # ── Execute Statement ──────────────────────────────────

    def _execute_sql_statement(
        self,
        conn: Connection,
        sql: str,
        query_type: str,
    ) -> int:
        """Execute a single SQL statement, logging to the appropriate streams."""
        msg = f"Executing {query_type} query:\n{sql}"
        console.info(msg)
            
        try:
            res = conn.execute(text(sql))
            conn.commit()
            affected = max(0, res.rowcount)
        except SQLAlchemyError as exc:
            console.error(f"Failed to execute {query_type}: %s", exc)
            query_fingerprint = hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
            raise DatabaseError(
                f"{query_type} execution failed",
                original_error=exc,
                context_dict={
                    "query_fingerprint": query_fingerprint,
                    "query_length": len(sql),
                },
            ) from exc
            
        console.info(f"Executed {query_type} query (affected {affected} rows)")
        return affected

    # ── Insert ─────────────────────────────────────────────

    def _insert_batches(
        self, conn: Connection, df: pl.DataFrame, target_table: str
    ) -> None:
        """INSERT rows in batches using SQLAlchemy Core."""
        columns = df.columns
        
        # Handle schema mapping for Table construct
        schema = None
        t_name = target_table
        if "." in target_table:
            schema, t_name = target_table.split(".", 1)
        
        # Build a dynamic SQLAlchemy Table mapping for the insert
        metadata = MetaData()
        # We only need the column names for the insert construct to work, 
        # actual types don't matter for the bind generation here.
        table = Table(
            t_name, 
            metadata, 
            *(Column(col) for col in columns),
            schema=schema
        )
        stmt = insert(table)
        
        total_rows = len(df)
        try:
            for i in range(0, total_rows, self.batch_size):
                # Slicing DataFrame is zero-copy in Polars
                batch_df = df.slice(i, self.batch_size)
                batch_rows = batch_df.to_dicts() # Convert only this batch to Python objects
                conn.execute(stmt, batch_rows)
                conn.commit()
        except SQLAlchemyError as exc:
            console.error("Batched insert execution failed for table %s: %s", target_table, exc)
            raise DatabaseError(
                f"Batched insert failed on table {target_table}", 
                original_error=exc, 
            ) from exc

        console.info("Inserted %d rows into %s", total_rows, target_table)

    # ── Upsert dispatcher ─────────────────────────────────

    def _upsert_batches(
        self,
        conn: Connection,
        df: pl.DataFrame,
        target_table: str,
        upsert_keys: list[str],
        dialect: str,
    ) -> None:
        """Dispatch to dialect-specific upsert implementation."""
        if dialect == "oracle":
            self._merge_oracle(conn, df, target_table, upsert_keys)
        elif dialect == "postgresql":
            self._upsert_postgres(conn, df, target_table, upsert_keys)
        elif dialect == "mysql":
            self._upsert_mysql(conn, df, target_table, upsert_keys)
        else:
            raise ConfigurationError(
                f"Upsert not supported for dialect: {dialect}",
                context_dict={"dialect": dialect},
            )

    # ── Dialect-specific upsert ────────────────────────────

    def _merge_oracle(
        self, conn: Connection, df: pl.DataFrame, table: str, keys: list[str]
    ) -> None:
        """Oracle MERGE INTO ... USING (SELECT ... FROM DUAL)."""
        columns = df.columns
        non_key = [c for c in columns if c not in keys]

        match_cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        update_set = ", ".join(f"t.{c} = s.{c}" for c in non_key)
        insert_cols = ", ".join(columns)
        insert_vals = ", ".join(f"s.{c}" for c in columns)
        source_sel = ", ".join(f":{c} AS {c}" for c in columns)

        merge_sql = f"""
            MERGE INTO {table} t
            USING (SELECT {source_sel} FROM DUAL) s
            ON ({match_cond})
            WHEN MATCHED THEN UPDATE SET {update_set}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
        self._exec_batched(conn, merge_sql, df)
        console.info("Merged (Oracle) %d rows into %s", len(df), table)

    def _upsert_postgres(
        self, conn: Connection, df: pl.DataFrame, table: str, keys: list[str]
    ) -> None:
        """PostgreSQL INSERT ... ON CONFLICT (...) DO UPDATE."""
        columns = df.columns
        non_key = [c for c in columns if c not in keys]

        col_list = ", ".join(columns)
        placeholders = ", ".join(f":{c}" for c in columns)
        conflict_cols = ", ".join(keys)
        update_set = ", ".join(f"{c} = EXCLUDED.{c}" for c in non_key)

        upsert_sql = f"""
            INSERT INTO {table} ({col_list}) VALUES ({placeholders})
            ON CONFLICT ({conflict_cols}) DO UPDATE SET {update_set}
        """
        self._exec_batched(conn, upsert_sql, df)
        console.info("Upserted (PostgreSQL) %d rows into %s", len(df), table)

    def _upsert_mysql(
        self, conn: Connection, df: pl.DataFrame, table: str, keys: list[str]
    ) -> None:
        """MySQL INSERT ... ON DUPLICATE KEY UPDATE."""
        columns = df.columns
        non_key = [c for c in columns if c not in keys]

        col_list = ", ".join(columns)
        placeholders = ", ".join(f":{c}" for c in columns)
        update_set = ", ".join(f"{c} = VALUES({c})" for c in non_key)

        upsert_sql = f"""
            INSERT INTO {table} ({col_list}) VALUES ({placeholders})
            ON DUPLICATE KEY UPDATE {update_set}
        """
        self._exec_batched(conn, upsert_sql, df)
        console.info("Upserted (MySQL) %d rows into %s", len(df), table)

    # ── Batch helper ───────────────────────────────────────

    def _exec_batched(self, conn: Connection, sql: str, df: pl.DataFrame) -> None:
        """Execute a parameterised SQL statement in batches."""
        total_rows = len(df)
        try:
            for i in range(0, total_rows, self.batch_size):
                batch_df = df.slice(i, self.batch_size)
                batch_rows = batch_df.to_dicts()
                conn.execute(text(sql), batch_rows)
                conn.commit()
        except SQLAlchemyError as exc:
            console.error("Batched SQL execution failed: %s", exc)
            raise DatabaseError(
                "Batched database execution failed", 
                original_error=exc, 
                context_dict={"sql_snippet": sql[:200]}
            ) from exc

EOF

echo "Creating src/axon/core/components/email/__init__.py..."
cat << 'EOF' > src/axon/core/components/email/__init__.py
"""Email components — reusable SMTP email sender."""

from .sender import EmailSender

__all__ = ["EmailSender"]

EOF

echo "Creating src/axon/core/components/email/sender.py..."
cat << 'EOF' > src/axon/core/components/email/sender.py
"""EmailSender — reusable SMTP email dispatch."""

from __future__ import annotations

import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

from axon.core.models.resources import EmailResourceConfig
from axon.core.exceptions import AxonError

logger = logging.getLogger("axon.components.email.sender")


class EmailSender:
    """Send emails via SMTP using an EmailResourceConfig."""

    def __init__(self, config: EmailResourceConfig) -> None:
        """Initialize EmailSender with the matching SMTP configuration."""
        self.config = config

    def send(
        self,
        subject: str,
        body: str,
        body_type: str = "html",
        recipients: list[str] | None = None,
    ) -> None:
        """Send an email.

        Args:
            subject: Email subject line.
            body: Email body content.
            body_type: MIME type — 'html' or 'plain'.
            recipients: Override config recipients for this message.
        """
        cfg = self.config
        to_addrs = recipients or cfg.recipients

        msg = MIMEMultipart()
        msg["From"] = cfg.sender
        msg["To"] = ", ".join(to_addrs)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, body_type))

        try:
            with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port) as server:
                if cfg.use_tls:
                    server.starttls()
                if cfg.password:
                    server.login(cfg.sender, str(cfg.password))
                server.sendmail(cfg.sender, to_addrs, msg.as_string())
            logger.info("Email sent to %d recipient(s): %s", len(to_addrs), subject)
        except (smtplib.SMTPException, OSError) as exc:
            logger.debug("Failed to send email to %d recipient(s): %s", len(to_addrs), subject)
            logger.exception("Failed to send email: %s", subject)
            raise AxonError(
                "Failed to send email via SMTP",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc), "recipient_count": len(to_addrs)},
            ) from exc

EOF

echo "Creating src/axon/core/components/file/__init__.py..."
cat << 'EOF' > src/axon/core/components/file/__init__.py
"""File components — read/write delimited, Excel, and Parquet files via Polars."""

from .reader import FileReader
from .writer import FileWriter

__all__ = ["FileReader", "FileWriter"]

EOF

echo "Creating src/axon/core/components/file/reader.py..."
cat << 'EOF' > src/axon/core/components/file/reader.py
"""FileReader — read delimited, Excel, and Parquet files into Polars DataFrames."""

from __future__ import annotations

import logging
from pathlib import Path

import polars as pl

from axon.core.models.resources import FileResourceConfig
from axon.core.models.assets import MaterializeConfig
from axon.core.models.enums import FileType
from axon.core.exceptions import ConfigurationError, AxonError

from axon.core.utils.logger import get_console_logger

console = get_console_logger("axon.components.file.reader")


class FileReader:
    """Read files into Polars DataFrames based on FileResourceConfig."""

    def __init__(self, config: FileResourceConfig, materialize_config: MaterializeConfig) -> None:
        """Initialize FileReader with the target file configuration and materialization directives."""
        self.config = config
        self.materialize_config = materialize_config

    def read(self, file_path: str | None = None) -> pl.DataFrame:
        """Read the configured file and return a Polars DataFrame.

        Args:
            file_path: Override the config file_path.
        """
        path = Path(file_path or self.materialize_config.file_path)
        if not path.exists():
            raise ConfigurationError(
                f"File not found: {path}",
                context_dict={"file_path": str(path)},
            )

        file_type = self.config.file_type
        console.info("Reading %s file: %s", file_type.value, path)

        if file_type == FileType.DELIMITED:
            return self._read_delimited(path)
        elif file_type == FileType.EXCEL:
            return self._read_excel(path)
        elif file_type == FileType.PARQUET:
            return self._read_parquet(path)
        else:
            raise ConfigurationError(
                f"Unsupported file type: {file_type}",
                context_dict={"file_type": file_type.value},
            )

    def _read_delimited(self, path: Path) -> pl.DataFrame:
        """Read a delimited text file (CSV, TSV, pipe-delimited, etc.)."""
        mat = self.materialize_config
        has_header = mat.header_rows > 0

        try:
            df = pl.read_csv(
                path,
                separator=mat.delimiter,
                has_header=has_header,
                skip_rows=mat.skip_rows + (mat.header_rows - 1 if mat.header_rows > 1 else 0),
                encoding=mat.encoding,
                quote_char=mat.text_enclosure if mat.text_enclosure else None,
                eol_char=mat.row_separator if len(mat.row_separator) == 1 else "\n",
                null_values=mat.null_values,
                infer_schema_length=10000,
            )
        except (OSError, pl.exceptions.PolarsError) as exc:
            console.error("Failed to read delimited file %s: %s", path, exc)
            raise AxonError(
                f"Failed to read delimited file: {path}",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)},
            ) from exc

        # Trim footer rows
        if mat.footer_rows > 0:
            df = df.head(len(df) - mat.footer_rows)

        # Override column names if explicitly provided
        if mat.file_columns:
            df.columns = mat.file_columns[: len(df.columns)]

        console.info("Read %d rows, %d columns from delimited file", len(df), len(df.columns))
        return df

    def _read_excel(self, path: Path) -> pl.DataFrame:
        """Read an Excel workbook sheet."""
        mat = self.materialize_config
        sheet = mat.sheet_name if mat.sheet_name else mat.sheet_index

        try:
            df = pl.read_excel(
                path,
                sheet_name=sheet,
                has_header=mat.header_rows > 0,
            )
        except (OSError, pl.exceptions.PolarsError) as exc:
            console.error("Failed to read Excel file %s: %s", path, exc)
            raise AxonError(
                f"Failed to read Excel file: {path}",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)},
            ) from exc

        # Trim footer rows
        if mat.footer_rows > 0:
            df = df.head(len(df) - mat.footer_rows)

        # Skip leading rows (after header)
        if mat.skip_rows > 0:
            df = df.slice(mat.skip_rows)

        # Override column names
        if mat.file_columns:
            df.columns = mat.file_columns[: len(df.columns)]

        console.info("Read %d rows, %d columns from Excel sheet '%s'", len(df), len(df.columns), sheet)
        return df

    def _read_parquet(self, path: Path) -> pl.DataFrame:
        """Read a Parquet file."""
        mat = self.materialize_config

        kwargs = {}
        if mat.file_columns:
            kwargs["columns"] = mat.file_columns

        try:
            df = pl.read_parquet(path, **kwargs)
        except (OSError, pl.exceptions.PolarsError) as exc:
            console.error("Failed to read Parquet file %s: %s", path, exc)
            raise AxonError(
                f"Failed to read Parquet file: {path}",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)},
            ) from exc

        console.info("Read %d rows, %d columns from Parquet file", len(df), len(df.columns))
        return df

EOF

echo "Creating src/axon/core/components/file/writer.py..."
cat << 'EOF' > src/axon/core/components/file/writer.py
"""FileWriter — write Polars DataFrames to delimited, Excel, and Parquet files."""

from __future__ import annotations

import logging
from pathlib import Path

import polars as pl

from axon.core.models.resources import FileResourceConfig
from axon.core.models.assets import MaterializeConfig
from axon.core.models.enums import FileType
from axon.core.exceptions import ConfigurationError, AxonError

from axon.core.utils.logger import get_console_logger

console = get_console_logger("axon.components.file.writer")


class FileWriter:
    """Write Polars DataFrames to files based on FileResourceConfig."""

    def __init__(self, config: FileResourceConfig, materialize_config: MaterializeConfig) -> None:
        """Initialize FileWriter with the target file configuration and materialization directives."""
        self.config = config
        self.materialize_config = materialize_config

    def write(self, df: pl.DataFrame, file_path: str | None = None) -> int:
        """Write a DataFrame to disk.

        Args:
            df: Polars DataFrame to write.
            file_path: Override the config file_path.

        Returns:
            Number of rows written.
        """
        path = Path(file_path or self.materialize_config.file_path)
        path.parent.mkdir(parents=True, exist_ok=True)

        file_type = self.config.file_type
        console.info("Writing %d rows as %s to: %s", len(df), file_type.value, path)

        if file_type == FileType.DELIMITED:
            self._write_delimited(df, path)
        elif file_type == FileType.EXCEL:
            self._write_excel(df, path)
        elif file_type == FileType.PARQUET:
            self._write_parquet(df, path)
        else:
            raise ConfigurationError(
                f"Unsupported file type: {file_type}",
                context_dict={"file_type": file_type.value},
            )

        console.info("Wrote %d rows to %s", len(df), path)
        return len(df)

    def _write_delimited(self, df: pl.DataFrame, path: Path) -> None:
        """Write a delimited text file."""
        mat = self.materialize_config
        try:
            df.write_csv(
                path,
                separator=mat.delimiter,
                include_header=mat.header_rows > 0,
                quote_char=mat.text_enclosure,
                line_terminator=mat.row_separator,
                null_value="",
            )
        except (OSError, pl.exceptions.ComputeError) as exc:
            console.error("Failed to write delimited file %s: %s", path, exc)
            raise AxonError(
                f"Failed to write delimited file: {path}",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)},
            ) from exc

    def _write_excel(self, df: pl.DataFrame, path: Path) -> None:
        """Write an Excel workbook."""
        mat = self.materialize_config
        sheet = mat.sheet_name or "Sheet1"
        try:
            df.write_excel(
                path,
                worksheet=sheet,
                include_header=mat.header_rows > 0,
            )
        except (OSError, pl.exceptions.ComputeError) as exc:
            console.error("Failed to write Excel file %s: %s", path, exc)
            raise AxonError(
                f"Failed to write Excel file: {path}",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)},
            ) from exc

    def _write_parquet(self, df: pl.DataFrame, path: Path) -> None:
        """Write a Parquet file."""
        try:
            df.write_parquet(path, compression="snappy")
        except (OSError, pl.exceptions.ComputeError) as exc:
            console.error("Failed to write Parquet file %s: %s", path, exc)
            raise AxonError(
                f"Failed to write Parquet file: {path}",
                context_dict={"error_type": type(exc).__name__, "original_error": str(exc)},
            ) from exc

EOF

echo "Creating src/axon/core/config/__init__.py..."
cat << 'EOF' > src/axon/core/config/__init__.py
"""Axon configuration models and YAML loader."""

from .loader import ConfigLoader

__all__ = [
    "ConfigLoader",
]
EOF

echo "Creating src/axon/core/config/loader.py..."
cat << 'EOF' > src/axon/core/config/loader.py
"""YAML configuration loader for the Axon framework.

ConfigLoader reads pipeline YAML files, substitutes environment variables,
flattens nested structures, validates via Pydantic, and performs
cross-reference checks to ensure internal consistency.
"""

from __future__ import annotations

import logging
import os
import re
from pathlib import Path
from typing import Any, Optional

import yaml
from pydantic import ValidationError

from axon.core.models import (
    IOManagerConfig,
    PipelineConfig,
    ResourceConfig,
    SharedConfig,
)
from axon.core.exceptions import ConfigurationError, MissingEnvVarError

logger = logging.getLogger("axon.config.loader")

_ENV_VAR_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)}")


class ConfigLoader:
    """Load and validate pipeline YAML files into PipelineConfig objects."""

    @classmethod
    def load_shared(cls, shared_dir: Path) -> SharedConfig:
        """Load all YAML files from the shared directory into a single SharedConfig."""
        if not shared_dir.exists():
            return SharedConfig()

        yaml_files = sorted(shared_dir.rglob("*.yaml"))
        merged_data: dict[str, Any] = {
            "resources": {},
            "io_managers": {},
            "alerts": {},
            "error_policy": None,
        }

        for yaml_file in yaml_files:
            raw_text = cls._read_file(yaml_file)
            substituted_text = cls._substitute_env_vars(raw_text, str(yaml_file))
            data = cls._parse_yaml(substituted_text, str(yaml_file))

            cls._flatten_resources(data)
            cls._flatten_io_managers(data)

            if "resources" in data:
                for cat, items in data["resources"].items():
                    if cat not in merged_data["resources"]:
                        merged_data["resources"][cat] = {}
                    merged_data["resources"][cat].update(items)

            if "io_managers" in data:
                merged_data["io_managers"].update(data["io_managers"])

            if "alerts" in data and isinstance(data["alerts"], dict):
                if not merged_data["alerts"]:
                    merged_data["alerts"] = {}
                current_channels = merged_data["alerts"].get("channels", [])
                new_channels = data["alerts"].get("channels", [])
                merged_data["alerts"]["channels"] = current_channels + new_channels

            if "error_policy" in data:
                merged_data["error_policy"] = data["error_policy"]

            if "run_monitor" in data:
                merged_data["run_monitor"] = data["run_monitor"]

            if "storage_cleanup" in data:
                merged_data["storage_cleanup"] = data["storage_cleanup"]

        return SharedConfig(**merged_data)

    @classmethod
    def load_all(cls, pipelines_dir: Path) -> list[PipelineConfig]:
        """Load all pipelines, merging shared configuration into each."""
        if not pipelines_dir.exists():
            raise ConfigurationError(
                f"Pipelines directory does not exist: {pipelines_dir}",
                context_dict={"path": str(pipelines_dir)},
            )
        
        # 1. Load shared config
        shared_dir = pipelines_dir / "shared"
        shared_config = cls.load_shared(shared_dir)
        logger.info("Loaded shared configuration from %s", shared_dir)

        all_yaml_files = sorted(pipelines_dir.rglob("*.yaml"))
        pipeline_files = [
            f for f in all_yaml_files
            if "shared" not in f.parts
        ]

        if not pipeline_files:
            logger.warning("No pipeline YAML files found in %s", pipelines_dir)
            return []

        configs: list[PipelineConfig] = []
        for yaml_file in pipeline_files:
            config = cls.load(yaml_file, shared_config)
            configs.append(config)

        logger.info(
            "Loaded %d pipeline(s): %s",
            len(configs),
            [c.pipeline.name for c in configs],
        )
        return configs

    @classmethod
    def load(cls, yaml_path: Path, shared_config: Optional[SharedConfig] = None) -> PipelineConfig:
        """Load a single pipeline YAML and merge with shared config."""
        raw_text = cls._read_file(yaml_path)
        substituted_text = cls._substitute_env_vars(raw_text, str(yaml_path))
        raw_dict = cls._parse_yaml(substituted_text, str(yaml_path))
        
        cls._flatten_resources(raw_dict)
        cls._flatten_io_managers(raw_dict)

        # Merge shared config into raw_dict BEFORE validation
        if shared_config:
            cls._merge_shared_into_dict(raw_dict, shared_config)

        pipeline_config = cls._build_pipeline_config(raw_dict, str(yaml_path))
        cls._cross_reference_validate(pipeline_config, str(yaml_path))
        logger.info("Loaded pipeline '%s' from %s", pipeline_config.pipeline.name, yaml_path)
        return pipeline_config

    @classmethod
    def _merge_shared_into_dict(cls, pipeline_dict: dict[str, Any], shared: SharedConfig):
        """Merge shared configuration into the pipeline dictionary.

        Pipeline definitions take precedence over shared definitions.
        """
        if "resources" not in pipeline_dict:
            pipeline_dict["resources"] = {}

        for category, items in shared.resources.items():
            if category not in pipeline_dict["resources"]:
                pipeline_dict["resources"][category] = {}
            for name, res_config in items.items():
                if name not in pipeline_dict["resources"][category]:
                    pipeline_dict["resources"][category][name] = res_config.model_dump()

        if "io_managers" not in pipeline_dict:
            pipeline_dict["io_managers"] = {}
        for name, io_config in shared.io_managers.items():
            if name not in pipeline_dict["io_managers"]:
                pipeline_dict["io_managers"][name] = io_config.model_dump()

        if "alerts" not in pipeline_dict:
            pipeline_dict["alerts"] = {}
        if "channels" not in pipeline_dict["alerts"]:
            pipeline_dict["alerts"]["channels"] = []
        shared_channels = [c.model_dump() for c in shared.alerts.channels]
        pipeline_dict["alerts"]["channels"].extend(shared_channels)

        if "error_policy" not in pipeline_dict and shared.error_policy:
            pipeline_dict["error_policy"] = shared.error_policy.model_dump()

        if "run_monitor" not in pipeline_dict and shared.run_monitor:
            pipeline_dict["run_monitor"] = shared.run_monitor.model_dump()

        if "storage_cleanup" not in pipeline_dict and shared.storage_cleanup:
            pipeline_dict["storage_cleanup"] = shared.storage_cleanup.model_dump()


    # ── Private helpers ──────────────────────────────────────

    @classmethod
    def _read_file(cls, yaml_path: Path) -> str:
        """Read the raw text content of a YAML file."""
        try:
            return yaml_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ConfigurationError(
                f"Cannot read YAML file: {yaml_path}",
                context_dict={"path": str(yaml_path), "error": str(exc)},
            ) from exc

    @classmethod
    def _substitute_env_vars(cls, text: str, yaml_path: str) -> str:
        """Replace all ``${VARIABLE_NAME}`` placeholders with env values."""
        def _replace(match: re.Match[str]) -> str:
            """Replace a matched environment variable placeholder with its runtime value."""
            var_name = match.group(1)
            value = os.environ.get(var_name)
            if value is None:
                raise MissingEnvVarError(var_name, yaml_path)
            return value

        return _ENV_VAR_PATTERN.sub(_replace, text)

    @classmethod
    def _process_dagster_env_vars(cls, data: Any) -> Any:
        """Recursively convert {"env": "VAR_NAME"} dicts to dagster.EnvVar objects."""
        if isinstance(data, dict):
            # Check for exactly {"env": "VAR_NAME"}
            if len(data) == 1 and "env" in data and isinstance(data["env"], str):
                from dagster import EnvVar
                return EnvVar(data["env"])
            
            # Recurse
            return {k: cls._process_dagster_env_vars(v) for k, v in data.items()}
        
        if isinstance(data, list):
            return [cls._process_dagster_env_vars(item) for item in data]
        
        return data

    @classmethod
    def _parse_yaml(cls, text: str, yaml_path: str) -> dict[str, Any]:
        """Parse YAML text into a dictionary."""
        try:
            data = yaml.safe_load(text)
        except yaml.YAMLError as exc:
            raise ConfigurationError(
                f"YAML parse error in {yaml_path}: {exc}",
                context_dict={"path": yaml_path},
            ) from exc
        if not isinstance(data, dict):
            raise ConfigurationError(
                f"YAML root must be a mapping, got {type(data).__name__}",
                context_dict={"path": yaml_path},
            )
        
        # Post-process for dagster.EnvVar({"env": "VAR"}) syntax
        data = cls._process_dagster_env_vars(data)
        
        return data

    @classmethod
    def _flatten_resources(cls, data: dict[str, Any]) -> None:
        """Flatten nested resource dict into dot-notation ResourceConfig dicts.

        Transforms::

            resources:
              database:
                db_droid:
                  type: oracle
                  config: {...}

        Into::

            resources:
              database:
                db_droid: ResourceConfig(name="db_droid", ...)
        """
        raw_resources = data.get("resources")
        if not raw_resources or not isinstance(raw_resources, dict):
            data["resources"] = {}
            return

        flat: dict[str, dict[str, Any]] = {}

        for category, items in raw_resources.items():
            if not isinstance(items, dict):
                continue
            flat[category] = {}
            for name, res_dict in items.items():
                if not isinstance(res_dict, dict):
                    raise ConfigurationError(
                        f"Resource '{category}.{name}' must be a mapping, got {type(res_dict).__name__}",
                        context_dict={"category": category, "resource": name},
                    )
                flat[category][name] = {**res_dict, "name": name}

        data["resources"] = flat

    @classmethod
    def _flatten_io_managers(cls, data: dict[str, Any]) -> None:
        """Inject the key name into each IOManagerConfig as 'name'."""
        raw_ios = data.get("io_managers")
        if not raw_ios or not isinstance(raw_ios, dict):
            data["io_managers"] = {}
            return

        for name, io_dict in raw_ios.items():
            if isinstance(io_dict, dict):
                io_dict["name"] = name

    @classmethod
    def _build_pipeline_config(cls, data: dict[str, Any], yaml_path: str) -> PipelineConfig:
        """Validate the processed dict through Pydantic."""
        try:
            return PipelineConfig(**data)
        except ValidationError as exc:
            raise ConfigurationError(
                f"Validation error in {yaml_path}: {exc}",
                context_dict={"path": yaml_path, "errors": str(exc.errors())},
            ) from exc

    @classmethod
    def _cross_reference_validate(cls, config: PipelineConfig, yaml_path: str) -> None:
        """Verify all internal references are consistent.

        Checks:
        - Asset resource references exist in flat_resources.
        - Asset io_manager references exist in io_managers.
        - Asset depends_on references exist among asset names.
        - Job asset_selection names exist among asset names.
        - Schedule job references exist among job names.
        - Sensor job references exist among job names.
        """
        flat_resources = config.flat_resources
        io_manager_names = set(config.io_managers.keys())
        asset_names = {a.name for a in config.assets}
        job_names = {j.name for j in config.jobs}

        for asset_cfg in config.assets:
            # Check resources
            for res_ref in asset_cfg.resources:
                if res_ref not in flat_resources:
                    raise ConfigurationError(
                        f"Asset '{asset_cfg.name}' references unknown resource "
                        f"'{res_ref}'. Available: {list(flat_resources.keys())}",
                        context_dict={"path": yaml_path, "asset": asset_cfg.name},
                    )
            # Check io_manager
            if asset_cfg.io_manager and asset_cfg.io_manager not in io_manager_names:
                raise ConfigurationError(
                    f"Asset '{asset_cfg.name}' references unknown IO manager "
                    f"'{asset_cfg.io_manager}'. Available: {list(io_manager_names)}",
                    context_dict={"path": yaml_path, "asset": asset_cfg.name},
                )
            # Check depends_on
            for dep in asset_cfg.depends_on:
                if dep not in asset_names:
                    raise ConfigurationError(
                        f"Asset '{asset_cfg.name}' depends on unknown asset "
                        f"'{dep}'. Available: {list(asset_names)}",
                        context_dict={"path": yaml_path, "asset": asset_cfg.name},
                    )

        for job_cfg in config.jobs:
            for sel in job_cfg.asset_selection:
                if sel not in asset_names:
                    raise ConfigurationError(
                        f"Job '{job_cfg.name}' selects unknown asset "
                        f"'{sel}'. Available: {list(asset_names)}",
                        context_dict={"path": yaml_path, "job": job_cfg.name},
                    )

        for sched_cfg in config.schedules:
            if sched_cfg.job not in job_names:
                raise ConfigurationError(
                    f"Schedule '{sched_cfg.name}' references unknown job "
                    f"'{sched_cfg.job}'. Available: {list(job_names)}",
                    context_dict={"path": yaml_path, "schedule": sched_cfg.name},
                )

        for sensor_cfg in config.sensors:
            if sensor_cfg.job not in job_names:
                raise ConfigurationError(
                    f"Sensor '{sensor_cfg.name}' references unknown job "
                    f"'{sensor_cfg.job}'. Available: {list(job_names)}",
                    context_dict={"path": yaml_path, "sensor": sensor_cfg.name},
                )

EOF

echo "Creating src/axon/core/exceptions/__init__.py..."
cat << 'EOF' > src/axon/core/exceptions/__init__.py
"""Axon Exception Hierarchy."""

from .base import AxonError, UnknownTypeError
from .casting import CastError, CoerceError
from .config import ConfigurationError, MissingEnvVarError, PipelineNotFoundError
from .database import DatabaseError

__all__ = [
    "CastError",
    "CoerceError",
    "ConfigurationError",
    "AxonError",
    "DatabaseError",
    "MissingEnvVarError",
    "PipelineNotFoundError",
    "UnknownTypeError",
]
EOF

echo "Creating src/axon/core/exceptions/base.py..."
cat << 'EOF' > src/axon/core/exceptions/base.py
"""Base exception types for the Axon framework."""
from typing import Any

class AxonError(Exception):
    """Base exception for all Axon errors."""

    def __init__(self, message: str, context_dict: dict[str, Any] | None = None) -> None:
        """Initialize the base Axon error with an optional context dictionary."""
        self.message = message
        self.context_dict = context_dict or {}
        super().__init__(self.message)

    def __str__(self) -> str:
        """Return a string representation of the error, including context if available."""
        if self.context_dict:
            ctx = ", ".join(f"{k}={v}" for k, v in self.context_dict.items())
            return f"{self.message} [{ctx}]"
        return self.message

class UnknownTypeError(AxonError):
    """Raised when an unsupported resource, cast, or factory type is requested."""

    def __init__(self, message: str, context_dict: dict[str, Any] | None = None) -> None:
        """Initialize UnknownTypeError."""
        super().__init__(message, context_dict)
EOF

echo "Creating src/axon/core/exceptions/casting.py..."
cat << 'EOF' > src/axon/core/exceptions/casting.py
"""Casting-related exceptions for the Axon framework."""
from typing import Any
from .base import AxonError

class CastError(AxonError):
    """Raised when a column type-cast operation fails."""

    def __init__(
        self,
        message: str = "Column cast failed",
        *,
        column_name: str = "",
        from_type: str = "",
        to_type: str = "",
        sample_value: str = "",
        on_failure: str = "",
        context_dict: dict[str, Any] | None = None,
    ) -> None:
        """Initialize CastError with detailed column and type information."""
        ctx = dict(context_dict) if context_dict else {}
        ctx.update({
            "column_name": column_name,
            "from_type": from_type,
            "to_type": to_type,
            "sample_value": sample_value,
            "on_failure": on_failure,
        })
        super().__init__(message, ctx)
        self.column_name = column_name
        self.from_type = from_type
        self.to_type = to_type
        self.sample_value = sample_value
        self.on_failure = on_failure

class CoerceError(CastError):
    """Raised when coerce mode also fails to convert a value."""

    def __init__(
        self,
        message: str = "Coerce fallback also failed",
        *,
        column_name: str = "",
        from_type: str = "",
        to_type: str = "",
        sample_value: str = "",
        context_dict: dict[str, Any] | None = None,
    ) -> None:
        """Initialize CoerceError by calling CastError with fixed 'coerce' on_failure."""
        super().__init__(
            message=message,
            column_name=column_name,
            from_type=from_type,
            to_type=to_type,
            sample_value=sample_value,
            on_failure="coerce",
            context_dict=context_dict,
        )
EOF

echo "Creating src/axon/core/exceptions/config.py..."
cat << 'EOF' > src/axon/core/exceptions/config.py
"""Configuration-related exceptions for the Axon framework."""
from typing import Any
from .base import AxonError

class ConfigurationError(AxonError):
    """Raised when a YAML configuration is invalid or incomplete."""

    def __init__(self, message: str, context_dict: dict[str, Any] | None = None) -> None:
        """Initialize ConfigurationError."""
        super().__init__(message, context_dict)

class MissingEnvVarError(ConfigurationError):
    """Raised when a ${VAR} placeholder references an undefined environment variable."""

    def __init__(self, var_name: str, yaml_path: str = "") -> None:
        """Initialize MissingEnvVarError with variable name and optional YAML path."""
        super().__init__(
            f"Environment variable '{var_name}' is not set",
            context_dict={"var_name": var_name, "yaml_path": yaml_path},
        )
        self.var_name = var_name

class PipelineNotFoundError(AxonError):
    """Raised when a pipeline name is not found in the registry."""

    def __init__(self, pipeline_name: str) -> None:
        """Initialize PipelineNotFoundError."""
        super().__init__(
            f"Pipeline '{pipeline_name}' not found in registry",
            context_dict={"pipeline_name": pipeline_name},
        )
EOF

echo "Creating src/axon/core/exceptions/database.py..."
cat << 'EOF' > src/axon/core/exceptions/database.py
"""Database-related exceptions for the Axon framework."""
from typing import Any
from .base import AxonError

class DatabaseError(AxonError):
    """Raised when a database query execution fails."""

    def __init__(self, message: str, original_error: Exception, context_dict: dict[str, Any] | None = None) -> None:
        """Initialize DatabaseError with original exception and context."""
        ctx = dict(context_dict) if context_dict else {}
        ctx["original_error"] = str(original_error)
        super().__init__(message, ctx)
EOF

echo "Creating src/axon/core/models/__init__.py..."
cat << 'EOF' > src/axon/core/models/__init__.py
"""Axon configuration models — re-exports from sub-modules.

All imports of the form ``from axon.core.models import X``
continue to work unchanged.
"""

from .enums import (
    AlertTrigger,
    CastType,
    FileType,
    IOManagerType,
    LoadStrategy,
    OnFailure,
    ResourceType,
    ScheduleType,
    SensorType,
)
from .resources import (
    DatabaseResourceConfig,
    EmailResourceConfig,
    FileResourceConfig,
    MySQLResourceConfig,
    OracleResourceConfig,
    PostgresResourceConfig,
    ResourceConfig,
)
from .assets import (
    AssetConfig,
    ColumnCastConfig,
    IOManagerConfig,
    MaterializeConfig,
    PartitionConfig,
)
from .error_policy import ErrorPolicyConfig
from .jobs import JobConfig
from .schedules import ScheduleConfig
from .sensors import (
    DBRowSensorConfig,
    FileSensorConfig,
    SensorConfig,
)
from .alerts import (
    AlertChannelConfig,
    AlertConfig,
    ErrorPolicyNotifyConfig,
    FullErrorPolicyConfig,
    RunMonitorConfig,
)
from .pipeline import (
    PipelineConfig,
    PipelineMetadata,
    SharedConfig,
)

__all__ = [
    # Enums
    "AlertTrigger",
    "CastType",
    "FileType",
    "IOManagerType",
    "LoadStrategy",
    "OnFailure",
    "ResourceType",
    "ScheduleType",
    "SensorType",
    # Resources
    "DatabaseResourceConfig",
    "EmailResourceConfig",
    "FileResourceConfig",
    "MySQLResourceConfig",
    "OracleResourceConfig",
    "PostgresResourceConfig",
    "ResourceConfig",
    # Assets
    "AssetConfig",
    "ColumnCastConfig",
    "IOManagerConfig",
    "MaterializeConfig",
    "PartitionConfig",
    # Error Policy
    "ErrorPolicyConfig",
    # Jobs
    "JobConfig",
    # Schedules
    "ScheduleConfig",
    # Sensors
    "DBRowSensorConfig",
    "FileSensorConfig",
    "SensorConfig",
    # Alerts
    "AlertChannelConfig",
    "AlertConfig",
    "ErrorPolicyNotifyConfig",
    "FullErrorPolicyConfig",
    "RunMonitorConfig",
    # Pipeline
    "PipelineConfig",
    "PipelineMetadata",
    "SharedConfig",
]

EOF

echo "Creating src/axon/core/models/alerts.py..."
cat << 'EOF' > src/axon/core/models/alerts.py
"""Alert, error policy, and run monitor configuration models."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field

from axon.core.models.enums import AlertTrigger
from axon.core.models.error_policy import ErrorPolicyConfig


class AlertChannelConfig(BaseModel):
    """Configuration for a single alert notification channel."""

    type: str
    resource: str
    notify_on: list[AlertTrigger]
    template: str = ""


class AlertConfig(BaseModel):
    """Top-level alert configuration with multiple channels."""

    channels: list[AlertChannelConfig] = []


class ErrorPolicyNotifyConfig(BaseModel):
    """Notification targets for error policy events."""

    notify: list[str] = []


class FullErrorPolicyConfig(BaseModel):
    """Complete error policy section from YAML."""

    sla_seconds: int = 10800
    default_retry: ErrorPolicyConfig = Field(default_factory=ErrorPolicyConfig)
    on_failure: Optional[ErrorPolicyNotifyConfig] = None
    on_success: Optional[ErrorPolicyNotifyConfig] = None
    on_retry: Optional[ErrorPolicyNotifyConfig] = None


class RunMonitorConfig(BaseModel):
    """Configuration for the global run monitor sensor."""

    name: str = "axon_run_monitor"
    status: str = "active"
    interval_seconds: int = 60

EOF

echo "Creating src/axon/core/models/assets.py..."
cat << 'EOF' > src/axon/core/models/assets.py
"""Asset, column casting, and materialization configuration models."""

from __future__ import annotations

from typing import Any, Literal, Optional, Union

from pydantic import BaseModel, Field, model_validator

from axon.core.models.enums import (
    CastType,
    LoadStrategy,
    OnFailure,
)


class ColumnCastConfig(BaseModel):
    """Per-column type-cast and rename specification."""

    name: str
    as_: Optional[str] = Field(None, alias="as")
    to: CastType
    format: Optional[str] = None
    timezone: Optional[str] = None
    precision: Optional[int] = None
    scale: Optional[int] = None
    true_values: list[str] = []
    false_values: list[str] = []
    on_failure: OnFailure = OnFailure.ERROR

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def _validate_type_specific_fields(self) -> "ColumnCastConfig":
        """Enforce format for DATE/TIMESTAMP, precision for DECIMAL, and value lists for BOOLEAN."""
        if self.to in (CastType.DATE, CastType.TIMESTAMP) and not self.format:
            raise ValueError(f"'format' is required when casting to {self.to.value}")
        if self.to == CastType.BOOLEAN:
            if not self.true_values or not self.false_values:
                raise ValueError(
                    "'true_values' and 'false_values' are required when casting to boolean"
                )
        return self


class MaterializeConfig(BaseModel):
    """Defines how an asset reads or writes data."""

    read_sql: Optional[str] = None
    execute_sql: Optional[str] = None
    execute_shell: Optional[str] = None
    module: Optional[str] = None
    function: Optional[str] = None
    batch_size: int = 1000
    target_table: Optional[str] = None
    load_strategy: LoadStrategy = LoadStrategy.APPEND
    upsert_keys: list[str] = []
    pre_load_sql: Optional[str] = None
    post_load_sql: Optional[str] = None
    
    # File-specific configurations migrated from Resource
    file_path: Optional[str] = Field(None, description="Path to the file or directory")
    delimiter: str = ","
    header_rows: int = Field(1, description="Number of header rows (0 = no header)")
    footer_rows: int = Field(0, description="Number of trailing rows to skip")
    text_enclosure: str = Field('"', description="Quote character for text fields")
    row_separator: str = Field("\n", description="Row/line separator")
    encoding: str = "utf-8"
    skip_rows: int = Field(0, description="Rows to skip from the top before header")
    sheet_name: Optional[str] = Field(None, description="Sheet name (Excel only)")
    sheet_index: int = Field(0, description="Sheet index if sheet_name is not set")
    file_columns: list[str] = Field(
        default_factory=list,
        description="Explicit column names (overrides header detection)",
        alias="columns"
    )
    null_values: list[str] = Field(
        default_factory=lambda: ["", "NULL", "null", "NA", "N/A"],
        description="Strings treated as null",
    )


class PartitionConfig(BaseModel):
    """Configuration for partitioned asset execution."""

    type: Literal["daily", "hourly", "static", "monthly"]
    start_date: Optional[str] = None
    values: Optional[list[str]] = None
    timezone: str = "US/Eastern"
    fmt: str = "%Y-%m-%d"


class AssetConfig(BaseModel):
    """Configuration for a single Dagster asset."""

    name: str
    description: str = ""
    compute_kind: str = "sql"
    resources: list[str] = []
    io_manager: Optional[str] = None
    depends_on: list[str] = []
    materialize: MaterializeConfig = Field(default_factory=MaterializeConfig)
    columns: list[ColumnCastConfig] = []
    partitions: Optional[PartitionConfig] = None


class IOManagerConfig(BaseModel):
    """Configuration for an IO manager that bridges two assets."""

    name: str
    type: Optional[str] = None
    resource: Optional[str] = None
    config: dict[str, Any] = {}

EOF

echo "Creating src/axon/core/models/enums.py..."
cat << 'EOF' > src/axon/core/models/enums.py
"""Enums used across Axon configuration models."""

from enum import Enum


class CastType(str, Enum):
    """Supported column type-cast targets."""

    STRING = "string"
    INTEGER = "integer"
    FLOAT = "float"
    DECIMAL = "decimal"
    DATE = "date"
    TIMESTAMP = "timestamp"
    BOOLEAN = "boolean"
    JSON = "json"


class OnFailure(str, Enum):
    """Behaviour when a column cast fails."""

    ERROR = "error"
    NULL = "null"
    COERCE = "coerce"


class LoadStrategy(str, Enum):
    """How data is written to a target table."""

    REPLACE = "replace"
    APPEND = "append"
    UPSERT = "upsert"


class SensorType(str, Enum):
    """Supported sensor trigger types."""

    FILE_TRIGGER = "file_trigger"
    DB_ROW_TRIGGER = "db_row_trigger"


class ScheduleType(str, Enum):
    """Supported schedule types."""

    CRON = "cron"


class ResourceType(str, Enum):
    """Supported resource backend types."""

    ORACLE = "oracle"
    POSTGRES = "postgres"
    MYSQL = "mysql"
    FILE = "file"
    EMAIL = "email"


class AlertTrigger(str, Enum):
    """Events that can fire an alert."""

    FAILURE = "FAILURE"
    SUCCESS = "SUCCESS"
    RETRY = "RETRY"
    SLA_MISS = "SLA_MISS"


class FileType(str, Enum):
    """Supported file formats for the file resource."""

    DELIMITED = "delimited"
    EXCEL = "excel"
    PARQUET = "parquet"


class IOManagerType(str, Enum):
    """Supported IO manager storage strategies."""

    MEMORY = "memory"
    PARQUET = "parquet"
    HYBRID = "hybrid"

EOF

echo "Creating src/axon/core/models/error_policy.py..."
cat << 'EOF' > src/axon/core/models/error_policy.py
"""Error policy configuration models."""

from __future__ import annotations

from pydantic import BaseModel


class ErrorPolicyConfig(BaseModel):
    """Retry policy for jobs."""

    max_retries: int = 3
    backoff_seconds: int = 60
    retry_on: list[str] = []

EOF

echo "Creating src/axon/core/models/jobs.py..."
cat << 'EOF' > src/axon/core/models/jobs.py
"""Job configuration models."""

from __future__ import annotations

from pydantic import BaseModel, Field

from axon.core.models.error_policy import ErrorPolicyConfig


class JobConfig(BaseModel):
    """Defines which assets to run together as a Dagster job."""

    name: str
    description: str = ""
    asset_selection: list[str]
    tags: dict[str, str] = {}
    error_policy: ErrorPolicyConfig = Field(default_factory=ErrorPolicyConfig)

EOF

echo "Creating src/axon/core/models/pipeline.py..."
cat << 'EOF' > src/axon/core/models/pipeline.py
"""Pipeline-level configuration models."""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, Field

from axon.core.models.alerts import (
    AlertConfig,
    FullErrorPolicyConfig,
    RunMonitorConfig,
)
from axon.core.models.assets import AssetConfig, IOManagerConfig
from axon.core.models.jobs import JobConfig
from axon.core.models.resources import ResourceConfig
from axon.core.models.schedules import ScheduleConfig
from axon.core.models.sensors import SensorConfig


class StorageCleanupConfig(BaseModel):
    """Configuration for global Parquet staging auto-cleanup."""

    name: str = "axon_storage_cleanup"
    status: str = "active"
    days_old: int = 7
    cron: str = "0 2 * * *"
    directories: list[str] = ["/tmp/axon_storage"]


class PipelineMetadata(BaseModel):
    """Metadata header for a pipeline YAML file."""

    name: str
    version: str = "1.0.0"
    owner: str = ""
    description: str = ""
    status: str = "active"


class PipelineConfig(BaseModel):
    """Top-level model representing one complete pipeline YAML file."""

    api_version: str = "v1"
    pipeline: PipelineMetadata
    resources: dict[str, dict[str, ResourceConfig]] = {}
    io_managers: dict[str, IOManagerConfig] = {}
    assets: list[AssetConfig] = []
    jobs: list[JobConfig] = []
    schedules: list[ScheduleConfig] = []
    sensors: list[SensorConfig] = []
    alerts: AlertConfig = Field(default_factory=AlertConfig)
    error_policy: Optional[FullErrorPolicyConfig] = None
    run_monitor: Optional[RunMonitorConfig] = None
    storage_cleanup: Optional[StorageCleanupConfig] = None

    @property
    def pipeline_name(self) -> str:
        """Return the logical name of the pipeline from its metadata."""
        return self.pipeline.name

    @property
    def flat_resources(self) -> dict[str, ResourceConfig]:
        """Return dot-notation keys → ResourceConfig."""
        flat: dict[str, ResourceConfig] = {}
        for category, items in self.resources.items():
            for name, res_config in items.items():
                flat[f"{category}.{name}"] = res_config
        return flat


class SharedConfig(BaseModel):
    """Shared configuration merged into every pipeline."""

    resources: dict[str, dict[str, ResourceConfig]] = {}
    io_managers: dict[str, IOManagerConfig] = {}
    alerts: AlertConfig = Field(default_factory=AlertConfig)
    error_policy: Optional[FullErrorPolicyConfig] = None
    run_monitor: Optional[RunMonitorConfig] = None
    storage_cleanup: Optional[StorageCleanupConfig] = None

EOF

echo "Creating src/axon/core/models/resources.py..."
cat << 'EOF' > src/axon/core/models/resources.py
"""Database, file, and email resource configuration models."""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

from axon.core.models.enums import FileType, ResourceType


class DatabaseResourceConfig(BaseModel):
    """Base config shared by all database resource types."""

    host: str
    port: int
    user: str
    password: Any = Field(description="Database password (supports EnvVar)")
    pool_size: int = 5
    pool_timeout: int = 30


class OracleResourceConfig(DatabaseResourceConfig):
    """Connection parameters for an Oracle database resource."""

    port: int = 1521
    service_name: Optional[str] = None
    sid: Optional[str] = None

    @model_validator(mode="after")
    def _validate_connection_target(self) -> "OracleResourceConfig":
        """Ensure exactly one of service_name or sid is provided."""
        has_service = self.service_name is not None and self.service_name != ""
        has_sid = self.sid is not None and self.sid != ""
        if has_service and has_sid:
            raise ValueError("Provide either service_name or sid, not both")
        if not has_service and not has_sid:
            raise ValueError("One of service_name or sid is required")
        return self


class PostgresResourceConfig(DatabaseResourceConfig):
    """Connection parameters for a PostgreSQL database resource."""

    model_config = ConfigDict(populate_by_name=True)

    port: int = 5432
    database: str
    schema_name: Optional[str] = Field(None, alias="schema")
    sslmode: Optional[str] = None


class MySQLResourceConfig(DatabaseResourceConfig):
    """Connection parameters for a MySQL database resource."""

    port: int = 3306
    database: str
    charset: str = "utf8mb4"


class FileResourceConfig(BaseModel):
    """Configuration for file-based data sources (delimited, Excel, Parquet)."""

    file_type: FileType


class EmailResourceConfig(BaseModel):
    """SMTP connection parameters for email notifications."""

    smtp_host: str
    smtp_port: int = 587
    sender: str
    recipients: list[str]
    use_tls: bool = True
    password: Optional[Any] = Field(None, description="SMTP password (supports EnvVar)")


class ResourceConfig(BaseModel):
    """A named resource entry from the YAML resources section."""

    name: str
    type: ResourceType
    config: dict[str, Any] = {}


EOF

echo "Creating src/axon/core/models/schedules.py..."
cat << 'EOF' > src/axon/core/models/schedules.py
"""Schedule configuration models."""

from __future__ import annotations

from pydantic import BaseModel

from axon.config import DEFAULT_EXECUTION_TIMEZONE
from axon.core.models.enums import ScheduleType


class ScheduleConfig(BaseModel):
    """Time-based trigger for a job."""

    name: str
    job: str
    type: ScheduleType = ScheduleType.CRON
    cron: str
    timezone: str = DEFAULT_EXECUTION_TIMEZONE
    execution_timezone: str = DEFAULT_EXECUTION_TIMEZONE
    status: str = "active"

EOF

echo "Creating src/axon/core/models/sensors.py..."
cat << 'EOF' > src/axon/core/models/sensors.py
"""Sensor configuration models."""

from __future__ import annotations

from typing import Any, Optional, Union

from pydantic import BaseModel

from axon.core.models.enums import SensorType


class FileSensorConfig(BaseModel):
    """Configuration for a file-watching sensor."""

    interval_seconds: int = 60
    target_path: str
    file_pattern: str = "*"
    move_after_detect: Optional[str] = None


class DBRowSensorConfig(BaseModel):
    """Configuration for a database row-count polling sensor."""

    interval_seconds: int = 300
    resource: str
    poll_sql: str
    trigger_when: str


class SensorConfig(BaseModel):
    """A sensor entry from the YAML sensors section."""

    name: str
    type: SensorType
    job: str
    config: dict[str, Any] = {}
    status: str = "active"

    @property
    def typed_config(self) -> Union[FileSensorConfig, DBRowSensorConfig]:
        """Parse the raw config dict into the appropriate typed model."""
        if self.type == SensorType.FILE_TRIGGER:
            return FileSensorConfig(**self.config)
        return DBRowSensorConfig(**self.config)

EOF

echo "Creating src/axon/core/utils/helpers.py..."
cat << 'EOF' > src/axon/core/utils/helpers.py
"""General utility helpers for the Axon framework."""

from sqlalchemy.exc import SQLAlchemyError

def is_privilege_error(exc: SQLAlchemyError) -> bool:
    """Return True when *exc* indicates a missing TRUNCATE / DDL privilege.

    Checks dialect-specific error codes carried by the underlying DBAPI error:
    - Oracle  : ORA-01031 (insufficient privileges)
    - PostgreSQL: sqlstate 42501 (insufficient_privilege)
    - MySQL   : 1142 (command denied) or 1044 (access denied for user)
    """
    # Walk to the original DBAPI exception
    cause = exc.__cause__ or exc
    # Oracle: error code is on the OracleDB exception
    oracle_code = getattr(cause, "args", [None])[0]
    if isinstance(oracle_code, str) and "ORA-01031" in oracle_code:
        return True
    # Also handles cx_Oracle / oracledb style where .code is an int
    if getattr(cause, "code", None) == 1031:  # Oracle insufficient privileges
        return True
    # PostgreSQL: pgcode is a 5-char SQLSTATE string
    if getattr(cause, "pgcode", None) == "42501":
        return True
    # MySQL: errno is an int
    mysql_errno = getattr(cause, "errno", None)
    if mysql_errno in (1044, 1142):
        return True
    # Fallback: check string representation for common privilege keywords
    msg = str(exc).lower()
    if any(kw in msg for kw in ("insufficient privileges", "access denied", "privilege", "ora-01031")):
        return True
    return False

__all__ = ["is_privilege_error"]
EOF

echo "Creating src/axon/core/utils/logger.py..."
cat << 'EOF' > src/axon/core/utils/logger.py
"""Enterprise console logger for Axon — provides formatted output to stdout and stderr."""
"""Axon sensor builders — generates Dagster sensors for various triggers."""
import logging
import sys

class StdoutFilter(logging.Filter):
    """Filter that only passes log records below WARNING level."""
    def filter(self, record: logging.LogRecord) -> bool:
        """Only allow log records with a level strictly below WARNING."""
        return record.levelno < logging.WARNING

def get_console_logger(name: str) -> logging.Logger:
    """Enterprise-grade console logger that explicitly separates stdout and stderr.
    
    INFO and below go to sys.stdout.
    WARNING and above go to sys.stderr.
    """
    logger = logging.getLogger(f"console:{name}")
    
    # Only configure if it hasn't been configured yet
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(name)s: %(message)s')

        # Stdout handler for INFO, DEBUG
        stdout_handler = logging.StreamHandler(sys.stdout)
        stdout_handler.setLevel(logging.DEBUG)
        stdout_handler.addFilter(StdoutFilter())
        stdout_handler.setFormatter(formatter)
        
        # Stderr handler for WARNING, ERROR, CRITICAL
        stderr_handler = logging.StreamHandler(sys.stderr)
        stderr_handler.setLevel(logging.WARNING)
        stderr_handler.setFormatter(formatter)
        
        logger.addHandler(stdout_handler)
        logger.addHandler(stderr_handler)
        
        # Prevent propagation to root logger to avoid duplicate logging
        logger.propagate = False
        
    return logger

EOF

echo "Creating src/axon/definitions.py..."
cat << 'EOF' > src/axon/definitions.py
"""Dagster entry point for the Axon framework.

Loads all pipeline YAML files from the ``pipelines/`` directory and
produces a single Dagster Definitions object with all assets, jobs,
schedules, sensors, and resources.
"""

from __future__ import annotations

import logging
from pathlib import Path

from dagster import Definitions

from axon.loader import PipelineLoader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("axon.definitions")

# Resolve pipelines directory relative to the current working directory
# (where `dg dev -w workspace.yaml` is launched from).
# This ensures each project reads only ITS OWN pipelines/, not the installed
# package's parent directory.
PIPELINES_DIR = Path.cwd() / "pipelines"

logger.info("Loading pipelines from: %s", PIPELINES_DIR)

def _build_defs() -> Definitions:
    """Orchestrate the loading of all Axon pipelines and build a unified Dagster Definitions object."""
    loader = PipelineLoader(pipelines_dir=PIPELINES_DIR)
    return loader.load()

defs = _build_defs()

EOF

echo "Creating src/axon/defs/__init__.py..."
cat << 'EOF' > src/axon/defs/__init__.py
"""Axon package marker."""

__all__ = []
EOF

echo "Creating src/axon/loader.py..."
cat << 'EOF' > src/axon/loader.py
"""Pipeline loader — orchestrates YAML loading and Dagster component assembly.

PipelineLoader is the top-level coordinator that:
1. Scans the pipelines/ directory for YAML files.
2. Uses ConfigLoader to parse and validate each file.
3. Delegates to each factory to build Dagster objects.
4. Returns a complete Dagster Definitions object.
"""

from __future__ import annotations

import logging
from pathlib import Path

from dagster import (
    AssetsDefinition,
    DefaultSensorStatus,
    Definitions,
    IOManagerDefinition,
    JobDefinition,
    ResourceDefinition,
    ScheduleDefinition,
    SensorDefinition,
)

from axon.core.config.loader import ConfigLoader
from axon.core.models import PipelineConfig
from axon.builders.alerts import AlertBuilder, AlertDispatcher, build_run_monitor_sensor
from axon.builders.assets import AssetBuilder
from axon.builders.io_managers import IOManagerBuilder
from axon.builders.jobs.job_builder import JobBuilder
from axon.builders.resources import ResourceBuilder
from axon.builders.schedules.schedule_builder import ScheduleBuilder
from axon.builders.sensors.sensor_builder import SensorBuilder

logger = logging.getLogger("axon.loader")


class PipelineLoader:
    """Top-level coordinator that builds Dagster Definitions from YAML pipelines.

    Usage::

        loader = PipelineLoader(pipelines_dir=Path("pipelines"))
        defs = loader.load()
    """

    def __init__(self, pipelines_dir: Path | str) -> None:
        """Initialize the PipelineLoader with a directory path."""
        self.pipelines_dir = Path(pipelines_dir)

    def load(self) -> Definitions:
        """Load all pipeline YAML files and return a Dagster Definitions object."""
        configs = ConfigLoader.load_all(self.pipelines_dir)

        all_resources: dict[str, ResourceDefinition] = {}
        all_io_managers: dict[str, IOManagerDefinition] = {}
        all_assets: list[AssetsDefinition] = []
        all_jobs: list[JobDefinition] = []
        all_schedules: list[ScheduleDefinition] = []
        all_sensors: list[SensorDefinition] = []

        asset_factory = AssetBuilder()
        job_factory = JobBuilder()
        schedule_factory = ScheduleBuilder()
        sensor_factory = SensorBuilder()

        for config in configs:
            if config.pipeline.status != "active":
                logger.info("Pipeline '%s' is inactive, skipping", config.pipeline_name)
                continue

            logger.info("Building components for pipeline: %s", config.pipeline_name)

            # Resources & IO Managers
            resources = ResourceBuilder.build_all(config)
            all_resources.update(self._normalize_resource_keys(resources))
            all_io_managers.update(IOManagerBuilder.build_all(config))

            # Assets & Jobs
            assets = asset_factory.build_all(config)
            all_assets.extend(assets)

            jobs = job_factory.build_all(config, assets)
            all_jobs.extend(jobs)

            # Schedules & Sensors
            jobs_by_name = {j.name: j for j in jobs}
            all_schedules.extend(schedule_factory.build_all_with_jobs(config, jobs_by_name))
            all_sensors.extend(sensor_factory.build_all_with_jobs(config, jobs_by_name))

            logger.info(
                "Pipeline '%s': %d resources, %d IO managers, %d assets, "
                "%d jobs, %d schedules, %d sensors",
                config.pipeline_name,
                len(resources), len(all_io_managers), len(assets),
                len(jobs), len(all_schedules), len(all_sensors),
            )

        # Global alert monitoring
        alert_sensors = self._build_alert_sensors(configs)
        all_sensors.extend(alert_sensors)

        # Global storage cleanup
        cleanup_components = self._build_storage_cleanup_components(configs)
        if cleanup_components:
            all_jobs.append(cleanup_components["job"])
            all_schedules.append(cleanup_components["schedule"])

        # Merge resources + IO managers into a single dict
        combined_resources: dict[str, ResourceDefinition | IOManagerDefinition] = {}
        combined_resources.update(all_resources)
        combined_resources.update(all_io_managers)

        definitions = Definitions(
            assets=all_assets,
            jobs=all_jobs,
            schedules=all_schedules,
            sensors=all_sensors,
            resources=combined_resources,
        )

        logger.info(
            "Final Definitions: %d assets, %d jobs, %d schedules, %d sensors, "
            "%d resources+io_managers",
            len(all_assets), len(all_jobs), len(all_schedules),
            len(all_sensors), len(combined_resources),
        )
        return definitions

    # ── Global Assembly ────────────────────────────────────────

    def _build_storage_cleanup_components(
        self, configs: list[PipelineConfig]
    ) -> dict[str, Any] | None:
        """Build global storage cleanup asset, job, and schedule."""
        cleanup_config = None
        for config in configs:
            if config.storage_cleanup:
                cleanup_config = config.storage_cleanup
                break
        
        if not cleanup_config or cleanup_config.status != "active":
            return None
            
        import subprocess
        from dagster import op, job, ScheduleDefinition, DefaultScheduleStatus
        from axon.config import DEFAULT_EXECUTION_TIMEZONE

        status_enum = (
            DefaultScheduleStatus.RUNNING 
            if cleanup_config.status == "active" 
            else DefaultScheduleStatus.STOPPED
        )

        @op(
            name=cleanup_config.name,
            description=f"Global storage cleanup for old IO manager files.\nKeeps files for {cleanup_config.days_old} days."
        )
        def storage_cleanup_op(context) -> None:
            """Op to purge stale Parquet/Hybrid files from local storage based on retention days."""
            # Create a localized temporary script adjusting the DAYS_OLD and targets
            for directory in cleanup_config.directories:
                context.log.info(f"Cleaning exactly {cleanup_config.days_old} days old from {directory}")
                try:
                    subprocess.run(
                        f"find {directory} -type f -mtime +{cleanup_config.days_old} -exec rm -f {{}} \\;",
                        shell=True, check=True
                    )
                    subprocess.run(
                        f"find {directory} -mindepth 1 -type d -empty -mtime +{cleanup_config.days_old} -exec rmdir {{}} \\;",
                        shell=True, check=True
                    )
                except subprocess.CalledProcessError as exc:
                    context.log.error(f"Failed cleaning {directory}: {exc}")

        @job(
            name=f"{cleanup_config.name}_job",
            description="Executes global auto-cleanup of Axon physical disk checkpoints."
        )
        def cleanup_job():
            """Job definition for the storage cleanup operation."""
            storage_cleanup_op()

        cleanup_schedule = ScheduleDefinition(
            name=f"{cleanup_config.name}_schedule",
            job=cleanup_job,
            cron_schedule=cleanup_config.cron,
            execution_timezone=DEFAULT_EXECUTION_TIMEZONE,
            default_status=status_enum
        )

        logger.info(f"Added global storage cleanup schedule '{cleanup_config.name}'")
        return {
            "job": cleanup_job,
            "schedule": cleanup_schedule
        }

    def _build_alert_sensors(
        self, configs: list[PipelineConfig]
    ) -> list[SensorDefinition]:
        """Build global alert dispatcher and run monitor sensor from configs."""
        dispatcher = AlertDispatcher()
        has_alerts = False

        for config in configs:
            if config.pipeline.status != "active":
                continue
            if config.alerts.channels:
                per_pipeline = AlertBuilder.build(config.alerts, config)
                for observer in per_pipeline.observers:
                    dispatcher.register(observer)
                has_alerts = True

        if not has_alerts:
            return []

        # Find run monitor and SLA config (from shared config, take first match)
        monitor_config = None
        sla_seconds = 10800

        for config in configs:
            if config.run_monitor:
                monitor_config = config.run_monitor
            if config.error_policy and config.error_policy.sla_seconds:
                sla_seconds = config.error_policy.sla_seconds
            if monitor_config:
                break

        if monitor_config:
            status_enum = (
                DefaultSensorStatus.RUNNING
                if monitor_config.status == "active"
                else DefaultSensorStatus.STOPPED
            )
            sensor_def = build_run_monitor_sensor(
                dispatcher=dispatcher,
                interval_seconds=monitor_config.interval_seconds,
                name=monitor_config.name,
                default_status=status_enum,
                sla_seconds=sla_seconds,
            )
            logger.info(
                "Added global run monitor '%s' (SLA: %ds)",
                monitor_config.name, sla_seconds,
            )
        else:
            sensor_def = build_run_monitor_sensor(
                dispatcher=dispatcher, interval_seconds=60,
            )
            logger.info("Built global axon_run_monitor sensor (default interval=60s)")

        return [sensor_def]

    # ── Helpers ────────────────────────────────────────────────

    @staticmethod
    def _normalize_resource_keys(
        resources: dict[str, ResourceDefinition],
    ) -> dict[str, ResourceDefinition]:
        """Convert dot-notation keys to underscore-separated for Dagster.

        ``database.db_droid`` → ``database_db_droid``
        """
        return {
            key.replace(".", "_"): res_def
            for key, res_def in resources.items()
        }

EOF

echo "Creating src/axon_cli/__init__.py..."
cat << 'EOF' > src/axon_cli/__init__.py
"""Axon CLI — project scaffold tool."""

__version__ = "0.1.0"

__all__ = ["__version__"]
EOF

echo "Creating src/axon_cli/cli.py..."
cat << 'EOF' > src/axon_cli/cli.py
"""
axon-create — scaffold a new Axon project.

Usage:
    axon-create <project_name>

Generates a fully-configured Axon / Dagster project directory
with sample YAML pipelines, app/ops stubs, and all required config files.
"""
from __future__ import annotations

import http.server
import socketserver
import webbrowser
import threading
import json
import sys
import subprocess
from pathlib import Path
from importlib import resources

import click
from jinja2 import Environment, PackageLoader, select_autoescape


# ---------------------------------------------------------------------------
# Template → output-path mapping
# (template_filename, relative_output_path_in_project)
# ---------------------------------------------------------------------------
TEMPLATES = [
    ("README.md.j2",                         "README.md"),
    ("pyproject.toml.j2",                    "pyproject.toml"),
    ("workspace.yaml.j2",                    "workspace.yaml"),
    ("dagster.yaml.j2",                      "dagster.yaml"),
    (".gitignore.j2",                        ".gitignore"),
    (".env.sample.j2",                       ".env.sample"),
    ("pipelines/shared/shared.yaml.j2",      "pipelines/shared/shared.yaml"),
    ("pipelines/ops/sample_ops.yaml.j2",     "pipelines/ops/sample_ops.yaml"),
    ("pipelines/sample_pipeline.yaml.j2",    "pipelines/sample_pipeline.yaml"),
    ("app/__init__.py.j2",                   "app/__init__.py"),
    ("app/ops/__init__.py.j2",               "app/ops/__init__.py"),
    ("app/ops/sample_ops.py.j2",             "app/ops/sample_ops.py"),
]


@click.command()
@click.argument("project_name")
def create(project_name: str) -> None:
    """Scaffold a new Axon project in ./<PROJECT_NAME>/"""

    # Validate — letters, numbers, hyphens, underscores only
    if not project_name.replace("_", "").replace("-", "").isalnum():
        click.echo(
            f"[ERROR] '{project_name}' contains invalid characters. "
            "Use letters, numbers, hyphens, or underscores only.",
            err=True,
        )
        sys.exit(1)

    target_dir = Path.cwd() / project_name
    if target_dir.exists():
        click.echo(
            f"[ERROR] Directory '{project_name}' already exists.",
            err=True,
        )
        sys.exit(1)

    # Jinja2 loads templates bundled inside the axon_cli package
    env = Environment(
        loader=PackageLoader("axon_cli", "templates"),
        autoescape=select_autoescape([]),   # no HTML escaping — YAML/TOML/Python
        keep_trailing_newline=True,
    )

    context = {
        "project_name": project_name,
        "module_name": project_name.replace("-", "_"),
    }

    click.echo(f"\n🚀  Creating Axon project: {project_name}\n")

    for template_path, output_path in TEMPLATES:
        template = env.get_template(template_path)
        rendered = template.render(**context)

        dest = target_dir / output_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(rendered, encoding="utf-8")
        click.echo(f"   ✔  {output_path}")

    # Initialize git repository
    try:
        subprocess.run(["git", "init"], cwd=target_dir, check=True, capture_output=True)
        subprocess.run(["git", "add", "."], cwd=target_dir, check=True, capture_output=True)
        click.echo("   ✔  Initialized git repository")
    except (subprocess.CalledProcessError, FileNotFoundError):
        click.echo("   ⚠  Warning: Could not initialize git repository. Is git installed?", err=True)

    click.echo(f"""
✅  Project scaffold complete!

Next steps:
   cd {project_name}
   pip install -e .
   cp .env.sample .env        # fill in your credentials
   dg dev -w workspace.yaml   # launch the Dagster UI at http://localhost:3000
""")


@click.command()
@click.option("--port", default=8000, help="Port to serve the wizard on.")
@click.option("--no-browser", is_flag=True, help="Don't open the browser automatically.")
def wizard(port: int, no_browser: bool) -> None:
    """Launch the Axon YAML Wizard in your browser."""

    # Locate the UI directory within the package
    with resources.as_file(resources.files("axon_cli") / "ui") as ui_path:
        if not (ui_path / "index.html").exists():
            click.echo(f"[ERROR] Could not find YAML Wizard UI in {ui_path}", err=True)
            return

        class WizardHandler(http.server.SimpleHTTPRequestHandler):
            """HTTP handler for the Axon YAML Wizard API and static file serving."""

            def __init__(self, *args, **kwargs):
                """Initialize the handler with the UI directory."""
                super().__init__(*args, directory=str(ui_path), **kwargs)

            def log_message(self, format, *args):
                """Suppress standard logging to keep CLI output clean."""
                pass

            def do_GET(self):
                """Handle API GET requests for listing, reading, and shared config, or serve static files."""
                if self.path == "/api/list":
                    pipelines_dir = Path.cwd() / "pipelines"
                    files = []
                    if pipelines_dir.exists():
                        for p in pipelines_dir.rglob("*.yaml"):
                            files.append(str(p.relative_to(pipelines_dir)))
                    
                    self.send_response(200)
                    self.send_header("Content-type", "application/json")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    self.wfile.write(json.dumps({"files": sorted(files)}).encode("utf-8"))
                
                elif self.path.startswith("/api/read"):
                    from urllib.parse import urlparse, parse_qs
                    query = parse_qs(urlparse(self.path).query)
                    file_path = query.get("path", [None])[0]
                    
                    if not file_path:
                        self.send_error(400, "Missing path")
                        return
                    
                    full_path = Path.cwd() / "pipelines" / file_path
                    if not full_path.exists() or not str(full_path).endswith(".yaml"):
                        self.send_error(404, "File not found")
                        return
                    
                    content = full_path.read_text(encoding="utf-8")
                    self.send_response(200)
                    self.send_header("Content-type", "application/json")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    self.wfile.write(json.dumps({"content": content}).encode("utf-8"))
                
                elif self.path == "/api/shared":
                    shared_path = Path.cwd() / "pipelines" / "shared" / "shared.yaml"
                    content = ""
                    if shared_path.exists():
                        content = shared_path.read_text(encoding="utf-8")
                    
                    self.send_response(200)
                    self.send_header("Content-type", "application/json")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    self.wfile.write(json.dumps({"content": content}).encode("utf-8"))
                else:
                    super().do_GET()

            def do_POST(self):
                """Handle API POST requests for saving pipeline YAML files."""
                if self.path == "/save":
                    content_length = int(self.headers["Content-Length"])
                    post_data = self.rfile.read(content_length)
                    data = json.loads(post_data)

                    filename = data.get("filename", "pipeline.yaml")
                    yaml_content = data.get("yaml", "")

                    # Save to ./pipelines/ relative to where the CLI was launched
                    pipelines_dir = Path.cwd() / "pipelines"
                    pipelines_dir.mkdir(parents=True, exist_ok=True)
                    
                    target_file = pipelines_dir / filename
                    target_file.write_text(yaml_content, encoding="utf-8")

                    self.send_response(200)
                    self.send_header("Content-type", "application/json")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    response = {"status": "success", "path": str(target_file)}
                    self.wfile.write(json.dumps(response).encode("utf-8"))
                else:
                    self.send_error(404, "Not Found")

            def do_OPTIONS(self):
                """Handle CORS preflight requests for the wizard API."""
                # Handle CORS preflight
                self.send_response(200)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Access-Control-Allow-Methods", "POST, OPTIONS")
                self.send_header("Access-Control-Allow-Headers", "Content-Type")
                self.end_headers()

        url = f"http://localhost:{port}"
        click.echo(f"\n✨  Launching Axon YAML Wizard...")
        click.echo(f"🌍  Serving at: {url}")
        click.echo("⌨️   Press Ctrl+C to stop.\n")

        if not no_browser:
            # Open browser in a separate thread to not block server startup
            threading.Timer(1.5, lambda: webbrowser.open(url)).start()

        socketserver.TCPServer.allow_reuse_address = True
        with socketserver.TCPServer(("", port), WizardHandler) as httpd:
            try:
                httpd.serve_forever()
            except KeyboardInterrupt:
                click.echo("\n👋  Stopping wizard...")
                httpd.shutdown()

EOF

echo "Creating src/axon_cli/templates/.env.sample.j2..."
cat << 'EOF' > src/axon_cli/templates/.env.sample.j2
# ─────────────────────────────────────────────────────────────────────────────
# FILE: .env.sample
# PURPOSE: Template for environment variables required by Axon pipelines.
#
# USAGE:
#   cp .env.sample .env
#   (Edit .env — NEVER commit .env to Git!)
#
# Use {"env": "VAR_NAME"} in YAML to keep secrets out of logs and the UI.
# ─────────────────────────────────────────────────────────────────────────────

# ── PostgreSQL ────────────────────────────────────────────────────────────────
PG_HOST=localhost
PG_PORT=5432
PG_DATABASE=mydb
PG_USER=etl_user
PG_PASSWORD=change_me

# ── Oracle ────────────────────────────────────────────────────────────────────
ORACLE_HOST=oracle.db.example.com
ORACLE_PORT=1521
ORACLE_SERVICE_NAME=FREEPDB1
ORACLE_USER=system
ORACLE_PASSWORD=change_me

# ── MySQL ─────────────────────────────────────────────────────────────────────
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_DATABASE=mydb
MYSQL_USER=etl_user
MYSQL_PASSWORD=change_me

# ── Email / SMTP (for alerts) ─────────────────────────────────────────────────
SMTP_HOST=smtp.example.com
SMTP_USER=alerts@example.com
SMTP_PASSWORD=change_me
EOF

echo "Creating src/axon_cli/templates/.gitignore.j2..."
cat << 'EOF' > src/axon_cli/templates/.gitignore.j2
# Byte-compiled / optimized / DLL files
__pycache__/
*.py[codz]
*$py.class

# C extensions
*.so

# Distribution / packaging
.Python
build/
develop-eggs/
dist/
downloads/
eggs/
.eggs/
lib/
lib64/
parts/
sdist/
var/
wheels/
share/python-wheels/
*.egg-info/
.installed.cfg
*.egg
MANIFEST

# PyInstaller
#  Usually these files are written by a python script from a template
#  before PyInstaller builds the exe, so as to inject date/other infos into it.
*.manifest
*.spec

# Installer logs
pip-log.txt
pip-delete-this-directory.txt

# Unit test / coverage reports
htmlcov/
.tox/
.nox/
.coverage
.coverage.*
.cache
nosetests.xml
coverage.xml
*.cover
*.py.cover
.hypothesis/
.pytest_cache/
cover/

# Translations
*.mo
*.pot

# Django stuff:
*.log
local_settings.py
db.sqlite3
db.sqlite3-journal

# Flask stuff:
instance/
.webassets-cache

# Scrapy stuff:
.scrapy

# Sphinx documentation
docs/_build/

# PyBuilder
.pybuilder/
target/

# Jupyter Notebook
.ipynb_checkpoints

# IPython
profile_default/
ipython_config.py

# pyenv
#   For a library or package, you might want to ignore these files since the code is
#   intended to run in multiple environments; otherwise, check them in:
# .python-version

# pipenv
#   According to pypa/pipenv#598, it is recommended to include Pipfile.lock in version control.
#   However, in case of collaboration, if having platform-specific dependencies or dependencies
#   having no cross-platform support, pipenv may install dependencies that don't work, or not
#   install all needed dependencies.
#Pipfile.lock

# UV
#   Similar to Pipfile.lock, it is generally recommended to include uv.lock in version control.
#   This is especially recommended for binary packages to ensure reproducibility, and is more
#   commonly ignored for libraries.
#uv.lock

# poetry
#   Similar to Pipfile.lock, it is generally recommended to include poetry.lock in version control.
#   This is especially recommended for binary packages to ensure reproducibility, and is more
#   commonly ignored for libraries.
#   https://python-poetry.org/docs/basic-usage/#commit-your-poetrylock-file-to-version-control
#poetry.lock
#poetry.toml

# pdm
#   Similar to Pipfile.lock, it is generally recommended to include pdm.lock in version control.
#   pdm recommends including project-wide configuration in pdm.toml, but excluding .pdm-python.
#   https://pdm-project.org/en/latest/usage/project/#working-with-version-control
#pdm.lock
#pdm.toml
.pdm-python
.pdm-build/

# pixi
#   Similar to Pipfile.lock, it is generally recommended to include pixi.lock in version control.
#pixi.lock
#   Pixi creates a virtual environment in the .pixi directory, just like venv module creates one
#   in the .venv directory. It is recommended not to include this directory in version control.
.pixi

# PEP 582; used by e.g. github.com/David-OConnor/pyflow and github.com/pdm-project/pdm
__pypackages__/

# Celery stuff
celerybeat-schedule
celerybeat.pid

# SageMath parsed files
*.sage.py

# Environments
.env
.envrc
.venv
env/
venv/
ENV/
env.bak/
venv.bak/

# Spyder project settings
.spyderproject
.spyproject

# Rope project settings
.ropeproject

# mkdocs documentation
/site

# mypy
.mypy_cache/
.dmypy.json
dmypy.json

# Pyre type checker
.pyre/

# pytype static type analyzer
.pytype/

# Cython debug symbols
cython_debug/

# PyCharm
#  JetBrains specific template is maintained in a separate JetBrains.gitignore that can
#  be found at https://github.com/github/gitignore/blob/main/Global/JetBrains.gitignore
#  and can be added to the global gitignore or merged into this file.  For a more nuclear
#  option (not recommended) you can uncomment the following to ignore the entire idea folder.
#.idea/

# Abstra
# Abstra is an AI-powered process automation framework.
# Ignore directories containing user credentials, local state, and settings.
# Learn more at https://abstra.io/docs
.abstra/

# Visual Studio Code
#  Visual Studio Code specific template is maintained in a separate VisualStudioCode.gitignore 
#  that can be found at https://github.com/github/gitignore/blob/main/Global/VisualStudioCode.gitignore
#  and can be added to the global gitignore or merged into this file. However, if you prefer, 
#  you could uncomment the following to ignore the entire vscode folder
# .vscode/

# Ruff stuff:
.ruff_cache/

# PyPI configuration file
.pypirc

# Marimo
marimo/_static/
marimo/_lsp/
__marimo__/

# Streamlit
.streamlit/secrets.toml

# Dagster
.tmp_*
EOF

echo "Creating src/axon_cli/templates/README.md.j2..."
cat << 'EOF' > src/axon_cli/templates/README.md.j2
# Axon — {{ project_name }}

**A declarative ETL/ELT orchestration framework powered by Dagster and driven entirely by YAML configuration.**

> **Runtime:** Python 3.10+ &nbsp;·&nbsp; **Orchestrator:** Dagster

---

## Project Layout

```
{{ project_name }}/
├── README.md                     ← this file
├── pyproject.toml                ← project dependencies & build config
├── workspace.yaml                ← Dagster workspace entry point
├── dagster.yaml                  ← Dagster instance configuration
├── .gitignore
├── .env.sample                   ← copy to .env and fill in credentials
│
├── pipelines/                    ← all pipeline YAML files live here
│   ├── shared/
│   │   └── shared.yaml           ← shared resources (DBs, IO managers) reused by all pipelines
│   ├── ops/
│   │   └── sample_ops.yaml       ← Ops-mode pipeline (Python function orchestration)
│   └── sample_pipeline.yaml      ← YAML-native pipeline (full ETL, no Python needed)
│
└── app/                          ← your custom Python code
    └── ops/
        ├── __init__.py
        └── sample_ops.py         ← sample Python functions called by Ops-mode pipelines
```

---

## Getting Started

```bash
# 1. Install dependencies
pip install -e .

# 2. Configure credentials
cp .env.sample .env
# Edit .env — fill in your database passwords

# 3. Launch Dagster UI
dg dev -w workspace.yaml
# → open http://localhost:3000
```

---

## Two Pipeline Paradigms

### YAML-Native (`pipelines/sample_pipeline.yaml`)
No Python required. Define sources, targets, schedules, and sensors in YAML:

```yaml
api_version: v1
pipeline:
  name: my_pipeline
  status: active

io_managers:
  my_io:
    config:
      type: hybrid

assets:
  - name: read_source
    resources: [database.pg_dev]
    io_manager: my_io
    materialize:
      read_sql: "SELECT * FROM source_table"

  - name: write_target
    resources: [database.pg_dev]
    io_manager: my_io
    depends_on: [read_source]
    materialize:
      target_table: staging.target_table
      load_strategy: upsert
      upsert_keys: [id]

jobs:
  - name: my_job
    asset_selection: [read_source, write_target]

schedules:
  - name: daily_6am
    job: my_job
    cron: "0 6 * * *"
```

### Ops Mode (`pipelines/ops/sample_ops.yaml`)
Orchestrate existing Python functions in `app/ops/`:

```yaml
pipeline:
  name: my_ops_pipeline
  status: active

assets:
  - name: run_extract
    compute_kind: python
    materialize:
      module: app.ops.sample_ops
      function: run_extract(source="postgres", env="prod")

jobs:
  - name: ops_job
    asset_selection: [run_extract]
```

---

## Shared Resources (`pipelines/shared/shared.yaml`)
Database connections defined here are automatically available to **all** pipelines — no need to repeat connection details in every file. Reference them with dot-notation: `database.pg_dev`, `file.csv_system`, etc.

---

## Environment Variables

| Variable | Description |
|---|---|
| `PG_PASSWORD` | PostgreSQL password |
| `ORACLE_PASSWORD` | Oracle password |
| `MYSQL_PASSWORD` | MySQL password |
| `SMTP_PASSWORD` | SMTP / alert password |

Use `{"env": "VAR_NAME"}` in YAML — secrets are **masked in the Dagster UI**.

---

## IO Manager Strategies

| Strategy | Best For |
|---|---|
| `memory` | Small datasets, local dev |
| `parquet` | Large datasets, production |
| `hybrid` *(recommended)* | Auto-selects based on `memory_threshold_mb` |

---

## Load Strategies

| `load_strategy` | Behaviour |
|---|---|
| `append` | Insert rows (default) |
| `replace` | Truncate then insert |
| `upsert` | Merge on `upsert_keys` |

---

## Adding a New Pipeline

1. Create `pipelines/my_new_pipeline.yaml`
2. Define `pipeline`, `resources`, `io_managers`, `assets`, `jobs`
3. Restart `dg dev` — Axon auto-discovers and loads the new file

> Set `status: inactive` to disable a pipeline without deleting it.
EOF

echo "Creating src/axon_cli/templates/app/__init__.py.j2..."
cat << 'EOF' > src/axon_cli/templates/app/__init__.py.j2
"""app/__init__.py — {{ project_name }} application package."""
EOF

echo "Creating src/axon_cli/templates/app/ops/__init__.py.j2..."
cat << 'EOF' > src/axon_cli/templates/app/ops/__init__.py.j2
"""app/ops/__init__.py — Ops package for {{ project_name }}."""
EOF

echo "Creating src/axon_cli/templates/app/ops/sample_ops.py.j2..."
cat << 'EOF' > src/axon_cli/templates/app/ops/sample_ops.py.j2
"""
app/ops/sample_ops.py
────────────────────────────────────────────────────────────────────────────
Python functions orchestrated by pipelines/ops/sample_ops.yaml via Ops mode.

HOW OPS MODE WORKS:
  Axon reads `materialize.module` and `materialize.function` from the
  YAML asset, imports the module at runtime via importlib, and calls the
  function — no static imports needed in the YAML file.

  Example YAML:
    materialize:
      module: app.ops.sample_ops
      function: run_extract(source="postgres", cob_date="2025-01-12")

ADDING YOUR OWN FUNCTIONS:
  1. Add functions here (or in new modules under app/ops/)
  2. Reference them in pipelines/ops/*.yaml
  3. Restart: dg dev -w workspace.yaml
────────────────────────────────────────────────────────────────────────────
"""
from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def run_extract(source: str = "postgres", cob_date: str = "") -> dict:
    """
    Extract raw data from a source system.

    Reference in YAML:
        function: run_extract(source="postgres", cob_date="2025-01-12")
    """
    logger.info(f"[extract] source={source!r} cob_date={cob_date!r}")
    # ── Replace with real extraction logic ────────────────────────────────────
    rows_extracted = 0
    logger.info(f"[extract] Extracted {rows_extracted} rows")
    return {"source": source, "cob_date": cob_date, "rows_extracted": rows_extracted}


def run_transform(multiplier: float = 1.0) -> dict:
    """
    Apply business transformations.

    Reference in YAML:
        function: run_transform(multiplier=1.5)
    """
    logger.info(f"[transform] multiplier={multiplier}")
    # ── Replace with real transformation logic ────────────────────────────────
    rows_transformed = 0
    logger.info(f"[transform] Transformed {rows_transformed} rows")
    return {"multiplier": multiplier, "rows_transformed": rows_transformed}


def run_load(batch_size: int = 1000, dry_run: bool = False) -> dict:
    """
    Load data into the target system.

    Reference in YAML:
        function: run_load(batch_size=500, dry_run=False)
    """
    logger.info(f"[load] batch_size={batch_size} dry_run={dry_run}")
    if dry_run:
        logger.info("[load] DRY RUN — skipping write")
        return {"dry_run": True, "rows_written": 0}
    # ── Replace with real load logic ──────────────────────────────────────────
    rows_written = 0
    logger.info(f"[load] Wrote {rows_written} rows")
    return {"batch_size": batch_size, "rows_written": rows_written}
EOF

echo "Creating src/axon_cli/templates/dagster.yaml.j2..."
cat << 'EOF' > src/axon_cli/templates/dagster.yaml.j2
# ─────────────────────────────────────────────────────────────────────────────
# FILE: dagster.yaml
# PURPOSE: Dagster instance configuration.
#
# Storage defaults to local SQLite under $DAGSTER_HOME.
# For production, uncomment the postgres block below.
# ─────────────────────────────────────────────────────────────────────────────

telemetry:
  enabled: false

# concurrency:
#   default_op_concurrency_limit: 10   # max parallel ops across ALL runs

# run_coordinator:
#   module: dagster.core.run_coordinator
#   class: QueuedRunCoordinator
#   config:
#     max_concurrent_runs: 4           # max simultaneous pipeline runs

# run_storage:
#   module: dagster_postgres
#   class: PostgresRunStorage
#   config:
#     postgres_db:
#       username:
#         env: DAGSTER_PG_USER
#       password:
#         env: DAGSTER_PG_PASSWORD
#       hostname:
#         env: DAGSTER_PG_HOST
#       db_name:
#         env: DAGSTER_PG_DB
#       port: 5432

# event_log_storage:
#   module: dagster_postgres
#   class: PostgresEventLogStorage
#   config:
#     postgres_db:
#       username:
#         env: DAGSTER_PG_USER
#       password:
#         env: DAGSTER_PG_PASSWORD
#       hostname:
#         env: DAGSTER_PG_HOST
#       db_name:
#         env: DAGSTER_PG_DB
#       port: 5432

# schedule_storage:
#   module: dagster_postgres
#   class: PostgresScheduleStorage
#   config:
#     postgres_db:
#       username:
#         env: DAGSTER_PG_USER
#       password:
#         env: DAGSTER_PG_PASSWORD
#       hostname:
#         env: DAGSTER_PG_HOST
#       db_name:
#         env: DAGSTER_PG_DB
#       port: 5432
EOF

echo "Creating src/axon_cli/templates/pipelines/ops/sample_ops.yaml.j2..."
cat << 'EOF' > src/axon_cli/templates/pipelines/ops/sample_ops.yaml.j2
# ─────────────────────────────────────────────────────────────────────────────
# FILE: pipelines/ops/sample_ops.yaml
# PURPOSE: Ops-mode pipeline — orchestrates Python functions in app/ops/
#          via Axon without modifying them.
#
# Function syntax in YAML:
#   function: my_func                      # no args
#   function: my_func(key="value")         # keyword args (Python literals)
# ─────────────────────────────────────────────────────────────────────────────

pipeline:
  name: {{ module_name }}_ops         # REQUIRED — unique across all pipeline files
  version: "1.0.0"
  owner: data-team
  description: "Sample Ops-mode pipeline — delegates to Python functions"
  status: active

assets:
  - name: extract_data
    description: "Extract raw data from source"
    compute_kind: python
    materialize:
      module: app.ops.sample_ops      # dotted Python module path
      function: run_extract(source="postgres", cob_date="2025-01-12")

  - name: transform_data
    description: "Apply business transformations"
    compute_kind: python
    depends_on:
      - extract_data
    materialize:
      module: app.ops.sample_ops
      function: run_transform(multiplier=1.5)

  - name: load_data
    description: "Load transformed data into target"
    compute_kind: python
    depends_on:
      - transform_data
    materialize:
      module: app.ops.sample_ops
      function: run_load(batch_size=500, dry_run=False)

jobs:
  - name: ops_full_job
    description: "Full extract → transform → load"
    asset_selection:
      - extract_data
      - transform_data
      - load_data

schedules:
  - name: ops_daily_7am
    job: ops_full_job
    cron: "0 7 * * *"
    status: active
EOF

echo "Creating src/axon_cli/templates/pipelines/sample_pipeline.yaml.j2..."
cat << 'EOF' > src/axon_cli/templates/pipelines/sample_pipeline.yaml.j2
# ─────────────────────────────────────────────────────────────────────────────
# FILE: pipelines/sample_pipeline.yaml
# PURPOSE: Example YAML-native pipeline — full DB-to-DB ETL with no Python.
#
# To activate: update shared.yaml with real DB credentials, adjust SQL below,
# then restart: dg dev -w workspace.yaml
# ─────────────────────────────────────────────────────────────────────────────

api_version: v1

pipeline:
  name: {{ module_name }}_sample      # REQUIRED — unique across all pipeline files
  version: "1.0.0"
  owner: data-team
  description: "Sample YAML-native pipeline"
  status: active                      # active | inactive

io_managers:
  sample_io:
    resource: database.pg_dev
    config:
      type: hybrid
      memory_threshold_mb: 100
      staging_dir: {{ module_name }}

assets:
  # SOURCE ASSET — reads from a database
  - name: read_source_table
    description: "Read rows from the source table"
    compute_kind: sql
    resources:
      - database.pg_dev
    io_manager: sample_io
    materialize:
      read_sql: "SELECT * FROM public.source_table WHERE active = true"
      batch_size: 1000

  # TARGET ASSET — writes to a database
  - name: write_target_table
    description: "Write data into the staging table"
    compute_kind: sql
    resources:
      - database.pg_dev
    io_manager: sample_io
    depends_on:
      - read_source_table
    materialize:
      target_table: staging.target_table
      load_strategy: upsert             # replace | append | upsert
      upsert_keys:
        - id
      batch_size: 500
      pre_load_sql: "DELETE FROM staging.target_table WHERE load_date = CURRENT_DATE"
      post_load_sql: |
        INSERT INTO audit.load_log (table_name, loaded_at)
        VALUES ('staging.target_table', CURRENT_TIMESTAMP)

jobs:
  - name: sample_full_job
    description: "Run the full extract → load pipeline"
    asset_selection:
      - read_source_table
      - write_target_table

schedules:
  - name: sample_daily_6am
    job: sample_full_job
    cron: "0 6 * * *"
    status: active

sensors:
  # Triggers when a new CSV appears in a directory
  - name: sample_file_sensor
    type: file_trigger
    job: sample_full_job
    status: active
    config:
      interval_seconds: 120
      target_path: /data/incoming
      file_pattern: "*.csv"
      move_after_detect: /data/archive
EOF

echo "Creating src/axon_cli/templates/pipelines/shared/shared.yaml.j2..."
cat << 'EOF' > src/axon_cli/templates/pipelines/shared/shared.yaml.j2
# ─────────────────────────────────────────────────────────────────────────────
# FILE: pipelines/shared/shared.yaml
# PURPOSE: Shared resources and IO managers available to ALL pipelines.
#          Axon auto-merges this file into every pipeline at startup.
#
# Reference shared resources in any pipeline YAML:
#   resources: [database.pg_dev]
#   io_manager: polars_io_manager
# ─────────────────────────────────────────────────────────────────────────────

resources:
  database:

    # PostgreSQL connection
    pg_dev:
      type: postgres
      config:
        host: localhost                    # replace with your host
        port: 5432
        database: mydb                    # replace with your database name
        user: etl_user                    # replace with your username
        password: {"env": "PG_PASSWORD"}  # masked in Dagster UI ✅
        pool_size: 5
        pool_timeout: 30

    # MySQL connection
    mysql_dev:
      type: mysql
      config:
        host: localhost
        port: 3306
        database: mydb
        user: etl_user
        password: {"env": "MYSQL_PASSWORD"}
        charset: utf8mb4
        pool_size: 5
        pool_timeout: 30

    # Oracle connection (use service_name OR sid, not both)
    oracle_dev:
      type: oracle
      config:
        host: localhost
        port: 1521
        service_name: FREEPDB1
        user: system
        password: {"env": "ORACLE_PASSWORD"}
        pool_size: 5
        pool_timeout: 30

  file:
    csv_system:
      type: file
      config:
        file_type: delimited   # CSV, TSV, pipe-separated, etc.

    excel_system:
      type: file
      config:
        file_type: excel

    parquet_system:
      type: file
      config:
        file_type: parquet

  # Uncomment to enable email alerts:
  # notification:
  #   email_alerts:
  #     type: email
  #     config:
  #       smtp_host: smtp.example.com
  #       smtp_port: 587
  #       sender: alerts@example.com
  #       recipients: [data-team@example.com]
  #       use_tls: true
  #       password: {"env": "SMTP_PASSWORD"}

io_managers:
  # hybrid auto-selects memory or parquet based on memory_threshold_mb
  polars_io_manager:
    config:
      type: hybrid                    # memory | parquet | hybrid
      memory_threshold_mb: 100
      staging_dir: staging
EOF

echo "Creating src/axon_cli/templates/pyproject.toml.j2..."
cat << 'EOF' > src/axon_cli/templates/pyproject.toml.j2
[project]
name = "{{ project_name }}"
version = "0.1.0"
requires-python = ">=3.10,<3.15"
description = "Axon pipeline project: {{ project_name }}"
readme = "README.md"

dependencies = [
    "axon",
]

[project.optional-dependencies]
dev = [
    "pytest",
    "pytest-mock",
    "pytest-asyncio",
    "pytest-cov",
]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["app"]

[tool.dagster]
module_name = "axon.definitions"
code_location_name = "{{ module_name }}"
EOF

echo "Creating src/axon_cli/templates/workspace.yaml.j2..."
cat << 'EOF' > src/axon_cli/templates/workspace.yaml.j2
# ─────────────────────────────────────────────────────────────────────────────
# FILE: workspace.yaml
# PURPOSE: Dagster workspace entry point.
# USAGE:   dg dev -w workspace.yaml
# ─────────────────────────────────────────────────────────────────────────────
load_from:
  - python_module:
      module_name: "axon.definitions"
      location_name: "{{ module_name }}"
EOF

echo "Creating src/axon_cli/ui/index.html..."
cat << 'EOF' > src/axon_cli/ui/index.html
<!doctype html>
<html lang="en" id="root" class="dark">

<head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>Axon · YAML Wizard</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <script>
        tailwind.config = {
            darkMode: "class",
            theme: {
                extend: { fontFamily: { sans: ["Inter", "sans-serif"], mono: ["IBM Plex Mono", "monospace"] } },
            },
        };
    </script>
    <link
        href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&family=IBM+Plex+Mono:wght@400;500&display=swap"
        rel="stylesheet" />
    <script src="https://unpkg.com/lucide@latest"></script>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/js-yaml/4.1.0/js-yaml.min.js"></script>
    <style>
        /* ── Vercel-style CSS variables ── */
        :root {
            --background: #ffffff;
            --foreground: #0a0a0a;
            --card: #ffffff;
            --card-foreground: #0a0a0a;
            --border: #e5e5e5;
            --input-border: #e5e5e5;
            --muted: #f5f5f5;
            --muted-fg: #737373;
            --accent: #f5f5f5;
            --accent-fg: #171717;
            --primary: #0a0a0a;
            --primary-fg: #fafafa;
            --ring: #0a0a0a;
            --radius: 8px;
            --sidebar-bg: #fafafa;
            --sidebar-border: #e5e5e5;
            --sidebar-item-hover: #f0f0f0;
            --sidebar-item-active-bg: #0a0a0a;
            --sidebar-item-active-fg: #ffffff;
            --sidebar-section-fg: #a3a3a3;
        }

        .dark {
            --background: #0a0a0a;
            --foreground: #ededed;
            --card: #111111;
            --card-foreground: #ededed;
            --border: #1f1f1f;
            --input-border: #262626;
            --muted: #171717;
            --muted-fg: #737373;
            --accent: #1a1a1a;
            --accent-fg: #ededed;
            --primary: #ededed;
            --primary-fg: #0a0a0a;
            --ring: #ededed;
            --sidebar-bg: #111111;
            --sidebar-border: #1f1f1f;
            --sidebar-item-hover: #1f1f1f;
            --sidebar-item-active-bg: #ededed;
            --sidebar-item-active-fg: #0a0a0a;
            --sidebar-section-fg: #525252;
        }

        * {
            box-sizing: border-box;
        }

        body {
            font-family: "Inter", sans-serif;
            overflow: hidden;
            background: var(--background);
            color: var(--foreground);
        }

        /* ── Tooltip ── */
        [data-tip] {
            position: relative;
        }

        [data-tip]::after {
            content: attr(data-tip);
            position: absolute;
            bottom: calc(100% + 6px);
            left: 50%;
            transform: translateX(-50%);
            background: #1e293b;
            color: #e2e8f0;
            font-size: 11px;
            font-family: "IBM Plex Mono", monospace;
            padding: 5px 9px;
            border-radius: 5px;
            white-space: pre-wrap;
            max-width: 240px;
            width: max-content;
            z-index: 9999;
            opacity: 0;
            pointer-events: none;
            transition: opacity 0.15s;
            line-height: 1.5;
            border: 1px solid #334155;
            box-shadow: 0 4px 12px rgba(0, 0, 0, 0.4);
        }

        [data-tip]:hover::after {
            opacity: 1;
        }

        /* ── Custom scrollbar ── */
        ::-webkit-scrollbar {
            width: 4px;
            height: 4px;
        }

        ::-webkit-scrollbar-track {
            background: transparent;
        }

        ::-webkit-scrollbar-thumb {
            background: #404040;
            border-radius: 2px;
        }

        .dark ::-webkit-scrollbar-thumb {
            background: #262626;
        }

        /* ── Bool toggle switch (for advanced section) ── */
        .toggle-track {
            transition: background 0.2s;
        }

        .toggle-thumb {
            transition: transform 0.2s;
        }

        input:checked~.toggle-track,
        .dark input:checked~.toggle-track {
            background: #16a34a;
            /* green-600 */
        }

        input:checked~.toggle-track .toggle-thumb {
            transform: translateX(18px);
        }

        /* ── Status toggle: green when active ── */
        .status-toggle-wrap input:checked~.toggle-track,
        .dark .status-toggle-wrap input:checked~.toggle-track {
            background: #16a34a;
        }

        /* ── Status toggle (pill toggle like the screenshot) ── */
        .status-pill {
            display: inline-flex;
            align-items: center;
            gap: 2px;
            padding: 3px;
            border-radius: 8px;
            border: 1px solid var(--border);
            background: var(--muted);
        }

        .status-pill-btn {
            padding: 4px 14px;
            border-radius: 6px;
            font-size: 12px;
            font-weight: 600;
            cursor: pointer;
            border: none;
            background: transparent;
            color: var(--muted-fg);
            transition: all 0.15s;
            letter-spacing: 0.01em;
        }

        .status-pill-btn.pill-active {
            background: #16a34a;
            color: #ffffff;
            box-shadow: 0 1px 3px rgba(0, 0, 0, 0.2);
        }

        .status-pill-btn.pill-inactive {
            background: var(--muted-fg);
            color: #ffffff;
            box-shadow: 0 1px 3px rgba(0, 0, 0, 0.2);
        }

        /* ── Standard Buttons ── */
        .btn-primary {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            gap: 6px;
            padding: 8px 18px;
            border-radius: 8px;
            font-size: 13px;
            font-weight: 600;
            transition: all 0.2s;
            background: #f59e0b;
            /* amber-500 */
            color: #ffffff;
            border: none;
            cursor: pointer;
        }

        .btn-primary:hover {
            background: #fbbf24;
        }

        /* amber-400 */

        .btn-secondary {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            gap: 6px;
            padding: 8px 18px;
            border-radius: 8px;
            font-size: 13px;
            font-weight: 500;
            transition: all 0.2s;
            background: transparent;
            color: var(--muted-fg);
            border: 1px solid var(--border);
            cursor: pointer;
        }

        .btn-secondary:hover {
            border-color: #f59e0b;
            color: #f59e0b;
        }

        /* ── Standard Buttons (Minimal & Consistent) ── */
        .btn-primary {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            gap: 6px;
            padding: 6px 14px;
            border-radius: 8px;
            font-size: 12px;
            font-weight: 600;
            transition: all 0.2s;
            background: #f59e0b;
            /* amber-500 */
            color: #ffffff;
            border: none;
            cursor: pointer;
        }

        .btn-primary:hover {
            background: #fbbf24;
        }

        .btn-primary:active {
            transform: scale(0.96);
        }

        .btn-secondary {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            gap: 6px;
            padding: 6px 14px;
            border-radius: 8px;
            font-size: 12px;
            font-weight: 500;
            transition: all 0.2s;
            background: transparent;
            color: var(--muted-fg);
            border: 1px solid var(--border);
            cursor: pointer;
        }

        .btn-secondary:hover {
            border-color: #f59e0b;
            color: #f59e0b;
        }

        .btn-secondary:active {
            transform: scale(0.96);
        }

        .radio-tab {
            display: block;
        }

        .radio-tab input {
            display: none;
        }

        .radio-tab span {
            display: block;
            padding: 6px 14px;
            border-radius: 8px;
            border: 1px solid var(--border);
            font-size: 12px;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.2s;
            color: var(--muted-fg);
            background: var(--card);
            text-align: center;
        }

        .radio-tab input:checked+span {
            border-color: #f59e0b;
            background: #f59e0b;
            color: #ffffff;
            box-shadow: 0 4px 12px rgba(245, 158, 11, 0.2);
        }

        /* ── Sidebar transition ── */
        #left-sidebar {
            transition: width 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }

        #right-sidebar {
            transition: width 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }

        /* ── Sidebar nav items ── */
        .step-nav-item {
            display: flex;
            align-items: center;
            gap: 8px;
            padding: 6px 8px;
            border-radius: 6px;
            cursor: pointer;
            transition: all 0.12s;
            color: var(--muted-fg);
        }

        .step-nav-item:hover {
            background: var(--sidebar-item-hover);
            color: var(--foreground);
        }

        .step-nav-item.active {
            background: var(--sidebar-item-active-bg);
            color: var(--sidebar-item-active-fg);
        }

        .step-nav-item.active .step-label {
            color: inherit;
            font-weight: 600;
        }

        .step-nav-item.active .nav-icon {
            opacity: 1;
        }

        .nav-icon {
            width: 15px;
            height: 15px;
            opacity: 0.5;
            flex-shrink: 0;
        }

        .step-nav-item.active .nav-icon {
            opacity: 1;
        }

        .step-nav-item:hover .nav-icon {
            opacity: 1;
        }

        /* ── Sidebar section divider ── */
        .sidebar-section-label {
            font-size: 10px;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.08em;
            color: var(--sidebar-section-fg);
            padding: 6px 8px 4px;
        }

        .sidebar-divider {
            height: 1px;
            background: var(--border);
            margin: 8px 4px;
        }

        /* ── YAML Syntax highlight ── */
        .y-k {
            color: #7dd3fc;
        }

        .y-s {
            color: #86efac;
        }

        .y-n {
            color: #fca5a5;
        }

        .y-b {
            color: #d8b4fe;
        }

        .y-c {
            color: #475569;
            font-style: italic;
        }

        .light .y-k,
        :root .y-k {
            color: #0369a1;
        }

        .light .y-s,
        :root .y-s {
            color: #166534;
        }

        .light .y-n,
        :root .y-n {
            color: #dc2626;
        }

        .light .y-b,
        :root .y-b {
            color: #7c3aed;
        }

        .light .y-c,
        :root .y-c {
            color: #94a3b8;
        }

        .dark .y-k {
            color: #7dd3fc;
        }

        .dark .y-s {
            color: #86efac;
        }

        .dark .y-n {
            color: #fca5a5;
        }

        .dark .y-b {
            color: #d8b4fe;
        }

        .dark .y-c {
            color: #475569;
        }

        /* ── Fade-in animation ── */
        .step-panel {
            animation: fadeUp 0.18s ease both;
        }

        @keyframes fadeUp {
            from {
                opacity: 0;
                transform: translateY(6px);
            }

            to {
                opacity: 1;
                transform: none;
            }
        }

        /* ── Form focus ring ── */
        input:focus,
        select:focus,
        textarea:focus {
            outline: none;
            box-shadow: 0 0 0 2px rgba(10, 10, 10, 0.15);
        }

        .dark input:focus,
        .dark select:focus,
        .dark textarea:focus {
            box-shadow: 0 0 0 2px rgba(237, 237, 237, 0.15);
        }

        /* ── Chip ── */
        .chip {
            display: inline-flex;
            align-items: center;
            gap: 4px;
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 11px;
            font-family: "IBM Plex Mono", monospace;
        }

        /* ── Tag remove btn ── */
        .tag-x:hover {
            color: #ef4444;
        }
    </style>
</head>

<body style="background: var(--background); color: var(--foreground)" class="h-screen select-none">
    <div class="flex flex-col h-screen">
        <!-- HEADER -->
        <header class="flex items-center gap-3 px-4 h-12 shrink-0 z-50"
            style="border-bottom: 1px solid var(--border); background: var(--card)">
            <button id="btn-left-collapse" title="Toggle sidebar" class="p-1.5 rounded transition-colors"
                style="color: var(--muted-fg)" onmouseover="this.style.background='var(--muted)'"
                onmouseout="this.style.background=''">
                <i data-lucide="panel-left" style="width: 16px; height: 16px"></i>
            </button>
            <div class="flex items-center gap-2">
                <span class="font-bold text-sm tracking-tight" style="color: var(--foreground)">Axon</span>
                <span class="text-[10px] font-semibold px-1.5 py-0.5 rounded uppercase tracking-wider"
                    style="background: var(--muted); color: var(--muted-fg)">YAML Wizard</span>
            </div>
            <div class="h-4 w-px mx-1" style="background: var(--border)"></div>
            <span id="pipeline-title" class="text-sm" style="color: var(--muted-fg)">Untitled Pipeline</span>

            <div class="ml-auto flex items-center gap-2">
                <!-- Browse Pipelines -->
                <button onclick="openBrowsePipelines()" title="Browse Pipelines"
                    class="p-1.5 rounded transition-colors text-xs flex items-center gap-1.5"
                    style="color: var(--muted-fg)" onmouseover="this.style.background='var(--muted)'"
                    onmouseout="this.style.background=''">
                    <i data-lucide="folder-search" style="width: 15px; height: 15px"></i>
                    Browse
                </button>
                <div class="h-4 w-px mx-1" style="background: var(--border)"></div>
                <!-- Theme toggle -->
                <button id="btn-theme" title="Toggle light/dark" class="p-1.5 rounded transition-colors text-sm"
                    style="color: var(--muted-fg)" onmouseover="this.style.background='var(--muted)'"
                    onmouseout="this.style.background=''">
                    <i data-lucide="sun" id="theme-icon-sun" style="width: 15px; height: 15px"></i>
                    <i data-lucide="moon" id="theme-icon-moon" style="width: 15px; height: 15px; display: none"></i>
                </button>
                <div class="h-4 w-px mx-1" style="background: var(--border)"></div>
                <label class="flex items-center gap-1.5 text-xs cursor-pointer transition-colors"
                    style="color: var(--muted-fg)">
                    <i data-lucide="upload" style="width: 14px; height: 14px"></i>
                    Upload YAML
                    <input type="file" id="upload-input" accept=".yaml,.yml" class="hidden" />
                </label>
                <button onclick="resetAll()"
                    class="btn-secondary !text-[#ef4444] !border-[#ef4444] hover:!bg-red-50 dark:hover:!bg-red-950/20">
                    Reset Pipeline
                </button>
                <button id="btn-right-collapse" class="p-1.5 rounded transition-colors" style="color: var(--muted-fg)"
                    onmouseover="this.style.background='var(--muted)'" onmouseout="this.style.background=''">
                    <i data-lucide="panel-right" style="width: 16px; height: 16px"></i>
                </button>
            </div>
        </header>

        <div class="flex flex-1 overflow-hidden">
            <!-- LEFT SIDEBAR -->
            <aside id="left-sidebar" class="w-52 shrink-0 overflow-hidden flex flex-col"
                style="border-right: 1px solid var(--border); background: var(--sidebar-bg)">
                <div class="flex-1 overflow-y-auto py-3 px-2" id="sidebar-inner">
                    <div class="sidebar-section-label">Configuration</div>
                    <div id="step-nav"></div>

                    <div class="sidebar-divider"></div>
                    <div class="sidebar-section-label">Output</div>
                    <div onclick="goStep(9)" class="step-nav-item" id="nav-step-9">
                        <i data-lucide="rocket" class="nav-icon"></i>
                        <div class="min-w-0">
                            <div class="text-xs step-label truncate">Export</div>
                        </div>
                    </div>
                </div>
                <div class="p-3" style="border-top: 1px solid var(--border)">
                    <button onclick="resetAll()"
                        class="btn-secondary w-full justify-start !text-[#ef4444] !border-transparent hover:!border-[#ef4444]">
                        <i data-lucide="rotate-ccw" style="width: 14px; height: 14px"></i>
                        Reset Factory
                    </button>
                </div>
            </aside>

            <!-- MAIN CONTENT -->
            <main class="flex-1 overflow-y-auto" id="main-content" style="background: var(--background)">
                <div id="step-content" class="max-w-2xl mx-auto px-6 py-6"></div>
            </main>

            <!-- RIGHT SIDEBAR - YAML PREVIEW -->
            <aside id="right-sidebar" class="w-80 shrink-0 flex flex-col overflow-hidden"
                style="border-left: 1px solid var(--border); background: var(--card)">
                <div class="flex items-center justify-between px-4 h-10 shrink-0"
                    style="border-bottom: 1px solid var(--border)">
                    <div class="flex items-center gap-2">
                        <span class="w-2 h-2 rounded-full bg-green-400 animate-pulse"></span>
                        <span class="text-[11px] font-semibold uppercase tracking-wider"
                            style="color: var(--muted-fg)">Live YAML</span>
                    </div>
                    <div class="flex gap-1.5">
                        <button onclick="copyYAML()" class="btn-secondary">
                            <i data-lucide="copy" style="width: 13px; height: 13px; display: inline"></i> Copy
                        </button>
                        <button onclick="downloadYAML()" class="btn-primary">
                            <i data-lucide="download" style="width: 13px; height: 13px; display: inline"></i> .yaml
                        </button>
                    </div>
                </div>
                <div id="yaml-output"
                    class="flex-1 overflow-auto p-4 font-mono text-[11px] leading-relaxed whitespace-pre"
                    style="color: var(--muted-fg)"></div>
            </aside>
        </div>
        <!-- end flex -->
    </div>
    <!-- end app -->

    <!-- MODAL -->
    <div id="modal-overlay"
        class="fixed inset-0 bg-black/60 z-[100] hidden items-center justify-center backdrop-blur-sm">
        <div class="rounded-xl w-full max-w-4xl max-h-[85vh] flex flex-col shadow-2xl"
            style="background: var(--card); border: 1px solid var(--border); animation: fadeUp 0.15s ease both">
            <div class="flex items-center justify-between px-5 py-4 shrink-0"
                style="border-bottom: 1px solid var(--border)">
                <span class="font-semibold text-sm" id="modal-title" style="color: var(--foreground)">Add</span>
                <button onclick="closeModal()" class="p-1 rounded transition-colors text-lg leading-none"
                    style="color: var(--muted-fg)" onmouseover="this.style.color='var(--foreground)'"
                    onmouseout="this.style.color='var(--muted-fg)'">
                    ×
                </button>
            </div>
            <div class="overflow-y-auto flex-1 px-5 py-4" id="modal-body"></div>
            <div class="flex justify-end gap-2 px-5 py-3 shrink-0" style="border-top: 1px solid var(--border)">
                <button onclick="closeModal()" class="btn-secondary">Cancel</button>
                <button id="modal-save" class="btn-primary">Save</button>
            </div>
        </div>
    </div>

    <!-- TOAST -->
    <div id="toast-container"
        class="fixed top-6 left-1/2 -translate-x-1/2 z-[200] flex flex-col gap-2 items-center pointer-events-none">
    </div>

    <style>
        /* nav item styles now defined in head style block via CSS variables; this removes the old duplicate */
        .step-nav-item.done .step-dot {
            background: #22c55e;
        }

        /* Form elements */
        .form-input {
            width: 100%;
            padding: 7px 10px;
            border-radius: 6px;
            font-size: 13px;
            border: 1px solid var(--border);
            transition: all 0.15s;
            font-family: "Inter", sans-serif;
            background: var(--card);
            color: var(--foreground);
        }

        .form-input:hover {
            border-color: var(--muted-fg);
        }

        .form-input:focus {
            border-color: var(--foreground);
        }

        .form-input::placeholder,
        textarea.form-input::placeholder {
            color: var(--muted-fg);
            opacity: 0.4;
        }

        .form-label {
            display: flex;
            align-items: center;
            gap: 4px;
            font-size: 11px;
            font-weight: 600;
            letter-spacing: 0.3px;
            margin-bottom: 5px;
            text-transform: uppercase;
            color: var(--muted-fg);
        }

        .req {
            color: #ef4444;
        }

        .form-hint {
            font-size: 11px;
            margin-top: 4px;
            font-family: "IBM Plex Mono", monospace;
            color: var(--muted-fg);
            opacity: 0.7;
        }

        .form-group {
            margin-bottom: 1.25rem;
        }

        .card {
            border-radius: 10px;
            border: 1px solid var(--border);
            padding: 20px;
            margin-bottom: 14px;
            background: var(--card);
            color: var(--card-foreground);
        }

        .card-title {
            font-size: 12px;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.8px;
            margin-bottom: 16px;
            display: flex;
            align-items: center;
            gap: 8px;
            color: var(--muted-fg);
        }

        .item-row {
            display: flex;
            align-items: center;
            gap: 10px;
            padding: 10px 12px;
            border-radius: 8px;
            border: 1px solid var(--border);
            margin-bottom: 6px;
            background: var(--muted);
        }

        .item-row:hover {
            border-color: var(--foreground);
        }

        .empty-box {
            text-align: center;
            padding: 24px;
            border-radius: 8px;
            border: 1px dashed var(--border);
            color: var(--muted-fg);
        }

        .divider {
            height: 1px;
            margin: 16px 0;
            background: var(--border);
        }

        /* Tag input */
        .tags-wrap {
            display: flex;
            flex-wrap: wrap;
            gap: 5px;
            align-items: center;
            padding: 6px 10px;
            border-radius: 6px;
            border: 1px solid var(--border);
            min-height: 38px;
            cursor: text;
            background: var(--card);
        }

        .tags-wrap:focus-within {
            border-color: var(--foreground);
        }

        .tag-input-el {
            background: transparent;
            border: none;
            outline: none;
            font-size: 13px;
            min-width: 80px;
            flex: 1;
            font-family: "Inter", sans-serif;
            color: var(--foreground);
        }

        /* Radio tabs */
        .radio-tab input {
            display: none;
        }

        .radio-tab label {
            display: block;
            padding: 8px 18px;
            border-radius: 8px;
            border: 1px solid var(--border);
            font-size: 13px;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.2s;
            color: var(--muted-fg);
            background: var(--card);
        }

        .radio-tab input:checked+label {
            border-color: #f59e0b;
            background: #f59e0b;
            color: #ffffff;
            box-shadow: 0 4px 12px rgba(245, 158, 11, 0.2);
        }

        /* Multi-select dropdown */
        .ms-wrap {
            position: relative;
        }

        .ms-chips {
            display: flex;
            flex-wrap: wrap;
            gap: 5px;
            align-items: center;
            padding: 6px 10px;
            border-radius: 6px;
            border: 1px solid var(--border);
            min-height: 38px;
            cursor: pointer;
            background: var(--card);
        }

        .ms-chips:focus {
            outline: none;
            border-color: var(--foreground);
        }

        .ms-dropdown {
            position: absolute;
            top: calc(100% + 4px);
            left: 0;
            right: 0;
            border-radius: 8px;
            border: 1px solid var(--border);
            z-index: 200;
            max-height: 160px;
            overflow-y: auto;
            box-shadow: 0 8px 24px rgba(0, 0, 0, 0.3);
            background: var(--card);
        }

        .ms-item {
            padding: 7px 12px;
            font-size: 13px;
            cursor: pointer;
            display: flex;
            align-items: center;
            gap: 8px;
            color: var(--foreground);
        }

        .ms-item:hover {
            background: var(--muted);
        }

        .ms-item.sel {
            color: var(--foreground);
            font-weight: 600;
        }

        /* Cron presets */
        .cron-preset {
            font-size: 11px;
            padding: 3px 8px;
            border-radius: 4px;
            border: 1px solid var(--border);
            cursor: pointer;
            transition: all 0.12s;
            font-family: "IBM Plex Mono", monospace;
            color: var(--muted-fg);
        }

        .cron-preset:hover {
            border-color: var(--foreground);
            color: var(--foreground);
        }

        /* Status toggle - now replaced by .status-pill in head styles */
        /* Col builder */
        .col-grid {
            display: grid;
            grid-template-columns: 1fr 90px 85px 85px 24px;
            gap: 6px;
            align-items: center;
        }

        .col-grid-hdr {
            font-size: 10px;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.5px;
        }

        .dark .col-grid-hdr {
            color: #334155;
        }

        .col-grid-hdr {
            color: #cbd5e1;
        }
    </style>

    <script>
        // ═══════════════ STATE ═══════════════
        const S = {
            step: 0,
            path: "",
            pipeline: { name: "", version: "1.0.0", owner: "", description: "", status: "active" },
            resources: [],
            io_managers: [],
            assets: [],
            jobs: [],
            schedules: [],
            sensors: [],
            alerts: [],
            run_monitor: { enabled: false, name: "axon_run_monitor", status: "active", interval_seconds: 60 },
            storage_cleanup: {
                enabled: false,
                name: "axon_storage_cleanup",
                status: "active",
                days_old: 7,
                cron: "0 2 * * *",
                directories: ["/tmp/axon_storage"],
            },
            error_policy: {
                enabled: false,
                status: "active",
                sla_seconds: 10800,
                max_retries: 3,
                backoff_seconds: 60,
            },
            shared: { resources: [], io_managers: [] },
            is_shared: false,
        };

        let uid = 1,
            modalFn = null;
        const id = () => `i${uid++}`;

        function showToast(msg, type = "info") {
            const container = document.getElementById("toast-container");
            const t = document.createElement("div");
            t.className = `px-4 py-2 rounded-lg shadow-xl border text-sm font-medium flex items-center gap-2 animate-fadeUp pointer-events-auto transition-all duration-300 transform translate-y-0 opacity-100`;
            const bg =
                type === "error"
                    ? "bg-red-600 border-red-500 text-white"
                    : "bg-white dark:bg-slate-800 border-slate-200 dark:border-slate-700 dark:text-white text-slate-900";
            t.className += ` ${bg}`;
            const icon = type === "error" ? "alert-circle" : "info";
            t.innerHTML = `<i data-lucide="${icon}" style="width:16px;height:16px"></i><span>${msg}</span>`;
            container.appendChild(t);
            lucide.createIcons();
            setTimeout(() => {
                t.style.opacity = "0";
                t.style.transform = "translateY(-10px)";
                setTimeout(() => t.remove(), 300);
            }, 3000);
        }

        function saveS() {
            localStorage.setItem("axon_wizard_state", JSON.stringify(S));
        }
        function loadS() {
            const saved = localStorage.getItem("axon_wizard_state");
            if (saved) {
                try {
                    const data = JSON.parse(saved);
                    Object.assign(S, data);
                    uid = 1;
                    const allItems = [
                        ...S.resources,
                        ...S.io_managers,
                        ...S.assets,
                        ...S.jobs,
                        ...S.schedules,
                        ...S.sensors,
                        ...S.alerts,
                    ];
                    allItems.forEach((x) => {
                        if (x.id && x.id.startsWith("i")) {
                            const n = parseInt(x.id.substring(1));
                            if (n >= uid) uid = n + 1;
                        }
                    });

                    // Restore title immediately
                    const titleEl = document.getElementById("pipeline-title");
                    if (titleEl && S.pipeline.name) titleEl.textContent = S.pipeline.name;
                } catch (e) {
                    console.error("Failed to load state", e);
                }
            }
        }

        function resetAll() {
            if (confirm("Are you sure you want to reset the entire pipeline configuration? All progress will be lost.")) {
                localStorage.removeItem("axon_wizard_state");
                location.reload();
            }
        }

        async function loadShared() {
            try {
                const res = await fetch("/api/shared");
                const data = await res.json();
                if (data.content) {
                    const p = jsyaml.load(data.content);
                    if (p) {
                        const resList = [];
                        if (p.resources) {
                            ["database", "file", "notification"].forEach((cat) => {
                                if (p.resources[cat]) {
                                    Object.keys(p.resources[cat]).forEach((name) => {
                                        resList.push(`${cat}.${name}`);
                                    });
                                }
                            });
                        }
                        const ioList = p.io_managers ? Object.keys(p.io_managers) : [];
                        const alerts = p.alerts || [];
                        S.shared = {
                            resources: resList,
                            io_managers: ioList,
                            alerts: alerts,
                            run_monitor: p.run_monitor || null,
                            storage_cleanup: p.storage_cleanup || null,
                            error_policy: p.error_policy || null,
                        };
                        // Pre-populate Advanced if current state is default/disabled
                        if (!S.run_monitor.enabled && S.shared.run_monitor)
                            S.run_monitor = {
                                ...S.run_monitor,
                                ...S.shared.run_monitor,
                                enabled: true,
                                status: S.shared.run_monitor.status || "active",
                            };
                        if (!S.storage_cleanup.enabled && S.shared.storage_cleanup)
                            S.storage_cleanup = {
                                ...S.storage_cleanup,
                                ...S.shared.storage_cleanup,
                                enabled: true,
                                status: S.shared.storage_cleanup.status || "active",
                            };
                        if (!S.error_policy.enabled && S.shared.error_policy)
                            S.error_policy = {
                                ...S.error_policy,
                                ...S.shared.error_policy,
                                enabled: true,
                                status: S.shared.error_policy.status || "active",
                            };
                    }
                }
            } catch (e) {
                console.error("Failed to load shared config", e);
            }
        }

        // Tag stores
        const TS = {},
            MS = {},
            MSO = {};
        function setTS(k, v) {
            TS[k] = [...v];
            saveS();
        }
        function getTS(k) {
            return TS[k] || [];
        }
        function setMS(k, v, opts) {
            MS[k] = [...v];
            MSO[k] = opts || [];
            saveS();
        }
        function getMS(k) {
            return MS[k] || [];
        }

        // ═══════════════ STEP CONFIG ═══════════════
        const STEPS = [
            { label: "Identity", sub: "Pipeline name & metadata", lucide: "hash", badge: null, restricted: true },
            {
                label: "Resources",
                sub: "Databases, files & email",
                lucide: "database",
                badge: "resources",
                restricted: false,
            },
            {
                label: "IO Managers",
                sub: "Data transport strategy",
                lucide: "layers",
                badge: "io_managers",
                restricted: false,
            },
            { label: "Assets", sub: "Sources & targets", lucide: "package", badge: "assets", restricted: true },
            { label: "Jobs", sub: "Execution groups", lucide: "briefcase", badge: "jobs", restricted: true },
            { label: "Schedules", sub: "Cron triggers", lucide: "calendar", badge: "schedules", restricted: true },
            { label: "Sensors", sub: "Event triggers", lucide: "radio", badge: "sensors", restricted: true },
            { label: "Alerts", sub: "Notifications", lucide: "bell", badge: "alerts", restricted: false },
            {
                label: "Advanced",
                sub: "Monitor, cleanup & retries",
                lucide: "settings",
                badge: null,
                restricted: false,
            },
        ];

        // ═══════════════ SIDEBAR NAV ═══════════════
        function buildNav() {
            const nav = document.getElementById("step-nav");
            const advCount = [S.run_monitor.enabled, S.storage_cleanup.enabled, S.error_policy.enabled].filter(
                Boolean
            ).length;
            nav.innerHTML = STEPS.map((s, i) => {
                const isRestricted = S.is_shared && s.restricted;
                const badgeCount = s.badge ? S[s.badge].length : s.label === "Advanced" ? advCount : null;
                return `
    <div class="step-nav-item ${S.step === i ? "active" : ""} ${isRestricted ? "opacity-40 cursor-not-allowed" : ""}" 
         onclick="${isRestricted ? `showToast('${s.label} is disabled for shared configurations', 'info')` : `goStep(${i})`}" 
         data-step="${i}">
      <i data-lucide="${s.lucide}" class="nav-icon"></i>
      <div class="min-w-0 flex-1">
        <div class="text-xs truncate step-label flex items-center justify-between">
          <span>${s.label}</span>
          ${badgeCount !== null ? `<span class="ml-1 text-[10px] font-mono badge-${s.badge || "adv"}" style="opacity:0.5">(${badgeCount})</span>` : ""}
          ${isRestricted ? '<i data-lucide="lock" style="width:10px;height:10px;opacity:0.5"></i>' : ""}
        </div>
      </div>
    </div>`;
            }).join("");

            // Update export step active state
            const exportItem = document.getElementById("nav-step-9");
            if (exportItem) {
                if (S.step === 9) exportItem.classList.add("active");
                else exportItem.classList.remove("active");
            }
            lucide.createIcons();
        }

        function goStep(n) {
            S.step = n;
            buildNav();
            renderStep();
            updateYAML();
        }

        // ═══════════════ FORM PRIMITIVES ═══════════════
        function fld(
            label,
            id,
            type = "text",
            val = "",
            placeholder = "",
            tip = "",
            required = false,
            cls = "",
            attrs = ""
        ) {
            const r = required ? `<span class="req">*</span>` : "";
            const tipAttr = tip ? `data-tip="${tip.replace(/"/g, "'")}"` : "";
            if (type === "textarea")
                return `<div class="form-group ${cls}"><label class="form-label" ${tipAttr}>${label}${r}${tip ? `<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>` : ""}</label><textarea class="form-input font-mono text-xs" id="${id}" rows="3" placeholder="${placeholder}" ${attrs}>${esc(val)}</textarea>${tip ? `<div class="form-hint">${tip.split("\n")[0]}</div>` : ""}</div>`;
            if (type === "select") return ""; // handled separately
            return `<div class="form-group ${cls}"><label class="form-label" ${tipAttr}>${label}${r}${tip ? `<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>` : ""}</label><input class="form-input ${type === "number" ? "font-mono" : ""}" type="${type}" id="${id}" value="${esc(val)}" placeholder="${placeholder}" ${attrs}></div>`;
        }

        function sel(label, iid, opts, val = "", tip = "", required = false, cls = "") {
            const r = required ? `<span class="req">*</span>` : "";
            const tipAttr = tip ? `data-tip="${tip.replace(/"/g, "'")}"` : "";
            const options = opts
                .map((o) => {
                    const v = typeof o === "string" ? o : o.v,
                        l = typeof o === "string" ? o : o.l;
                    return `<option value="${esc(v)}"${v === val ? " selected" : ""}>${esc(l)}</option>`;
                })
                .join("");
            return `<div class="form-group ${cls}"><label class="form-label" ${tipAttr}>${label}${r}${tip ? `<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>` : ""}</label><select class="form-input cursor-pointer" id="${iid}">${options}</select></div>`;
        }

        function statusToggle(val = "active", iid = "st") {
            const isActive = val === "active";
            return `<div class="form-group"><label class="form-label" data-tip="active: pipeline is registered normally. inactive: entire file is skipped at load — no assets, jobs, schedules or sensors created">Status<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg></label>
    <div class="status-toggle-wrap"><label class="flex items-center gap-2 cursor-pointer w-fit">
      <div class="relative w-9 h-5">
        <input type="checkbox" id="${iid}" class="absolute opacity-0 w-0 h-0" ${isActive ? "checked" : ""}
          onchange="document.getElementById('${iid}_lbl').textContent=this.checked?'Active':'Inactive'">
        <div class="toggle-track w-9 h-5 rounded-full dark:bg-slate-700 bg-slate-200 border dark:border-slate-600 border-slate-300 absolute inset-0 flex items-center">
          <div class="toggle-thumb w-3.5 h-3.5 rounded-full bg-white shadow ml-0.5"></div>
        </div>
      </div>
      <span class="text-xs dark:text-slate-400 text-slate-500" id="${iid}_lbl">${isActive ? "Active" : "Inactive"}</span>
    </label></div>
  </div>`;
        }
        function setStatus(iid, v) {
            const el = document.getElementById(iid);
            if (el) el.checked = v === "active";
            const lbl = document.getElementById(iid + "_lbl");
            if (lbl) lbl.textContent = v === "active" ? "Active" : "Inactive";
        }
        function getStatus(iid) {
            const el = document.getElementById(iid);
            return el && el.checked ? "active" : "inactive";
        }

        function boolToggle(label, iid, checked = false, tip = "") {
            return `<div class="form-group"><label class="form-label" ${tip ? `data-tip="${tip.replace(/"/g, "'")}"` : ""}>${label}${tip ? `<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>` : ""}</label>
    <label class="flex items-center gap-2 cursor-pointer w-fit">
      <div class="relative w-9 h-5">
        <input type="checkbox" id="${iid}" class="absolute opacity-0 w-0 h-0" ${checked ? "checked" : ""}>
        <div class="toggle-track w-9 h-5 rounded-full dark:bg-slate-700 bg-slate-200 border dark:border-slate-600 border-slate-300 absolute inset-0 flex items-center">
          <div class="toggle-thumb w-3.5 h-3.5 rounded-full bg-white shadow ml-0.5"></div>
        </div>
      </div>
      <span class="text-xs dark:text-slate-400 text-slate-500" id="${iid}_lbl">${checked ? "Enabled" : "Disabled"}</span>
    </label>
  </div>`;
        }
        function bindToggle(iid) {
            const el = document.getElementById(iid);
            if (!el) return;
            el.addEventListener("change", function () {
                const lbl = document.getElementById(iid + "_lbl");
                if (lbl) lbl.textContent = this.checked ? "Enabled" : "Disabled";
            });
        }

        function tagsInput(label, iid, vals = [], tip = "", placeholder = "Type and press Enter") {
            setTS(iid, vals);
            return `<div class="form-group"><label class="form-label" ${tip ? `data-tip="${tip.replace(/"/g, "'")}"` : ""}>${label}${tip ? `<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>` : ""}</label>
    <div class="tags-wrap" id="tw_${iid}" onclick="document.getElementById('ti_${iid}').focus()">
      ${vals.map((v) => `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-blue-400 text-blue-600">${esc(v)}<button type="button" class="tag-x ml-1 dark:text-slate-500 text-slate-400 hover:text-red-400" onclick="removeTag('${iid}','${esc(v)}')">×</button></span>`).join("")}
      <input class="tag-input-el" id="ti_${iid}" placeholder="${vals.length ? "" : placeholder}" onkeydown="addTag(event,'${iid}')">
    </div>
  </div>`;
        }
        function addTag(e, iid) {
            if (e.key !== "Enter" && e.key !== ",") return;
            e.preventDefault();
            const inp = document.getElementById("ti_" + iid);
            const v = inp.value.trim().replace(/,$/, "");
            if (!v) return;
            TS[iid] = TS[iid] || [];
            if (!TS[iid].includes(v)) {
                TS[iid].push(v);
                reRenderTags(iid);
            }
            inp.value = "";
        }
        function removeTag(iid, v) {
            TS[iid] = (TS[iid] || []).filter((x) => x !== v);
            reRenderTags(iid);
        }
        function reRenderTags(iid) {
            const wrap = document.getElementById("tw_" + iid);
            if (!wrap) return;
            const inp = wrap.querySelector(".tag-input-el").outerHTML;
            wrap.innerHTML =
                TS[iid]
                    .map(
                        (v) =>
                            `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-blue-400 text-blue-600">${esc(v)}<button type="button" class="tag-x ml-1 dark:text-slate-500 text-slate-400" onclick="removeTag('${iid}','${esc(v)}')">×</button></span>`
                    )
                    .join("") + inp;
            document.getElementById("ti_" + iid).addEventListener("keydown", (e) => addTag(e, iid));
        }

        function multiSel(label, iid, opts, vals = [], tip = "") {
            setMS(iid, vals, opts);
            return `<div class="form-group"><label class="form-label" ${tip ? `data-tip="${tip.replace(/"/g, "'")}"` : ""}>${label}${tip ? `<svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>` : ""}</label>
    <div class="ms-wrap"><div class="ms-chips" id="ms_${iid}" tabindex="0" onfocus="showMS('${iid}')" onblur="hideMS('${iid}',500)">
      ${vals.map((v) => `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-amber-400 text-amber-600">${esc(v)}<button type="button" class="tag-x ml-1" onclick="removeMS('${iid}','${esc(v)}');event.stopPropagation()">×</button></span>`).join("") || `<span class="text-xs dark:text-slate-600 text-slate-300">Click to select…</span>`}
    </div><div class="ms-dropdown hidden" id="msd_${iid}">${opts
                    .filter((o) => !vals.includes(o))
                    .map((o) => `<div class="ms-item" onclick="addMS('${iid}','${esc(o)}')">${esc(o)}</div>`)
                    .join("") || '<div class="ms-item dark:text-slate-500 text-slate-300">No options yet</div>'
                }</div></div>
  </div>`;
        }
        function showMS(iid) {
            const d = document.getElementById("msd_" + iid);
            if (d) d.classList.remove("hidden");
        }
        function hideMS(iid, delay = 0) {
            setTimeout(() => {
                const d = document.getElementById("msd_" + iid);
                if (d) d.classList.add("hidden");
            }, delay);
        }
        function addMS(iid, v) {
            if (!MS[iid]) MS[iid] = [];
            if (!MS[iid].includes(v)) {
                MS[iid].push(v);
                reRenderMS(iid);
            }
        }
        function removeMS(iid, v) {
            MS[iid] = (MS[iid] || []).filter((x) => x !== v);
            reRenderMS(iid);
        }
        function reRenderMS(iid) {
            const wrap = document.getElementById("ms_" + iid);
            const drop = document.getElementById("msd_" + iid);
            if (!wrap) return;
            const opts = MSO[iid] || [];
            const sel = MS[iid] || [];
            const avail = opts.filter((o) => !sel.includes(o));
            wrap.innerHTML =
                sel
                    .map(
                        (v) =>
                            `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-amber-400 text-amber-600">${esc(v)}<button type="button" class="tag-x ml-1" onclick="removeMS('${iid}','${esc(v)}');event.stopPropagation()">×</button></span>`
                    )
                    .join("") || `<span class="text-xs dark:text-slate-600 text-slate-300">Click to select…</span>`;
            if (drop)
                drop.innerHTML =
                    avail
                        .map((o) => `<div class="ms-item" onclick="addMS('${iid}','${esc(o)}')">${esc(o)}</div>`)
                        .join("") || '<div class="ms-item dark:text-slate-500 text-slate-300">No options</div>';
        }

        function radioGroup(iid, opts, val) {
            return `<div class="flex flex-wrap gap-1.5">${opts.map((o) => `<label class="radio-tab"><input type="radio" name="${iid}" value="${o.v}" ${o.v === val ? "checked" : ""}><label for="" style="display:contents">${o.l}</label></label>`).join("")}</div>`;
        }
        function getRadio(name) {
            const el = document.querySelector(`input[name="${name}"]:checked`);
            return el ? el.value : "";
        }

        function esc(s) {
            return String(s || "")
                .replace(/&/g, "&amp;")
                .replace(/"/g, "&quot;")
                .replace(/</g, "&lt;")
                .replace(/>/g, "&gt;");
        }

        // ═══════════════ STEP RENDERERS ═══════════════
        function renderStep() {
            const el = document.getElementById("step-content");
            el.innerHTML = "";
            const fns = [step0, step1, step2, step3, step4, step5, step6, step7, step8, step9];
            el.innerHTML = `<div class="step-panel">${fns[S.step]()}</div>`;
            bindStepEvents(S.step);
        }

        // header helper
        function stepHeader(title, hl, desc) {
            return `<div class="mb-6"><h1 class="text-2xl font-bold dark:text-white text-slate-900 mb-1">${title} <span class="text-amber-500">${hl}</span></h1><p class="text-sm dark:text-slate-400 text-slate-500">${desc}</p></div>`;
        }
        function navBtns(prev, next, prevStep, nextStep, saveFn = "") {
            return `<div class="flex items-center gap-3 mt-8 pt-5 border-t dark:border-slate-800 border-slate-100">
    ${prev !== false ? `<button class="btn-secondary" onclick="${saveFn ? saveFn + ";" : ""}goStep(${prevStep})">← ${prev}</button>` : ""}
    <div class="flex-1"></div>
    ${next !== false ? `<button class="btn-primary" onclick="${saveFn ? saveFn + ";" : ""}goStep(${nextStep})">${next} →</button>` : ""}
  </div>`;
        }

        // STEP 0 - PIPELINE
        function step0() {
            const p = S.pipeline;
            return (
                stepHeader(
                    "Pipeline",
                    "Identity",
                    "Set the pipeline name and metadata. The name becomes the Dagster group_name for all assets."
                ) +
                `
  <div class="card">
    <div class="card-title"><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><line x1="4" x2="20" y1="9" y2="9"/><line x1="4" x2="20" y1="15" y2="15"/><line x1="10" x2="8" y1="3" y2="21"/><line x1="16" x2="14" y1="3" y2="21"/></svg>Identity</span></div>
    <div class="grid grid-cols-2 gap-4">
      ${fld("name", "p_name", "text", p.name, "employee_etl", "Unique identifier across all pipeline files.", true, "", 'oninput="savePipeline()"')}
      ${fld("version", "p_ver", "text", p.version, "1.0.0", "Semantic version of the pipeline.")}
    </div>
    <div class="grid grid-cols-2 gap-4 mt-4">
      ${fld("owner", "p_owner", "text", p.owner, "data-team", "Team or individual responsible for this pipeline.\nShown in the Dagster UI as asset metadata.")}
      ${statusToggle(p.status, "p_st")}
    </div>
    <div class="mt-4">
      ${fld("description", "p_desc", "textarea", p.description, "Extracts employee data from Oracle HR into the analytics warehouse", "Human-readable description shown in the Dagster UI asset graph and lineage view.")}

    </div>
  </div>
  ${navBtns(false, false, 0, 1, "savePipeline()")}
  <div class="flex justify-end mt-4">
    <button class="btn-primary" onclick="savePipeline();goStep(1)">Next: Resources →</button>
  </div>`
            );
        }
        function savePipeline() {
            S.pipeline = {
                name: v("p_name"),
                version: v("p_ver") || "1.0.0",
                owner: v("p_owner"),
                description: v("p_desc"),
                status: getStatus("p_st"),
            };
            document.getElementById("pipeline-title").textContent = S.pipeline.name || "Untitled Pipeline";
            updateYAML();
        }

        // STEP 1 - RESOURCES
        function step1() {
            const items = S.resources.length
                ? S.resources.map((r) => resourceRow(r)).join("")
                : emptyBox("No resources yet. Add a database, file, or notification resource.");
            return (
                stepHeader(
                    "Data",
                    "Resources",
                    "Define connections. Referenced as dot-notation: database.db_oracle_hr, file.shared_csv, notification.email_alerts"
                ) +
                `
  <div class="card">
    <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14c0 1.66 4.03 3 9 3s9-1.34 9-3V5"/><path d="M3 12c0 1.66 4.03 3 9 3s9-1.34 9-3"/></svg>Resources</span></span><button onclick="openAddResource()" class="btn-primary">+ Add Resource</button></div>
    <div id="res-list">${items}</div>
  </div>
  ${navBtns("Back", "IO Managers", 0, 2)}`
            );
        }
        function resourceRow(r) {
            const icon =
                r.category === "database"
                    ? '<span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14c0 1.66 4.03 3 9 3s9-1.34 9-3V5"/><path d="M3 12c0 1.66 4.03 3 9 3s9-1.34 9-3"/></svg></span>'
                    : r.category === "file"
                        ? '<span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/></svg></span>'
                        : '<span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="20" height="16" x="2" y="4" rx="2"/><path d="m22 7-8.97 5.7a1.94 1.94 0 0 1-2.06 0L2 7"/></svg></span>';
            const dot = `${r.category}.${r.name}`;
            const meta =
                r.category === "database" ? r.db_type : r.category === "file" ? r.config.file_type : "email";
            return `<div class="item-row transition-colors">
    ${icon}
    <div class="flex-1 min-w-0">
      <div class="text-sm font-medium dark:text-slate-200 text-slate-700 truncate">${esc(r.name)}</div>
      <div class="flex items-center gap-2 mt-0.5">
        <span class="chip dark:bg-slate-800 bg-slate-100 dark:text-slate-400 text-slate-500 text-[10px]">${esc(dot)}</span>
        <span class="chip dark:bg-amber-900/20 bg-amber-50 dark:text-amber-400 text-amber-600 text-[10px]">${esc(meta)}</span>
        ${r.config?.host ? `<span class="text-[10px] dark:text-slate-600 text-slate-400 font-mono truncate">${esc(r.config.host)}</span>` : ""}
      </div>
    </div>
    <div class="flex gap-1 shrink-0">
      <button onclick="openAddResource('${r.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
      <button onclick="del('resources','${r.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-red-900/20 hover:bg-red-50 dark:text-slate-500 text-slate-400 hover:text-red-500 transition-colors">✕</button>
    </div>
  </div>`;
        }

        function openAddResource(editId) {
            const r = editId ? S.resources.find((x) => x.id === editId) : null;
            const cat = r ? r.category : "database";
            const type = r ? r.db_type || r.config?.file_type || "email" : "oracle";
            const form = () => `
    <div class="grid grid-cols-2 gap-4">
      ${sel(
                "Category",
                "rc_cat",
                [
                    { v: "database", l: "🗄 Database" },
                    { v: "file", l: "📁 File" },
                    { v: "notification", l: "✉ Email / Notification" },
                ],
                cat,
                "One of: database, file, notification"
            )}
      ${fld("Resource Name", "rc_name", "text", r ? r.name : "", "db_oracle_hr", "The key used in dot-notation references.\ne.g. db_oracle_hr → database.db_oracle_hr", true)}
    </div>
    <div class="divider"></div>
    <div class="flex flex-col gap-0">
      <div id="rc_type_wrap">${resTypeSelect(cat, type)}</div>
      <div id="rc_cfg_wrap">${resCfg(cat, type, r ? r.config : {})}</div>
    </div>`;
            openModal(r ? "Edit Resource" : "Add Resource", form, () => saveResource(editId));
            document.getElementById("rc_cat").addEventListener("change", function () {
                document.getElementById("rc_type_wrap").innerHTML = resTypeSelect(this.value, "");
                document.getElementById("rc_cfg_wrap").innerHTML = resCfg(this.value, "", {});
                bindResType();
            });
            bindResType();
        }
        function bindResType() {
            ["rc_db_type"].forEach((id) => {
                const el = document.getElementById(id);
                if (el)
                    el.addEventListener("change", function () {
                        const cat = document.getElementById("rc_cat").value;
                        document.getElementById("rc_cfg_wrap").innerHTML = resCfg(cat, this.value, {});
                        reRenderTags("rc_recipients");
                    });
            });
            document.querySelectorAll('input[name="rc_file_type"]').forEach((el) => {
                el.addEventListener("change", function () {
                    const cat = document.getElementById("rc_cat").value;
                    document.getElementById("rc_cfg_wrap").innerHTML = resCfg(cat, this.value, {});
                });
            });
        }
        function resTypeSelect(cat, type) {
            if (cat === "database")
                return sel(
                    "Database Type",
                    "rc_db_type",
                    [
                        { v: "oracle", l: "Oracle" },
                        { v: "postgres", l: "PostgreSQL" },
                        { v: "mysql", l: "MySQL" },
                    ],
                    type,
                    "Determines which SQLAlchemy dialect and driver is used.\nOracle: cx_Oracle, PostgreSQL: psycopg2, MySQL: pymysql"
                );
            if (cat === "file")
                return `
    <div class="form-group">
      <label class="form-label" data-tip="Delimited: CSV, TSV, or custom.\nExcel: .xlsx workbooks, supports multi-sheet.\nParquet: columnar, compressed, schema-aware — fastest for large datasets.">File Type <span class="req">*</span><svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg></label>
      <div class="flex flex-wrap gap-2 mt-2" id="rc_file_type_row">
        ${["delimited", "excel", "parquet"].map((t) => `<label class="radio-tab"><input type="radio" name="rc_file_type" value="${t}" ${type === t ? "checked" : ""}><span>${{ delimited: "Delimited (CSV/TSV)", excel: "Excel (.xlsx)", parquet: "Parquet" }[t]}</span></label>`).join("")}
      </div>
    </div>`;
            return "";
        }
        function resCfg(cat, type, cfg) {
            if (cat === "notification") {
                setTS("rc_recipients", Array.isArray(cfg.recipients) ? cfg.recipients : []);
                return `<div class="grid grid-cols-2 gap-4">
      ${fld("smtp_host", "rc_smtp_host", "text", cfg.smtp_host || "", "smtp.example.com", "Hostname of the SMTP server.", true)}
      ${fld("smtp_port", "rc_smtp_port", "number", cfg.smtp_port || 587, "587", "587 = STARTTLS (recommended). 465 = SSL/TLS.")}
      ${fld("sender", "rc_sender", "text", cfg.sender || "", "alerts@example.com", "The From address that alerts will be sent from.", true)}
      ${fld("password", "rc_smtp_pw", "text", cfg.password || "", "SMTP_PASSWORD", 'Name of the env var holding the SMTP password.\nWill be written as {"env": "VAR_NAME"} — masked in Dagster UI.')}
      ${boolToggle("use_tls", "rc_tls", cfg.use_tls !== false, "Whether to use STARTTLS to upgrade to TLS. Recommended for port 587.")}
    </div>
    ${tagsInput("recipients", "rc_recipients", Array.isArray(cfg.recipients) ? cfg.recipients : [], "List of To email addresses that will receive alert notifications.", "email@example.com + Enter")}`;
            }
            if (cat === "file") return "";
            // database
            const isO = type === "oracle",
                isPG = type === "postgres",
                isMySQL = type === "mysql";
            const oraIdType = isO ? (cfg.sid ? "sid" : "service_name") : "";

            return `<div class="grid grid-cols-2 gap-x-4 gap-y-0">
    ${fld("host", "rc_host", "text", cfg.host || "", "oracle.db.example.com", "Hostname or IP address.", true)}
    ${fld("port", "rc_port", "number", cfg.port || (isO ? 1521 : isPG ? 5432 : 3306), "", "Listener port.", true)}
    
    ${isO
                    ? `
    <div class="col-span-2 form-group">
      <label class="form-label">Identification Method</label>
      <div class="flex gap-6 mt-2">
        <label class="flex items-center gap-2 cursor-pointer">
          <input type="radio" name="ora_id_type" value="service_name" ${oraIdType !== "sid" ? "checked" : ""} onchange="document.getElementById('ora_svc_wrap').classList.remove('hidden');document.getElementById('ora_sid_wrap').classList.add('hidden')">
          <span class="text-[13px] dark:text-slate-300 text-slate-600">service_name</span>
        </label>
        <label class="flex items-center gap-2 cursor-pointer">
          <input type="radio" name="ora_id_type" value="sid" ${oraIdType === "sid" ? "checked" : ""} onchange="document.getElementById('ora_sid_wrap').classList.remove('hidden');document.getElementById('ora_svc_wrap').classList.add('hidden')">
          <span class="text-[13px] dark:text-slate-300 text-slate-600">sid</span>
        </label>
      </div>
    </div>
    <div id="ora_svc_wrap" class="${oraIdType === "sid" ? "hidden" : ""} col-span-2">
      ${fld("service_name", "rc_svc", "text", cfg.service_name || "", "FREEPDB1", "Oracle service name (modern).")}
    </div>
    <div id="ora_sid_wrap" class="${oraIdType !== "sid" ? "hidden" : ""} col-span-2">
      ${fld("sid", "rc_sid", "text", cfg.sid || "", "ORCL", "Oracle SID (legacy).")}
    </div>
    `
                    : ""
                }

    ${isPG || isMySQL ? fld("database", "rc_db", "text", cfg.database || "", "analytics", "Name of the database.", true) : ""}
    ${fld("user", "rc_user", "text", cfg.user || "", "SYSTEM", "Database username.", true)}
    ${fld("password", "rc_pw", "text", cfg.password || "", "ORACLE_PASSWORD", "Env var holding password.", true)}
    ${isPG ? fld("schema", "rc_schema", "text", cfg.schema || "", "public", "Default schema search path.") : ""}
    ${isPG ? sel("sslmode", "rc_ssl", [{ v: "", l: "— none —" }, "disable", "allow", "prefer", "require", "verify-ca", "verify-full"], cfg.sslmode || "", "SSL enforcement mode.") : ""}
    ${isMySQL ? fld("charset", "rc_charset", "text", cfg.charset || "utf8mb4", "utf8mb4", "Character set.") : ""}
    ${fld("pool_size", "rc_pool_size", "number", cfg.pool_size || 5, "5", "Persistent connections.")}
    ${fld("pool_timeout", "rc_pool_timeout", "number", cfg.pool_timeout || 30, "30", "Wait for connection.")}
  </div>`;
        }
        function saveResource(editId) {
            const cat = v("rc_cat"),
                name = v("rc_name");
            if (!name) {
                alert("Resource name is required");
                return false;
            }
            let db_type = "",
                config = {};
            if (cat === "database") {
                db_type = v("rc_db_type") || "oracle";
                config = {
                    host: v("rc_host"),
                    port: parseInt(v("rc_port")) || undefined,
                    user: v("rc_user"),
                    password: v("rc_pw") || undefined,
                };
                if (db_type === "oracle") {
                    const oraIdType = getRadio("ora_id_type");
                    if (oraIdType === "sid") {
                        config.sid = v("rc_sid") || undefined;
                        config.service_name = undefined;
                    } else {
                        config.service_name = v("rc_svc") || undefined;
                        config.sid = undefined;
                    }
                }
                if (db_type === "postgres" || db_type === "mysql") config.database = v("rc_db");
                if (db_type === "postgres") {
                    config.schema = v("rc_schema") || undefined;
                    config.sslmode = v("rc_ssl") || undefined;
                }
                if (db_type === "mysql") config.charset = v("rc_charset") || "utf8mb4";
                config.pool_size = parseInt(v("rc_pool_size")) || 5;
                config.pool_timeout = parseInt(v("rc_pool_timeout")) || 30;
            } else if (cat === "file") {
                db_type = getRadio("rc_file_type") || "delimited";
                config = { file_type: db_type };
            } else {
                db_type = "email";
                config = {
                    smtp_host: v("rc_smtp_host"),
                    smtp_port: parseInt(v("rc_smtp_port")) || 587,
                    sender: v("rc_sender"),
                    recipients: getTS("rc_recipients"),
                    use_tls: document.getElementById("rc_tls")?.checked !== false,
                    password: v("rc_smtp_pw") || undefined,
                };
            }
            upsert("resources", { id: editId || id(), category: cat, name, db_type, config }, editId);
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 2 - IO MANAGERS
        function step2() {
            const items = S.io_managers.length
                ? S.io_managers.map((io) => ioRow(io)).join("")
                : emptyBox("No IO Managers yet.\nIO Managers are the bridge between source and target assets.");
            return (
                stepHeader(
                    "IO",
                    "Managers",
                    "Choose how DataFrames are stored between asset executions. Hybrid is recommended for production."
                ) +
                `
  <div class="card">
    <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="12 2 2 7 12 12 22 7 12 2"/><polyline points="2 17 12 22 22 17"/><polyline points="2 12 12 17 22 12"/></svg>IO Managers</span></span><button onclick="openAddIO()" class="btn-primary">+ Add IO Manager</button></div>
    <div class="grid grid-cols-3 gap-3 mb-5">
      ${[
                    { type: "memory", icon: "⚡", desc: "Fastest. In-RAM dict.", note: "Dev/test only" },
                    { type: "parquet", icon: "💾", desc: "Disk-backed. Survives restarts.", note: "Large datasets" },
                    { type: "hybrid", icon: "◈", desc: "Auto RAM→disk at threshold.", note: "Recommended" },
                ]
                    .map(
                        (s) => `
        <div class="p-3 rounded-lg border" style="border-color:var(--border);background:var(--accent)">
          <div class="text-lg mb-1">${s.icon}</div>
          <div class="text-xs font-semibold dark:text-slate-300 text-slate-600 font-mono">${s.type}</div>
          <div class="text-[11px] dark:text-slate-500 text-slate-400 mt-0.5">${s.desc}</div>
          <div class="text-[10px] text-amber-500/70 mt-1">${s.note}</div>
        </div>`
                    )
                    .join("")}
    </div>
    <div id="io-list">${items}</div>
  </div>
  ${navBtns("Resources", "Assets", 1, 3)}`
            );
        }
        function ioRow(io) {
            const tc =
                {
                    memory: "dark:text-slate-400 text-slate-500",
                    parquet: "dark:text-orange-400 text-orange-600",
                    hybrid: "dark:text-green-400 text-green-600",
                }[io.config?.type || "memory"] || "";
            return `<div class="item-row">
    <span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="12 2 2 7 12 12 22 7 12 2"/><polyline points="2 17 12 22 22 17"/><polyline points="2 12 12 17 22 12"/></svg></span>
    <div class="flex-1 min-w-0">
      <div class="text-sm font-medium dark:text-slate-200 text-slate-700">${esc(io.name)}</div>
      <div class="flex items-center gap-2 mt-0.5">
        <span class="chip dark:bg-slate-800 bg-slate-100 ${tc} text-[10px] font-mono">${io.config?.type || "memory"}</span>
        ${io.resource ? `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-slate-400 text-slate-500 text-[10px]">${esc(io.resource)}</span>` : ""}
        ${io.config?.type === "hybrid" ? `<span class="text-[10px] dark:text-slate-600 text-slate-400 font-mono">≤${io.config.memory_threshold_mb || 100}MB in RAM</span>` : ""}
      </div>
    </div>
    <div class="flex gap-1 shrink-0">
      <button onclick="openAddIO('${io.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
      <button onclick="del('io_managers','${io.id}')" class="text-xs px-2 py-1 rounded hover:text-red-500 dark:text-slate-500 text-slate-400 transition-colors">✕</button>
    </div>
  </div>`;
        }
        function openAddIO(editId) {
            const io = editId ? S.io_managers.find((x) => x.id === editId) : null;
            const resOpts = [
                { v: "", l: "— none —" },
                ...S.resources.map((r) => ({ v: `${r.category}.${r.name}`, l: `${r.category}.${r.name}` })),
            ];
            const ioType = io?.config?.type || "hybrid";
            const form = () => `
    <div class="grid grid-cols-2 gap-4">
      ${fld("name", "io_name", "text", io?.name || "", "polars_io", "The key used to reference this IO Manager from assets.", true)}
      ${sel("resource", "io_res", resOpts, io?.resource || "", "Optional resource reference for metadata logging.")}
    </div>
    <div class="divider"></div>
    ${sel(
                "type",
                "io_type",
                [
                    { v: "memory", l: "memory — fast, in-RAM" },
                    { v: "parquet", l: "parquet — disk, durable" },
                    { v: "hybrid", l: "hybrid — auto (recommended)" },
                ],
                ioType,
                "memory: DataFrame lives in a thread-safe in-memory dict. Lost on crash.\nparquet: Writes to /tmp/axon_storage/. Survives restarts.\nhybrid: Small DFs stay in RAM; large ones auto-spill to Parquet."
            )}
    <div id="io_adv" class="${["parquet", "hybrid"].includes(ioType) ? "" : "hidden"} mt-4 grid grid-cols-2 gap-4">
      ${fld("staging_dir", "io_stag", "text", io?.config?.staging_dir || "", "employee_etl", 'Sub-directory appended to /tmp/axon_storage/.\ne.g. "staging" → /tmp/axon_storage/staging/')}
      <div id="io_thresh_wrap" class="${ioType === "hybrid" ? "" : "hidden"}">
        ${fld("memory_threshold_mb", "io_thresh", "number", io?.config?.memory_threshold_mb || 100, "100", "DataFrames exceeding this size auto-spill to Parquet.\nDefault: 100 MB. Only applies to hybrid strategy.")}
      </div>
    </div>`;

            openModal(io ? "Edit IO Manager" : "Add IO Manager", form, () => saveIO(editId));
            document.getElementById("io_type")?.addEventListener("change", function () {
                const show = ["parquet", "hybrid"].includes(this.value);
                document.getElementById("io_adv")?.classList.toggle("hidden", !show);
                document.getElementById("io_thresh_wrap")?.classList.toggle("hidden", this.value !== "hybrid");
            });
        }
        function saveIO(editId) {
            const name = v("io_name");
            if (!name) {
                alert("Name required");
                return false;
            }
            const type = v("io_type") || "hybrid";
            upsert(
                "io_managers",
                {
                    id: editId || id(),
                    name,
                    resource: v("io_res") || undefined,
                    config: {
                        type,
                        staging_dir: v("io_stag") || undefined,
                        memory_threshold_mb: type === "hybrid" ? parseInt(v("io_thresh")) || 100 : undefined,
                    },
                },
                editId
            );
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 3 - ASSETS
        function step3() {
            const items = S.assets.length
                ? S.assets.map((a) => assetRow(a)).join("")
                : emptyBox("No assets yet.\nAdd source assets (read data) and target assets (write data).");
            return (
                stepHeader(
                    "Pipeline",
                    "Assets",
                    "Assets are the core unit of data flow. Source assets read; target assets write. Connect via depends_on."
                ) +
                `
  <div class="card">
    <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M16.5 9.4 7.55 4.24"/><path d="M21 16V8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16z"/><polyline points="3.29 7 12 12 20.71 7"/><line x1="12" x2="12" y1="22" y2="12"/></svg>Assets</span></span><button onclick="openAddAsset()" class="btn-primary">+ Add Asset</button></div>
    <div id="asset-list">${items}</div>
  </div>
  ${navBtns("IO Managers", "Jobs", 2, 4)}`
            );
        }
        function assetRow(a) {
            const m = a.materialize || {};
            const kind = m.read_sql
                ? "source"
                : m.module
                    ? "ops"
                    : m.target_table
                        ? "target"
                        : m.execute_sql && !m.read_sql && !m.target_table
                            ? "exec"
                            : "file";
            const kc = {
                source: "dark:text-green-400 text-green-600",
                target: "dark:text-orange-400 text-orange-600",
                ops: "dark:text-blue-400 text-blue-600",
                exec: "dark:text-purple-400 text-purple-600",
                file: "dark:text-cyan-400 text-cyan-600",
            }[kind];
            const icon = { source: "📤", target: "📥", ops: "🐍", exec: "⚡", file: "📄" }[kind];
            return `<div class="item-row">
    <span class="text-sm w-6 text-center">${icon}</span>
    <div class="flex-1 min-w-0">
      <div class="text-sm font-medium dark:text-slate-200 text-slate-700">${esc(a.name)}</div>
      <div class="flex items-center gap-2 mt-0.5">
        <span class="chip dark:bg-slate-800 bg-slate-100 ${kc} text-[10px] font-mono">${kind}</span>
        ${a.io_manager ? `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-slate-400 text-slate-500 text-[10px]">${esc(a.io_manager)}</span>` : ""}
        ${a.depends_on?.length ? `<span class="text-[10px] dark:text-slate-600 text-slate-400">← ${a.depends_on.join(", ")}</span>` : ""}
      </div>
    </div>
    <div class="flex gap-1 shrink-0">
      <button onclick="openAddAsset('${a.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
      <button onclick="del('assets','${a.id}')" class="text-xs px-2 py-1 rounded hover:text-red-500 dark:text-slate-500 text-slate-400 transition-colors">✕</button>
    </div>
  </div>`;
        }
        function openAddAsset(editId) {
            const a = editId ? S.assets.find((x) => x.id === editId) : null;
            const ioOpts = [
                { v: "", l: "— select IO Manager —" },
                ...S.io_managers.map((io) => ({ v: io.name, l: io.name })),
                ...S.shared.io_managers.map((name) => ({ v: name, l: `(shared) ${name}` })),
            ];
            const resOpts = [...S.resources.map((r) => `${r.category}.${r.name}`), ...S.shared.resources];
            const assetOpts = S.assets.filter((x) => x.id !== editId).map((x) => x.name);
            const m = a?.materialize || {};
            const asType = m.read_sql
                ? "source_db"
                : m.module
                    ? "ops"
                    : m.target_table
                        ? "target_db"
                        : m.file_path
                            ? "file"
                            : "source_db";
            setMS("as_res", a?.resources || [], resOpts);
            setMS("as_dep", a?.depends_on || [], assetOpts);
            const form = () => `
    <div class="grid grid-cols-2 gap-4">
      ${fld("Asset Name", "as_name", "text", a?.name || "", "read_employees", "Unique within this pipeline.\nUsed as the Dagster asset key combined with pipeline.name.", true)}
      ${fld("Description", "as_desc", "text", a?.description || "", "", "Shown in the Dagster asset graph and lineage view.")}
      ${sel("IO Manager", "as_io", ioOpts, a?.io_manager || "", "IO Manager that stores/retrieves this asset's DataFrame between source and target execution.", true)}
      ${sel(
                "Compute Kind",
                "as_ck",
                [
                    { v: "sql", l: "sql" },
                    { v: "file", l: "file" },
                    { v: "python", l: "python" },
                    { v: "custom", l: "custom" },
                ],
                a?.compute_kind || "sql",
                "Label shown on the asset tile in the Dagster UI.\nHelps visually identify what tech the asset uses."
            )}
    </div>
    ${multiSel("Resources (optional)", "as_res", resOpts, a?.resources || [], "Dot-notation resource references.\nThese become required_resource_keys on the Dagster asset.\ne.g. database.db_oracle_hr")}
    ${multiSel("Depends On (upstream assets)", "as_dep", assetOpts, a?.depends_on || [], "Names of upstream assets in this pipeline that this asset depends on.\nCreates edges in the Dagster asset graph.")}
    <div class="divider"></div>
    <div class="form-group">
      <label class="form-label" data-tip="source_db: reads SQL query → DataFrame\ntarget_db: writes DataFrame → table\nfile: reads/writes files\nexec: runs SQL with no DataFrame\nops: calls Python function">Asset Type <span class="req">*</span><svg width="10" height="10" fill="none" viewBox="0 0 16 16" class="text-slate-400"><circle cx="8" cy="8" r="6.5" stroke="currentColor" stroke-width="1.5"/><path d="M8 7v5M8 5v.5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg></label>
      <div class="flex flex-wrap gap-2 mt-2" id="as_type_row">
        ${["source_db", "target_db", "file", "exec", "ops"].map((t) => `<label class="radio-tab"><input type="radio" name="as_type" value="${t}" ${asType === t ? "checked" : ""}><span>${{ source_db: "Source DB", target_db: "Target DB", file: "File", exec: "Execute SQL", ops: "Python Ops" }[t]}</span></label>`).join("")}
      </div>
    </div>
    <div id="as_mat_wrap" class="mt-3">${assetMatForm(asType, m)}</div>
    <div class="divider"></div>
    <details class="group">
      <summary class="cursor-pointer text-xs font-semibold uppercase tracking-wider dark:text-slate-500 text-slate-400 hover:text-amber-500 transition-colors list-none flex items-center gap-2">
        <svg class="w-3 h-3 transition-transform group-open:rotate-90" fill="none" viewBox="0 0 16 16"><path d="M6 4l4 4-4 4" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>
        Column Casting & Renaming (optional)
      </summary>
      <div class="mt-3" id="cols_wrap">${columnsBuilder(a?.columns || [])}</div>
    </details>
    <div class="divider"></div>
    <details class="group">
      <summary class="cursor-pointer text-xs font-semibold uppercase tracking-wider dark:text-slate-500 text-slate-400 hover:text-amber-500 transition-colors list-none flex items-center gap-2">
        <svg class="w-3 h-3 transition-transform group-open:rotate-90" fill="none" viewBox="0 0 16 16"><path d="M6 4l4 4-4 4" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>
        Partitions (optional)
      </summary>
      <div class="mt-3">${partitionForm(a?.partitions)}</div>
    </details>`;
            openModal(a ? "Edit Asset" : "Add Asset", form, () => saveAsset(editId));
            document.querySelectorAll('input[name="as_type"]').forEach((el) => {
                el.addEventListener("change", function () {
                    document.getElementById("as_mat_wrap").innerHTML = assetMatForm(this.value, {});
                });
            });
        }

        function assetMatForm(type, m) {
            if (type === "source_db")
                return `<div class="grid grid-cols-1 gap-3">
    ${fld("read_sql", "as_read", "textarea", m.read_sql || "", "SELECT emp_id, emp_name, salary FROM hr.employees WHERE active = 1", "SQL query to execute. The result set becomes the asset's output DataFrame.\nSupports ${partition_key} substitution.", true)}
    <div class="grid grid-cols-2 gap-3">
      ${fld("execute_sql", "as_exec_pre", "textarea", m.execute_sql || "", "CALL hr.pre_extract()", "Optional SQL committed before the main read.\nUseful for stored procedure calls or pre-read table prep.")}
      ${fld("batch_size", "as_batch", "number", m.batch_size || 1000, "1000", "Rows fetched per round trip.\nDefault: 1000")}
    </div>
</div>`;
            if (type === "target_db")
                return `
    <div class="grid grid-cols-2 gap-4">
        ${fld("target_table", "as_table", "text", m.target_table || "", "dw.employees", "Target schema.table name.", true)}
        ${sel("load_strategy", "as_strat", ["append", "truncate_insert", "upsert", "overwrite"], m.load_strategy || "append", "append: Keep existing rows.\ntruncate_insert: Delete all then insert.\nupsert: Update matched, insert new.\noverwrite: Drop and recreate (full swap).")}
    </div>
    <div id="upsert_keys_wrap" class="${m.load_strategy === "upsert" ? "" : "hidden"} mt-4">
      ${tagsInput("upsert_keys", "as_keys", m.upsert_keys || [], "Columns used as unique keys for upsert logic.", "id + Enter")}
    </div>
    <div class="grid grid-cols-2 gap-4 mt-4">
      ${fld("batch_size", "as_batch", "number", m.batch_size || 1000, "1000", "Rows per commit. Default: 1000.")}
    </div>
    <div class="grid grid-cols-2 gap-4 mt-4">
      ${fld("pre_load_sql", "as_pre", "textarea", m.pre_load_sql || "", "CALL start_batch()", "SQL executed BEFORE the data load.")}
      ${fld("post_load_sql", "as_post", "textarea", m.post_load_sql || "", "CALL end_batch()", "SQL executed AFTER the data load.")}
    </div>`;
            if (type === "file")
                return `
    <div class="grid grid-cols-2 gap-4">
        ${fld("file_path", "as_fpath", "text", m.file_path || "", "/data/in.csv", "Path to the source file.", true)}
        ${fld("delimiter", "as_fdel", "text", m.delimiter || ",", ",", 'Column separator. Default: ","')}
        ${fld("header_rows", "as_fhead", "number", m.header_rows ?? 1, "1", "Rows to skip as header. Default: 1")}
        ${fld("footer_rows", "as_ffoot", "number", m.footer_rows ?? 0, "0", "Rows to skip at end.")}
        ${fld("sheet_name", "as_fsheet", "text", m.sheet_name || "", "Sheet1", "For Excel files.")}
        ${fld("encoding", "as_fenc", "text", m.encoding || "utf-8", "utf-8", "File encoding. Default: utf-8")}
        ${fld("skip_rows", "as_fskip", "number", m.skip_rows ?? 0, "0", "Empty rows to skip at start.")}
    </div>
    ${tagsInput("null_values", "as_fnull", m.null_values || [], 'Strings treated as Null.\ne.g. "NA", "null"', "NA + Enter")}`;
            if (type === "exec")
                return fld(
                    "execute_sql",
                    "as_exec",
                    "textarea",
                    m.execute_sql || "",
                    "TRUNCATE TABLE dw.staging_area",
                    "Standalone SQL execution (no IO Manager).",
                    true
                );
            if (type === "ops")
                return `
    <div class="grid grid-cols-2 gap-4">
        ${fld("module", "as_mod", "text", m.module || "", "my_project.ops", "Python module name.", true)}
        ${fld("function", "as_func", "text", m.function || "", "transform_data", "Python function name.", true)}
    </div>`;
            if (type === "shell")
                return fld(
                    "execute_shell",
                    "as_shell",
                    "textarea",
                    m.execute_shell || "",
                    "python scripts/process.py",
                    "Shell command or script to execute.",
                    true
                );
            return "";
        }

        function toggleFmt(i) {
            const t = document.getElementById("ct_" + i)?.value;
            const f = document.getElementById("cf_" + i);
            if (f) {
                if (t === "date" || t === "timestamp") f.classList.remove("invisible");
                else f.classList.add("invisible");
            }
        }

        function columnsBuilder(cols) {
            let cIdx = cols.length;
            const types = ["string", "integer", "float", "decimal", "date", "timestamp", "boolean", "json"];
            const rows = cols
                .map((c, i) => {
                    const showFmt = c.to === "date" || c.to === "timestamp";
                    return `<div class="col-grid gap-2 mb-2" id="cr_${i}">
                <input class="form-input text-xs" placeholder="name" id="cn_${i}" value="${esc(c.name || "")}">
                <select class="form-input text-xs cursor-pointer" id="ct_${i}" onchange="toggleFmt(${i})">${types.map((t) => `<option ${t === c.to ? "selected" : ""}>${t}</option>`).join("")}</select>
                <input class="form-input text-xs ${showFmt ? "" : "invisible"}" placeholder="fmt: %Y-%m-%d" id="cf_${i}" value="${esc(c.format || "")}">
                <input class="form-input text-xs" placeholder="rename as" id="ca_${i}" value="${esc(c.as || "")}">
                <button onclick="document.getElementById('cr_${i}').remove()" class="text-xs dark:text-slate-600 text-slate-300 hover:text-red-500 transition-colors">✕</button>
            </div>`;
                })
                .join("");
            return `<div class="col-grid col-grid-hdr mb-1 px-1 text-[9px]"><div class="pl-2">Original Name</div><div>Cast To</div><div>Input Format</div><div>Rename As</div><div></div></div>
            <div id="cols_list">${rows}</div>
            <button type="button" onclick="addColRow()" class="text-xs dark:text-slate-500 text-slate-400 hover:text-amber-500 transition-colors mt-1">+ Add column</button>`;
        }
        let _cIdx = 100;
        function addColRow() {
            const list = document.getElementById("cols_list");
            if (!list) return;
            const i = _cIdx++;
            const types = ["string", "integer", "float", "decimal", "date", "timestamp", "boolean", "json"];
            list.insertAdjacentHTML(
                "beforeend",
                `<div class="col-grid gap-2 mb-2" id="cr_${i}">
                            <input class="form-input text-xs" placeholder="name" id="cn_${i}">
                                <select class="form-input text-xs cursor-pointer" id="ct_${i}" onchange="toggleFmt(${i})">${types.map((t) => `<option>${t}</option>`).join("")}</select>
                                <input class="form-input text-xs invisible" placeholder="fmt: %Y-%m-%d" id="cf_${i}">
                                    <input class="form-input text-xs" placeholder="rename as" id="ca_${i}">
                                        <button onclick="this.closest('[id]').remove()" class="text-xs dark:text-slate-600 text-slate-300 hover:text-red-500">✕</button>
                                    </div>`
            );
        }
        function getCols() {
            const cols = [];
            document.querySelectorAll('#cols_list [id^="cr_"]').forEach((row) => {
                const i = row.id.split("_")[1];
                const name = document.getElementById("cn_" + i)?.value.trim();
                const to = document.getElementById("ct_" + i)?.value;
                if (name && to) {
                    const col = { name, to };
                    const fmt = document.getElementById("cf_" + i)?.value.trim();
                    if (fmt && (to === "date" || to === "timestamp")) col.format = fmt;
                    const as_ = document.getElementById("ca_" + i)?.value.trim();
                    if (as_) col.as = as_;
                    cols.push(col);
                }
            });
            return cols;
        }

        function partitionForm(p) {
            return `<div class="grid grid-cols-2 gap-3">
                                        ${sel(
                "Partition Type",
                "pt_type",
                [
                    { v: "", l: "— none —" },
                    { v: "daily", l: "daily" },
                    { v: "hourly", l: "hourly" },
                    { v: "monthly", l: "monthly" },
                    { v: "static", l: "static" },
                ],
                p?.type || "",
                "Partition scheme.\ndaily/hourly/monthly: time-based, one run per period.\nstatic: one run per value in the values list."
            )}
                                        ${fld("Start Date", "pt_start", "text", p?.start_date || "", "2023-01-01", "Earliest date to create partitions for.\nFormat: YYYY-MM-DD. Strongly recommended for time-based partitions.")}
                                        ${fld("Timezone", "pt_tz", "text", p?.timezone || "", "US/Eastern", "Timezone for partition boundaries.\nOptions: US/Eastern, US/Pacific, UTC, Europe/London, Asia/Kolkata, Asia/Kolkata etc.")}
                                        ${fld("Date Format", "pt_fmt", "text", p?.fmt || "", "%Y-%m-%d", "strftime format applied to the partition date.\nThis value is substituted as ${partition_key} in your SQL.")}
                                    </div>
                                    ${tagsInput("Static Values", "pt_vals", p?.values || [], "List of keys for static partitions.\nEach becomes an independent run. e.g. US, UK, IN, AU", "US + Enter (for static partitions)")}`;
        }

        function saveAsset(editId) {
            const name = v("as_name");
            if (!name) {
                alert("Asset name required");
                return false;
            }
            const type = getRadio("as_type") || "source_db";
            let m = {};
            if (type === "source_db") {
                m = {
                    read_sql: v("as_read"),
                    execute_sql: v("as_exec_pre") || undefined,
                    batch_size: parseInt(v("as_batch")) || 1000,
                };
            } else if (type === "target_db") {
                m = {
                    target_table: v("as_table"),
                    load_strategy: v("as_strat"),
                    upsert_keys: getTS("as_keys"),
                    batch_size: parseInt(v("as_batch")) || 1000,
                    pre_load_sql: v("as_pre") || undefined,
                    post_load_sql: v("as_post") || undefined,
                };
            } else if (type === "file") {
                m = {
                    file_path: v("as_fpath"),
                    delimiter: v("as_fdel") || ",",
                    header_rows: parseInt(v("as_fhead")) || 1,
                    footer_rows: parseInt(v("as_ffoot")) || 0,
                    sheet_name: v("as_fsheet") || undefined,
                    encoding: v("as_fenc") || "utf-8",
                    skip_rows: parseInt(v("as_fskip")) || 0,
                    null_values: getTS("as_fnull"),
                };
            } else if (type === "exec") {
                m = { execute_sql: v("as_exec") };
            } else if (type === "ops") {
                m = { module: v("as_mod"), function: v("as_func") };
            } else if (type === "shell") {
                m = { execute_shell: v("as_shell") };
            }
            const pt = v("pt_type");
            const partitions = pt
                ? {
                    type: pt,
                    start_date: v("pt_start") || undefined,
                    timezone: v("pt_tz") || undefined,
                    fmt: v("pt_fmt") || undefined,
                    ...(pt === "static" ? { values: getTS("pt_vals") } : {}),
                }
                : undefined;
            upsert(
                "assets",
                {
                    id: editId || id(),
                    name,
                    description: v("as_desc") || undefined,
                    compute_kind: v("as_kind") || "sql",
                    io_manager: v("as_io") || undefined,
                    resources: getMS("as_res"),
                    depends_on: getMS("as_dep"),
                    materialize: m,
                    columns: getCols(),
                    partitions,
                },
                editId
            );
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 4 - JOBS
        function step4() {
            const items = S.jobs.length
                ? S.jobs.map((j) => jobRow(j)).join("")
                : emptyBox("No jobs yet.\nA job groups assets for execution. Triggered by schedules or sensors.");
            return (
                stepHeader(
                    "Execution",
                    "Jobs",
                    "Jobs define which assets run together. Executor is auto-selected based on IO Manager type."
                ) +
                `
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="20" height="14" x="2" y="7" rx="2" ry="2" /><path d="M16 21V5a2 2 0 0 0-2-2h-4a2 2 0 0 0-2 2v16" /></svg>Jobs</span></span><button onclick="openAddJob()" class="btn-primary">+ Add Job</button></div>
                                        <div class="text-[11px] dark:text-slate-600 text-slate-400 mb-4 p-3 rounded-lg font-mono" style="background:var(--muted)">memory/hybrid IO → in_process_executor &nbsp;·&nbsp; parquet IO → multiprocess_executor (auto)</div>
                                        <div id="job-list">${items}</div>
                                    </div>
                                    ${navBtns("IO Managers", "Jobs", 2, 4)}`
            );
        }
        function jobRow(j) {
            return `<div class="item-row">
                                        <span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="20" height="14" x="2" y="7" rx="2" ry="2" /><path d="M16 21V5a2 2 0 0 0-2-2h-4a2 2 0 0 0-2 2v16" /></svg></span>
                                        <div class="flex-1 min-w-0">
                                            <div class="text-sm font-medium dark:text-slate-200 text-slate-700">${esc(j.name)}</div>
                                            <div class="flex flex-wrap gap-1.5 mt-0.5">${(j.asset_selection || []).map((a) => `<span class="chip dark:bg-slate-800 bg-slate-100 dark:text-slate-400 text-slate-500 text-[10px]">${esc(a)}</span>`).join("")}</div>
                                        </div>
                                        <div class="flex gap-1 shrink-0">
                                            <button onclick="openAddJob('${j.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
                                            <button onclick="del('jobs','${j.id}')" class="text-xs px-2 py-1 rounded hover:text-red-500 dark:text-slate-500 text-slate-400 transition-colors">✕</button>
                                        </div>
                                    </div>`;
        }
        function openAddJob(editId) {
            const j = editId ? S.jobs.find((x) => x.id === editId) : null;
            const assetOpts = S.assets.map((a) => a.name);
            setMS("j_assets", j?.asset_selection || [], assetOpts);
            const form = () => `
                <div class="grid grid-cols-2 gap-4">
                    ${fld("name", "j_name", "text", j?.name || "", "employee_etl_job", "Unique Dagster job key. Used by schedules and sensors to trigger runs.", true)}
                    ${fld("description", "j_desc", "text", j?.description || "", "", "")}
                </div>
                ${multiSel("assets", "j_assets", assetOpts, j?.asset_selection || [], "Assets to materialise in this job.\nAll listed assets run as a single execution unit.")}
                <div class="divider"></div>
                <div class="text-xs font-semibold uppercase tracking-wider dark:text-slate-500 text-slate-400 mb-3">executor (optional)</div>
                <div class="grid grid-cols-2 gap-4">
                    ${sel("executor", "j_exec", ["in_process_executor", "multiprocess_executor"], j?.executor || "in_process_executor", "Override the auto-selected executor. Typically managed automatically based on IO Manager.")}
                </div>`;

            openModal(j ? "Edit Job" : "Add Job", form, () => saveJob(editId));
        }
        function saveJob(editId) {
            const name = v("j_name");
            if (!name) {
                alert("Job name required");
                return false;
            }
            upsert(
                "jobs",
                {
                    id: editId || id(),
                    name,
                    description: v("j_desc") || undefined,
                    assets: getMS("j_assets"),
                    executor: v("j_exec") || undefined,
                },
                editId
            );
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 5 - SCHEDULES
        function step5() {
            const items = S.schedules.length
                ? S.schedules.map((s) => schedRow(s)).join("")
                : emptyBox("No schedules yet.\nSchedules trigger jobs on a cron timetable.");
            return (
                stepHeader(
                    "Cron",
                    "Schedules",
                    "Trigger jobs on a recurring timetable. Evaluated in the configured timezone."
                ) +
                `
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="18" height="18" x="3" y="4" rx="2" ry="2" /><line x1="16" x2="16" y1="2" y2="6" /><line x1="8" x2="8" y1="2" y2="6" /><line x1="3" x2="21" y1="10" y2="10" /></svg>Schedules</span></span><button onclick="openAddSched()" class="btn-primary">+ Add Schedule</button></div>
                                        <div id="sched-list">${items}</div>
                                    </div>
                                    ${navBtns("Jobs", "Sensors", 4, 6)}`
            );
        }
        function schedRow(s) {
            return `<div class="item-row">
                                        <span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="18" height="18" x="3" y="4" rx="2" ry="2" /><line x1="16" x2="16" y1="2" y2="6" /><line x1="8" x2="8" y1="2" y2="6" /><line x1="3" x2="21" y1="10" y2="10" /></svg></span>
                                        <div class="flex-1 min-w-0">
                                            <div class="text-sm font-medium dark:text-slate-200 text-slate-700">${esc(s.name)}</div>
                                            <div class="flex items-center gap-2 mt-0.5">
                                                <span class="chip dark:bg-slate-800 bg-slate-100 dark:text-amber-400 text-amber-600 text-[10px] font-mono">${esc(s.cron)}</span>
                                                <span class="chip dark:bg-slate-800 bg-slate-100 dark:text-slate-400 text-slate-500 text-[10px]">${esc(s.job || "—")}</span>
                                                <span class="chip text-[10px] ${s.status === "active" ? "dark:bg-green-900/20 bg-green-50 dark:text-green-400 text-green-600" : "dark:bg-slate-800 bg-slate-100 dark:text-slate-500 text-slate-400"}">${s.status || "active"}</span>
                                            </div>
                                        </div>
                                        <div class="flex gap-1 shrink-0">
                                            <button onclick="openAddSched('${s.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
                                            <button onclick="del('schedules','${s.id}')" class="text-xs px-2 py-1 rounded hover:text-red-500 dark:text-slate-500 text-slate-400 transition-colors">✕</button>
                                        </div>
                                    </div>`;
        }
        function openAddSched(editId) {
            const s = editId ? S.schedules.find((x) => x.id === editId) : null;
            const jobOpts = [{ v: "", l: "— select job —" }, ...S.jobs.map((j) => ({ v: j.name, l: j.name }))];
            const tzOpts = [
                "US/Eastern",
                "US/Central",
                "US/Mountain",
                "US/Pacific",
                "UTC",
                "Europe/London",
                "Asia/Kolkata",
                "Asia/Dubai",
                "Australia/Sydney",
            ];
            const presets = [
                ["0 6 * * *", "Daily 6AM"],
                ["0 6 * * 1-5", "Weekdays 6AM"],
                ["0 0 * * *", "Midnight"],
                ["0 */4 * * *", "Every 4h"],
                ["30 8 1 * *", "1st month 8:30"],
                ["0 2 * * 0", "Sundays 2AM"],
            ];
            const form = () => `
                                    <div class="grid grid-cols-2 gap-4">
                                        ${fld("name", "sc_name", "text", s?.name || "", "daily_6am_et", "Unique schedule name in the Dagster workspace.", true)}
                                        ${sel("job", "sc_job", jobOpts, s?.job || "", "Name of the job this schedule will trigger.", true)}
                                    </div>
                                    <div class="grid grid-cols-2 gap-4">
                                        ${fld("cron", "sc_cron", "text", s?.cron || "", "0 6 * * *", 'Standard 5-field cron: minute hour day month weekday.\ne.g. "0 6 * * *" = daily at 6AM', true)}
                                        ${sel(
                "execution_timezone",
                "sc_tz",
                tzOpts.map((t) => ({ v: t, l: t })),
                s?.execution_timezone || "US/Eastern",
                "Timezone in which the cron expression is evaluated."
            )}
                                    </div>

                                    <div class="mb-4">
                                        <div class="form-label mb-2">Quick Presets</div>
                                        <div class="flex flex-wrap gap-1.5">${presets.map(([c, l]) => `<button type="button" class="cron-preset" onclick="document.getElementById('sc_cron').value='${c}'">${l}<span class="ml-1 opacity-50 text-[10px]">${c}</span></button>`).join("")}</div>
                                    </div>
                                    ${statusToggle(s?.status || "active", "sc_st")}`;
            openModal(s ? "Edit Schedule" : "Add Schedule", form, () => saveSched(editId));
        }
        function saveSched(editId) {
            const name = v("sc_name");
            if (!name) {
                alert("Schedule name required");
                return false;
            }
            upsert(
                "schedules",
                {
                    id: editId || id(),
                    name,
                    job: v("sc_job"),
                    cron: v("sc_cron"),
                    execution_timezone: v("sc_tz"),
                    status: getStatus("sc_st"),
                },
                editId
            );
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 6 - SENSORS
        function step6() {
            const items = S.sensors.length
                ? S.sensors.map((s) => sensorRow(s)).join("")
                : emptyBox(
                    "No sensors yet.\nSensors trigger jobs based on events: file arrivals or DB row counts."
                );
            return (
                stepHeader(
                    "Event",
                    "Sensors",
                    "File trigger sensors poll a directory. DB row trigger sensors poll a SQL query."
                ) +
                `
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4.9 19.1C1 15.2 1 8.8 4.9 4.9" /><path d="M7.8 16.2c-2.3-2.3-2.3-6.1 0-8.5" /><circle cx="12" cy="12" r="2" /><path d="M16.2 7.8c2.3 2.3 2.3 6.1 0 8.5" /><path d="M19.1 4.9C23 8.8 23 15.2 19.1 19.1" /></svg>Sensors</span></span><button onclick="openAddSensor()" class="btn-primary">+ Add Sensor</button></div>
                                        <div id="sensor-list">${items}</div>
                                    </div>
                                    ${navBtns("Schedules", "Alerts", 5, 7)}`
            );
        }
        function sensorRow(s) {
            return `<div class="item-row">
                <span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4.9 19.1C1 15.2 1 8.8 4.9 4.9" /><path d="M7.8 16.2c-2.3-2.3-2.3-6.1 0-8.5" /><circle cx="12" cy="12" r="2" /><path d="M16.2 7.8c2.3 2.3 2.3 6.1 0 8.5" /><path d="M19.1 4.9C23 8.8 23 15.2 19.1 19.1" /></svg></span>
                <div class="flex-1 min-w-0">
                    <div class="text-sm font-medium dark:text-slate-200 text-slate-700">${esc(s.name)}</div>
                    <div class="flex items-center gap-2 mt-0.5">
                        <span class="chip dark:bg-amber-900/20 bg-amber-50 dark:text-amber-400 text-amber-600 text-[10px] font-mono">${esc(s.type)}</span>
                        <span class="chip dark:bg-slate-800 bg-slate-100 dark:text-slate-400 text-slate-500 text-[10px]">${esc(s.job || "—")}</span>
                    </div>
                </div>
                <div class="flex gap-1 shrink-0">
                    <button onclick="openAddSensor('${s.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
                    <button onclick="del('sensors','${s.id}')" class="text-xs px-2 py-1 rounded hover:text-red-500 dark:text-slate-500 text-slate-400 transition-colors">✕</button>
                </div>
            </div>`;
        }
        function openAddSensor(editId) {
            const s = editId ? S.sensors.find((x) => x.id === editId) : null;
            const jobOpts = [{ v: "", l: "— select job —" }, ...S.jobs.map((j) => ({ v: j.name, l: j.name }))];
            const sharedDb = S.shared.resources.filter((r) => r.startsWith("database.")).map((r) => `shared.${r}`);
            const dbResOpts = [
                { v: "", l: "— select —" },
                ...S.resources
                    .filter((r) => r.category === "database")
                    .map((r) => ({ v: `database.${r.name}`, l: `database.${r.name}` })),
                ...sharedDb.map((r) => ({ v: r, l: `(shared) ${r}` })),
            ];
            const sType = s?.type || "file_trigger";
            const form = () => `
                                    <div class="grid grid-cols-2 gap-4">
                                        ${fld("name", "sn_name", "text", s?.name || "", "csv_file_watcher", "Unique sensor name in the Dagster workspace.", true)}
                                        ${sel("job", "sn_job", jobOpts, s?.job || "", "Name of the job to trigger when this sensor fires.", true)}
                                    </div>
                                    <div class="grid grid-cols-2 gap-4">
                                        ${sel(
                "type",
                "sn_type",
                [
                    { v: "file_trigger", l: "file_trigger — watch directory" },
                    { v: "db_row_trigger", l: "db_row_trigger — poll DB query" },
                ],
                sType,
                "file_trigger: polls a directory for new files matching a glob pattern.\ndb_row_trigger: runs a SQL COUNT query and fires when condition is met."
            )}
                                        ${statusToggle(s?.status || "active", "sn_st")}
                                    </div>
                                    <div class="divider"></div>
                                    <div id="sn_cfg_wrap">${sensorCfg(sType, s?.config || {}, dbResOpts)}</div>`;

            openModal(s ? "Edit Sensor" : "Add Sensor", form, () => saveSensor(editId));
            document.getElementById("sn_type")?.addEventListener("change", function () {
                document.getElementById("sn_cfg_wrap").innerHTML = sensorCfg(this.value, {}, dbResOpts);
            });
        }
        function sensorCfg(type, cfg, dbResOpts) {
            if (type === "file_trigger")
                return `<div class="grid grid-cols-2 gap-3">
                ${fld("directory", "sn_dir", "text", cfg.directory || "", "/data/incoming", "Absolute path to the directory to monitor for new files.", true)}
                ${fld("pattern", "sn_pattern", "text", cfg.pattern || "*", "employees_*.csv", "Glob pattern to match files against.\nDefault: * (all files)")}
                ${fld("interval_seconds", "sn_interval", "number", cfg.interval_seconds || 60, "60", "How often to poll the directory.\nDefault: 60 seconds")}
            </div>`;
            return `<div class="grid grid-cols-2 gap-3">
                ${sel("resources", "sn_res", dbResOpts, cfg.resources?.[0] || "", "Reference to the database resource to poll.", true)}
                ${fld("interval_seconds", "sn_interval", "number", cfg.interval_seconds || 300, "300", "How often to poll the database.\nDefault: 300 seconds")}
                ${fld("read_sql", "sn_sql", "textarea", cfg.read_sql || "", "SELECT COUNT(*) FROM hr.employees WHERE processed = 'N'", "SQL query that must return exactly one row with one numeric column.\nUsed to evaluate the trigger_when condition.", true, "col-span-2")}
            </div>`;
        }

        function saveSensor(editId) {
            const name = v("sn_name");
            if (!name) {
                alert("Sensor name required");
                return false;
            }
            const type = v("sn_type");
            const config =
                type === "file_trigger"
                    ? {
                        directory: v("sn_dir"),
                        pattern: v("sn_pattern") || "*",
                        interval_seconds: parseInt(v("sn_interval")) || 60,
                    }
                    : { read_sql: v("sn_sql"), interval_seconds: parseInt(v("sn_interval")) || 300 };
            const sensorData = {
                id: editId || id(),
                name,
                type,
                job: v("sn_job"),
                status: getStatus("sn_st"),
                config,
            };
            if (type === "db_row_trigger") sensorData.resources = [v("sn_res")];
            upsert("sensors", sensorData, editId);
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 7 - ALERTS
        function step7() {
            const items = S.alerts.length
                ? S.alerts.map((a) => alertRow(a)).join("")
                : emptyBox(
                    "No alert channels yet.\nAlerts dispatch notifications on FAILURE, SUCCESS, RETRY, SLA_MISS events."
                );
            return (
                stepHeader(
                    "Alert",
                    "Channels",
                    "Observer-pattern alerting. Requires run_monitor (Advanced step) to dispatch events."
                ) +
                `
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between"><span><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9" /><path d="M10.3 21a1.94 1.94 0 0 0 3.4 0" /></svg>Alerts</span></span><button onclick="openAddAlert()" class="btn-primary">+ Add Channel</button></div>
                                        <div id="alert-list">${items}</div>
                                    </div>
                                    ${navBtns("Sensors", "Advanced", 6, 8)}`
            );
        }
        function alertRow(a) {
            const evColors = {
                FAILURE: "dark:text-red-400 text-red-600",
                SUCCESS: "dark:text-green-400 text-green-600",
                RETRY: "dark:text-yellow-400 text-yellow-600",
                SLA_MISS: "dark:text-orange-400 text-orange-600",
            };
            return `<div class="item-row">
                                        <span style="display:inline-flex;align-items:center;justify-content:center;width:20px;flex-shrink:0;opacity:0.5;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9" /><path d="M10.3 21a1.94 1.94 0 0 0 3.4 0" /></svg></span>
                                        <div class="flex-1 min-w-0">
                                            <div class="text-sm font-medium dark:text-slate-200 text-slate-700">${esc(a.resource || "—")}</div>
                                            <div class="flex items-center gap-1.5 mt-0.5 flex-wrap">${(a.notify_on || []).map((e) => `<span class="chip dark:bg-slate-800 bg-slate-100 ${evColors[e] || ""} text-[10px]">${e}</span>`).join("")}</div>
                                        </div>
                                        <div class="flex gap-1 shrink-0">
                                            <button onclick="openAddAlert('${a.id}')" class="text-xs px-2 py-1 rounded dark:hover:bg-slate-800 hover:bg-slate-100 dark:text-slate-400 text-slate-500 hover:text-amber-500 transition-colors">Edit</button>
                                            <button onclick="del('alerts','${a.id}')" class="text-xs px-2 py-1 rounded hover:text-red-500 dark:text-slate-500 text-slate-400 transition-colors">✕</button>
                                        </div>
                                    </div>`;
        }
        function openAddAlert(editId) {
            const a = editId ? S.alerts.find((x) => x.id === editId) : null;
            const notifRes = S.resources.filter((r) => r.category === "notification");
            const sharedNotif = S.shared.resources
                .filter((r) => r.startsWith("notification."))
                .map((r) => `shared.${r}`);
            const resOpts = [
                { v: "", l: "— select notification resources —" },
                ...notifRes.map((r) => ({ v: `notification.${r.name}`, l: `notification.${r.name}` })),
                ...sharedNotif.map((r) => ({ v: r, l: `(shared) ${r}` })),
            ];
            const events = ["failure", "retry", "success", "sla_miss"];
            setMS("al_ev", a?.on_event || ["failure"], events);
            const form = () => `
                ${!notifRes.length ? '<div class="text-xs text-amber-500 p-3 rounded-lg bg-amber-500/10 mb-4">⚠ Add a notification (email) resource in Step 2 first.</div>' : ""}
                ${sel("resources", "al_res", resOpts, a?.resources?.[0] || "", "Reference to the notification resource.\ne.g. notification.email_alerts", true)}
                ${multiSel("on_event", "al_ev", events, a?.on_event || ["failure"], "Events that trigger this channel.\nfailure: run failed.\nsuccess: run completed.\nretry: retry run completed successfully.\nsla_miss: run exceeded sla_seconds threshold.")}
                ${fld("template (optional)", "al_tpl", "textarea", a?.template || "", "Pipeline: {pipeline_name}\nStatus: {status}\nRun ID: {run_id}\nDuration: {duration_seconds}s\nError: {error_message}", "Supports: {pipeline_name}, {status}, {run_id}, {duration_seconds}, {error_message}")}`;

            openModal(a ? "Edit Alert Channel" : "Add Alert Channel", form, () => saveAlert(editId));
        }
        function saveAlert(editId) {
            const resource = v("al_res");
            if (!resource) {
                alert("Select a resource");
                return false;
            }
            upsert(
                "alerts",
                {
                    id: editId || id(),
                    name: v("al_name") || "email_alert",
                    type: "email",
                    resources: [resource],
                    on_event: getMS("al_ev"),
                    template: v("al_tpl") || undefined,
                },
                editId
            );
            updateYAML();
            buildNav();
            renderStep();
            closeModal();
        }

        // STEP 8 - ADVANCED
        function step8() {
            const rm = S.run_monitor,
                sc = S.storage_cleanup,
                ep = S.error_policy;
            return (
                stepHeader(
                    "Advanced",
                    "Configuration",
                    "Run monitor, storage cleanup and error policy. Recommended for production deployments."
                ) +
                `
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between">
                                            <span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4.9 19.1C1 15.2 1 8.8 4.9 4.9" /><path d="M7.8 16.2c-2.3-2.3-2.3-6.1 0-8.5" /><circle cx="12" cy="12" r="2" /><path d="M16.2 7.8c2.3 2.3 2.3 6.1 0 8.5" /><path d="M19.1 4.9C23 8.8 23 15.2 19.1 19.1" /></svg>run_monitor</span>
                                            ${S.shared.run_monitor ? '<span class="text-[10px] bg-blue-500/10 text-blue-400 px-2 py-0.5 rounded border border-blue-500/20">Shared Default Available</span>' : ""}
                                        </div>
                                        <p class="text-xs dark:text-slate-500 text-slate-400 mb-4">Required for sla_miss detection and retry alerting. Without it, no alert events will be dispatched.</p>
                                        ${boolToggle("Enable Run Monitor", "rm_en", rm.enabled, "Global Dagster sensor that watches all pipeline runs and emits AlertEvent objects to the alert dispatcher.")}
                                        <div id="rm_body" class="${rm.enabled ? "" : "hidden"} mt-4 grid grid-cols-3 gap-4">
                                            ${fld("name", "rm_name", "text", rm.name, "axon_run_monitor", "Unique sensor name in the Dagster workspace.")}
                                            ${fld("interval_seconds", "rm_int", "number", rm.interval_seconds, 60, "How frequently to poll for completed runs.\nDefault: 60")}
                                            ${statusToggle(rm.status || "active", "rm_st")}
                                        </div>
                                    </div>
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between">
                                            <span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 6h18" /><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6" /><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2" /></svg>Storage Cleanup</span>
                                            ${S.shared.storage_cleanup ? '<span class="text-[10px] bg-blue-500/10 text-blue-400 px-2 py-0.5 rounded border border-blue-500/20">Shared Default Available</span>' : ""}
                                        </div>
                                        <p class="text-xs dark:text-slate-500 text-slate-400 mb-4">Parquet and hybrid IO Managers write staging files to /tmp/axon_storage/. Auto-cleanup prevents disk exhaustion.</p>
                                        ${boolToggle("Enable Storage Cleanup", "sc_en", sc.enabled, "Registers a built-in job+schedule that deletes files older than days_old from the specified directories.")}
                                        <div id="sc_body" class="${sc.enabled ? "" : "hidden"} mt-4">
                                            <div class="grid grid-cols-2 gap-4 mb-4">
                                                ${fld("name", "sc_name", "text", sc.name || "axon_storage_cleanup", "axon_storage_cleanup", "Unique name for the cleanup job/schedule.")}
                                                ${statusToggle(sc.status || "active", "sc_st")}
                                            </div>
                                            <div class="grid grid-cols-2 gap-4 mb-4">
                                                ${fld("days_old", "sc_days", "number", sc.days_old, 7, "Files older than this many days will be deleted.\nDefault: 7")}
                                                ${fld("cron", "sc_cron", "text", sc.cron, "0 2 * * *", "Schedule for the cleanup job.\nDefault: 2 AM daily")}
                                            </div>
                                            ${tagsInput("directories", "sc_dirs", sc.directories || ["/tmp/axon_storage"], "List of directories to clean. Typically /tmp/axon_storage", "/tmp/axon_storage + Enter")}
                                        </div>
                                    </div>
                                    <div class="card">
                                        <div class="card-title flex items-center justify-between">
                                            <span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3Z" /><path d="M12 9v4" /><path d="M12 17h.01" /></svg>Error Policy</span>
                                            ${S.shared.error_policy ? '<span class="text-[10px] bg-blue-500/10 text-blue-400 px-2 py-0.5 rounded border border-blue-500/20">Shared Default Available</span>' : ""}
                                        </div>
                                        <p class="text-xs dark:text-slate-500 text-slate-400 mb-4">Pipeline-wide retry defaults and SLA monitoring. Per-job error_policy overrides these for specific jobs.</p>
                                        ${boolToggle("Enable Error Policy", "ep_en", ep.enabled, "Adds sla_seconds and default_retry to the YAML. Overridable per job.")}
                                        <div id="ep_body" class="${ep.enabled ? "" : "hidden"} mt-4 grid grid-cols-2 gap-x-4 gap-y-1">
                                            ${fld("sla_seconds", "ep_sla", "number", ep.sla_seconds, 10800, "Alert if run exceeds this duration.\nDefault: 10800 (3 hours). Triggers SLA_MISS event.")}
                                            ${statusToggle(ep.status || "active", "ep_st")}
                                            ${fld("max_retries", "ep_ret", "number", ep.max_retries, 3, "Default max retry attempts.\nOverridable per job.\nDefault: 3")}
                                            ${fld("backoff_seconds", "ep_back", "number", ep.backoff_seconds, 60, "Wait between retry attempts.\nDefault: 60")}
                                        </div>
                                    </div>

                                    ${navBtns("Alerts", "Export", 7, 9, "saveAdvanced()")}`
            );
        }
        function bindStepEvents(n) {
            if (n === 8) {
                ["rm_en", "sc_en", "ep_en"].forEach((iid) => {
                    const el = document.getElementById(iid);
                    if (!el) return;
                    const suffix = iid.replace("_en", "");
                    el.addEventListener("change", function () {
                        const body = document.getElementById(suffix + "_body");
                        if (body) body.classList.toggle("hidden", !this.checked);
                        const lbl = document.getElementById(iid + "_lbl");
                        if (lbl) lbl.textContent = this.checked ? "Enabled" : "Disabled";
                    });
                });
                // re-sync tag store for sc_dirs
                setTS("sc_dirs", S.storage_cleanup.directories || ["/tmp/axon_storage"]);
            }
        }
        function saveAdvanced() {
            S.run_monitor = {
                enabled: document.getElementById("rm_en")?.checked || false,
                name: v("rm_name") || "axon_run_monitor",
                interval_seconds: parseInt(v("rm_int")) || 60,
                status: getStatus("rm_st"),
            };
            S.storage_cleanup = {
                enabled: document.getElementById("sc_en")?.checked || false,
                name: v("sc_name") || "axon_storage_cleanup",
                days_old: parseInt(v("sc_days")) || 7,
                cron: v("sc_cron") || "0 2 * * *",
                directories: getTS("sc_dirs"),
                status: getStatus("sc_st"),
            };
            S.error_policy = {
                enabled: document.getElementById("ep_en")?.checked || false,
                sla_seconds: parseInt(v("ep_sla")) || 10800,
                max_retries: parseInt(v("ep_ret")) || 3,
                backoff_seconds: parseInt(v("ep_back")) || 60,
                status: getStatus("ep_st"),
            };
            updateYAML();
        }

        // STEP 9 - EXPORT
        function step9() {
            const yaml = generateYAML();
            const filename = S.path
                ? S.path.split("/").pop()
                : (S.pipeline.name || "pipeline").replace(/\s+/g, "_") + ".yaml";
            const advCount = [S.run_monitor.enabled, S.storage_cleanup.enabled, S.error_policy.enabled].filter(
                Boolean
            ).length;
            const counts = [
                ["Resources", S.resources.length],
                ["IO Managers", S.io_managers.length],
                ["Assets", S.assets.length],
                ["Jobs", S.jobs.length],
                ["Schedules", S.schedules.length],
                ["Sensors", S.sensors.length],
                ["Alerts", S.alerts.length],
                ["Advanced Configs", advCount],
            ];
            return (
                stepHeader(
                    "Export",
                    "YAML",
                    "Your pipeline configuration is ready to download or save directly to the project."
                ) +
                `
                                    <div class="card mb-4">
                                        <div class="card-title"><span style="display:inline-flex;align-items:center;gap:6px;"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4.5 16.5c-1.5 1.26-2 5-2 5s3.74-.5 5-2c.71-.84.7-2.13-.09-2.91a2.18 2.18 0 0 0-2.91-.09z" /><path d="m12 15-3-3a22 22 0 0 1 2-3.95A12.88 12.88 0 0 1 22 2c0 2.72-.78 7.5-6 11a22.35 22.35 0 0 1-4 2z" /><path d="M9 12H4s.55-3.03 2-4c1.62-1.08 5 0 5 0" /><path d="M12 15v5s3.03-.55 4-2c1.08-1.62 0-5 0-5" /></svg>Summary</span></div>
                                        <div class="grid grid-cols-4 gap-3">
                                            ${counts
                    .map(
                        ([
                            l,
                            n,
                        ]) => `<div class="p-3 rounded-lg border dark:border-slate-800 border-slate-100 dark:bg-slate-900/50 bg-slate-50/50">
        <div class="text-[10px] uppercase font-bold dark:text-slate-500 text-slate-400 mb-1">${l}</div>
        <div class="text-xl font-bold dark:text-white text-slate-900">${n}</div>
      </div>`
                    )
                    .join("")}
                                        </div>
                                    </div>

                                    <div class="card">
                                        <div class="card-title">Save Options</div>
                                        <div class="flex flex-col gap-4">
                                            <div class="flex flex-col gap-2">
                                                <label class="form-label">Target Filename</label>
                                                <div class="flex flex-wrap gap-2">
                                                    <input type="text" id="export_fn" class="form-input font-mono flex-1 min-w-[200px]" value="${filename}">
                                                    <button onclick="saveToProject()" id="btn-save-project" class="btn-primary whitespace-nowrap">
                                                        <i data-lucide="save" style="width:14px;height:14px"></i>
                                                        Save as New
                                                    </button>
                                                    ${S.path
                    ? `
                                                    <button onclick="saveToProject('${S.path}')" id="btn-update-project" class="btn-primary whitespace-nowrap !bg-green-600 hover:!bg-green-500 !border-none !text-white">
                                                        <i data-lucide="save" style="width:14px;height:14px"></i>
                                                        Update Existing: ${filename}
                                                    </button>`
                    : ""
                }
                                                </div>
                                                <p class="form-hint">Saves the YAML file to your project's <code>pipelines/</code> directory.</p>
                                            </div>

                                            <div class="divider"></div>

                                            <div class="flex items-center justify-between">
                                                <div>
                                                    <div class="text-sm font-semibold dark:text-slate-200 text-slate-700">Download Locally</div>
                                                    <p class="text-[11px] dark:text-slate-500 text-slate-400">Save a copy to your computer's downloads folder.</p>
                                                </div>
                                                <button onclick="downloadYAML()" class="btn-secondary">
                                                    <i data-lucide="download" style="width:14px;height:14px"></i>
                                                    Download .yaml
                                                </button>
                                            </div>
                                        </div>
                                    </div>
                                    ${navBtns("Advanced Settings", false, 8, 9)}`
            );
        }

        async function saveToProject(existingPath = null) {
            const yaml = generateYAML();
            const filename = existingPath || document.getElementById("export_fn").value || "pipeline.yaml";
            const btn = document.getElementById(existingPath ? "btn-update-project" : "btn-save-project");
            const originalText = btn.innerHTML;

            try {
                btn.disabled = true;
                btn.innerHTML =
                    '<i data-lucide="loader-2" class="animate-spin" style="width:16px;height:16px"></i> Saving...';
                lucide.createIcons();

                const res = await fetch("/save", {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({ filename, yaml }),
                });
                const data = await res.json();

                if (data.status === "success") {
                    btn.classList.remove("bg-amber-500", "hover:bg-amber-400");
                    btn.classList.add("bg-green-600");
                    btn.innerHTML = '<i data-lucide="check" style="width:16px;height:16px"></i> Saved!';
                    lucide.createIcons();
                    setTimeout(() => {
                        btn.classList.remove("bg-green-600");
                        btn.classList.add("bg-amber-500", "hover:bg-amber-400");
                        btn.innerHTML = originalText;
                        btn.disabled = false;
                        lucide.createIcons();
                    }, 2000);
                } else {
                    throw new Error(data.message || "Failed to save");
                }
            } catch (e) {
                alert("Save failed: " + e.message);
                btn.innerHTML = originalText;
                btn.disabled = false;
                lucide.createIcons();
            }
        }

        // ═══════════════ YAML GENERATOR ═══════════════
        function generateYAML() {
            const L = [];
            const line = (s = "") => L.push(s);
            const q = (s) =>
                typeof s === "string" && /[:#\[\]{ }&*|<>=!%@`\n]/.test(s)
                    ? `"${s.replace(/"/g, '\\"')}"`
                    : String(s || "");

            line("api_version: v1");
            line();
            if (S.pipeline.name) {
                line("pipeline:");
                line(`  name: ${q(S.pipeline.name)}`);
                line(`  version: "${S.pipeline.version || "1.0.0"}"`);
                if (S.pipeline.owner) line(`  owner: ${q(S.pipeline.owner)}`);
                if (S.pipeline.description) line(`  description: ${q(S.pipeline.description)}`);
                line(`  status: ${S.pipeline.status || "active"}`);
                line();
            }
            const dbR = S.resources.filter((r) => r.category === "database");
            const fileR = S.resources.filter((r) => r.category === "file");
            const notifR = S.resources.filter((r) => r.category === "notification");
            if (S.resources.length) {
                line("resources:");
                if (dbR.length) {
                    line("  database:");
                    dbR.forEach((r) => {
                        const c = r.config || {};
                        line(`    ${r.name}:`);
                        line(`      type: ${r.db_type}`);
                        line(`      config:`);
                        if (c.host) line(`        host: ${q(c.host)}`);
                        const dp = r.db_type === "oracle" ? 1521 : r.db_type === "postgres" ? 5432 : 3306;
                        if (c.port && c.port !== dp) line(`        port: ${c.port}`);
                        if (r.db_type === "oracle") {
                            if (c.service_name) line(`        service_name: ${q(c.service_name)}`);
                            else if (c.sid) line(`        sid: ${q(c.sid)}`);
                        }
                        if (c.database) line(`        database: ${q(c.database)}`);
                        if (c.user) line(`        user: ${q(c.user)}`);
                        if (c.password) line(`        password: {"env": "${c.password}"}`);
                        if (c.schema) line(`        schema: ${q(c.schema)}`);
                        if (c.sslmode) line(`        sslmode: ${c.sslmode}`);
                        if (c.charset && c.charset !== "utf8mb4") line(`        charset: ${c.charset}`);
                        if (c.pool_size && c.pool_size !== 5) line(`        pool_size: ${c.pool_size}`);
                        if (c.pool_timeout && c.pool_timeout !== 30)
                            line(`        pool_timeout: ${c.pool_timeout}`);
                    });
                }
                if (fileR.length) {
                    line("  file:");
                    fileR.forEach((r) => {
                        line(`    ${r.name}:`);
                        line(`      type: file`);
                        line(`      config:`);
                        line(`        file_type: ${r.config?.file_type}`);
                    });
                }
                if (notifR.length) {
                    line("  notification:");
                    notifR.forEach((r) => {
                        const c = r.config || {};
                        line(`    ${r.name}:`);
                        line(`      type: email`);
                        line(`      config:`);
                        if (c.smtp_host) line(`        smtp_host: ${q(c.smtp_host)}`);
                        if (c.smtp_port && c.smtp_port !== 587) line(`        smtp_port: ${c.smtp_port}`);
                        if (c.sender) line(`        sender: ${q(c.sender)}`);
                        if (c.recipients?.length) {
                            line(`        recipients:`);
                            c.recipients.forEach((r2) => line(`          - ${q(r2)}`));
                        }
                        if (c.use_tls === false) line(`        use_tls: false`);
                        if (c.password) line(`        password: {"env": "${c.password}"}`);
                    });
                }
                line();
            }
            if (S.io_managers.length) {
                line("io_managers:");
                S.io_managers.forEach((io) => {
                    line(`  ${io.name}:`);
                    if (io.resource) line(`    resource: ${io.resource}`);
                    line(`    config:`);
                    line(`      type: ${io.config?.type || "memory"}`);
                    if (io.config?.staging_dir) line(`      staging_dir: ${io.config.staging_dir}`);
                    if (io.config?.type === "hybrid" && io.config?.memory_threshold_mb)
                        line(`      memory_threshold_mb: ${io.config.memory_threshold_mb}`);
                });
                line();
            }
            if (S.assets.length) {
                line("assets:");
                S.assets.forEach((a, i) => {
                    if (i > 0) line();
                    line(`  - name: ${q(a.name)}`);
                    if (a.description) line(`    description: ${q(a.description)}`);
                    if (a.compute_kind) line(`    compute_kind: ${a.compute_kind}`);
                    if (a.resources?.length) {
                        line(`    resources:`);
                        a.resources.forEach((r) => line(`      - ${r}`));
                    }
                    if (a.io_manager) line(`    io_manager: ${a.io_manager}`);
                    if (a.depends_on?.length) {
                        line(`    depends_on:`);
                        a.depends_on.forEach((d) => line(`      - ${d}`));
                    }
                    const m = a.materialize || {};
                    line(`    materialize:`);
                    if (m.read_sql) {
                        if (m.read_sql.includes("\n")) {
                            line(`      read_sql: |`);
                            m.read_sql.split("\n").forEach((l) => line(`        ${l}`));
                        } else line(`      read_sql: "${m.read_sql.replace(/"/g, '\\"')}"`);
                    }
                    if (m.execute_sql && !m.target_table) {
                        if (m.execute_sql.includes("\n")) {
                            line(`      execute_sql: |`);
                            m.execute_sql.split("\n").forEach((l) => line(`        ${l}`));
                        } else line(`      execute_sql: "${m.execute_sql.replace(/"/g, '\\"')}"`);
                    }
                    if (m.target_table) {
                        line(`      target_table: ${q(m.target_table)}`);
                        if (m.load_strategy && m.load_strategy !== "append")
                            line(`      load_strategy: ${m.load_strategy}`);
                        if (m.upsert_keys?.length) {
                            line(`      upsert_keys:`);
                            m.upsert_keys.forEach((k) => line(`        - ${k}`));
                        }
                        if (m.batch_size && m.batch_size !== 1000) line(`      batch_size: ${m.batch_size}`);
                        if (m.pre_load_sql) {
                            line(`      pre_load_sql: |`);
                            m.pre_load_sql.split("\n").forEach((l) => line(`        ${l}`));
                        }
                        if (m.post_load_sql) {
                            line(`      post_load_sql: |`);
                            m.post_load_sql.split("\n").forEach((l) => line(`        ${l}`));
                        }
                    }
                    if (m.file_path) {
                        line(`      file_path: ${q(m.file_path)}`);
                        if (m.delimiter && m.delimiter !== ",") line(`      delimiter: "${m.delimiter}"`);
                        if (m.header_rows !== undefined && m.header_rows !== 1)
                            line(`      header_rows: ${m.header_rows}`);
                        if (m.footer_rows) line(`      footer_rows: ${m.footer_rows}`);
                        if (m.sheet_name) line(`      sheet_name: ${q(m.sheet_name)}`);
                        if (m.encoding && m.encoding !== "utf-8") line(`      encoding: ${q(m.encoding)}`);
                        if (m.skip_rows) line(`      skip_rows: ${m.skip_rows}`);
                        if (m.null_values?.length) {
                            line(`      null_values:`);
                            m.null_values.forEach((nv) => line(`        - ${q(nv)}`));
                        }
                    }
                    if (m.module) line(`      module: ${q(m.module)}`);
                    if (m.function) line(`      function: ${q(m.function)}`);
                    if (a.columns?.length) {
                        line(`    columns:`);
                        a.columns.forEach((c) => {
                            line(`      - name: ${c.name}`);
                            line(`        to: ${c.to}`);
                            if (c.format) line(`        format: ${q(c.format)}`);
                            if (c.as) line(`        as: ${c.as}`);
                            if (c.on_failure && c.on_failure !== "error")
                                line(`        on_failure: ${c.on_failure}`);
                        });
                    }
                    if (a.partitions) {
                        const p = a.partitions;
                        line(`    partitions:`);
                        line(`      type: ${p.type}`);
                        if (p.start_date) line(`      start_date: "${p.start_date}"`);
                        if (p.timezone) line(`      timezone: ${q(p.timezone)}`);
                        if (p.fmt) line(`      fmt: "${p.fmt}"`);
                        if (p.values?.length) {
                            line(`      values:`);
                            p.values.forEach((pv) => line(`        - ${q(pv)}`));
                        }
                    }
                });
                line();
            }
            if (S.jobs.length) {
                line("jobs:");
                S.jobs.forEach((j, i) => {
                    if (i > 0) line();
                    line(`  - name: ${q(j.name)}`);
                    if (j.description) line(`    description: ${q(j.description)}`);
                    if (j.assets?.length) {
                        line(`    assets:`);
                        j.assets.forEach((a) => line(`      - ${a}`));
                    }
                    if (j.executor) line(`    executor: ${j.executor}`);
                });
                line();
            }
            if (S.schedules.length) {
                line("schedules:");
                S.schedules.forEach((s, i) => {
                    if (i > 0) line();
                    line(`  - name: ${q(s.name)}`);
                    line(`    job: ${q(s.job)}`);
                    line(`    cron: "${s.cron}"`);
                    if (s.execution_timezone) line(`    execution_timezone: "${s.execution_timezone}"`);
                    if (s.status && s.status !== "active") line(`    status: ${s.status}`);
                });
                line();
            }
            if (S.sensors.length) {
                line("sensors:");
                S.sensors.forEach((s, i) => {
                    if (i > 0) line();
                    line(`  - name: ${q(s.name)}`);
                    line(`    type: ${s.type}`);
                    line(`    job: ${q(s.job)}`);
                    if (s.resources?.length) {
                        line(`    resources:`);
                        s.resources.forEach((r) => line(`      - ${r}`));
                    }
                    if (s.status && s.status !== "active") line(`    status: ${s.status}`);
                    line(`    config:`);
                    const c = s.config || {};
                    if (s.type === "file_trigger") {
                        line(`      directory: ${q(c.directory)}`);
                        if (c.pattern && c.pattern !== "*") line(`      pattern: "${c.pattern}"`);
                        if (c.interval_seconds && c.interval_seconds !== 60)
                            line(`      interval_seconds: ${c.interval_seconds}`);
                    } else {
                        if (c.read_sql) {
                            if (c.read_sql.includes("\n")) {
                                line(`      read_sql: |`);
                                c.read_sql.split("\n").forEach((l) => line(`        ${l}`));
                            } else line(`      read_sql: "${c.read_sql.replace(/"/g, '\\"')}"`);
                        }
                        if (c.interval_seconds && c.interval_seconds !== 300)
                            line(`      interval_seconds: ${c.interval_seconds}`);
                    }
                });
                line();
            }
            if (S.alerts.length) {
                line("alerts:");
                line("  channels:");
                S.alerts.forEach((a, i) => {
                    if (i > 0) line();
                    line(`    - name: ${q(a.name || "email_alert")}`);
                    line(`      type: ${a.type || "email"}`);
                    if (a.resources?.length) {
                        line(`      resources:`);
                        a.resources.forEach((r) => line(`        - ${r}`));
                    }
                    if (a.on_event?.length) {
                        line(`      on_event:`);
                        a.on_event.forEach((e) => line(`        - ${e}`));
                    }
                    if (a.template) {
                        line(`      template: |`);
                        a.template.split("\n").forEach((l) => line(`        ${l}`));
                    }
                });
                line();
            }
            if (S.run_monitor.enabled) {
                line("run_monitor:");
                line(`  status: ${S.run_monitor.status || "active"}`);
                line(`  name: ${q(S.run_monitor.name || "axon_run_monitor")}`);
                if (S.run_monitor.interval_seconds && S.run_monitor.interval_seconds !== 60)
                    line(`  interval_seconds: ${S.run_monitor.interval_seconds}`);
                line();
            }
            if (S.storage_cleanup.enabled) {
                line("storage_cleanup:");
                line(`  status: ${S.storage_cleanup.status || "active"}`);
                line(`  name: ${q(S.storage_cleanup.name || "axon_storage_cleanup")}`);
                line(`  days_old: ${S.storage_cleanup.days_old || 7}`);
                line(`  cron: "${S.storage_cleanup.cron || "0 2 * * *"}"`);
                if (S.storage_cleanup.directories?.length) {
                    line(`  directories:`);
                    S.storage_cleanup.directories.forEach((d) => line(`    - ${q(d)}`));
                }
                line();
            }
            if (S.error_policy.enabled) {
                line("error_policy:");
                line(`  status: ${S.error_policy.status || "active"}`);
                line(`  sla_seconds: ${S.error_policy.sla_seconds || 10800}`);
                line(`  default_retry:`);
                line(`    max_retries: ${S.error_policy.max_retries || 3}`);
                line(`    backoff_seconds: ${S.error_policy.backoff_seconds || 60}`);
                line();
            }
            return L.join("\n").trimEnd();
        }

        // ═══════════════ YAML HIGHLIGHT ═══════════════
        function hlYAML(yaml) {
            return yaml
                .split("\n")
                .map((line) => {
                    if (line.trim().startsWith("#")) return `<span class="y-c">${esc(line)}</span>`;
                    const km = line.match(/^(\s*)([a-zA-Z_][a-zA-Z0-9_-]*)(:)(.*)$/);
                    if (km) {
                        const [, ws, key, col, rest] = km;
                        return `${esc(ws)}<span class="y-k">${esc(key)}</span>${col}${colorVal(rest)}`;
                    }
                    const lm = line.match(/^(\s*-\s+)(.*)$/);
                    if (lm) return `${esc(lm[1])}<span class="y-s">${esc(lm[2])}</span>`;
                    return `<span class="y-c">${esc(line)}</span>`;
                })
                .join("\n");
        }
        function colorVal(v) {
            const t = v.trim();
            if (!t) return "";
            if (t === "true" || t === "false") return ` <span class="y-b">${esc(t)}</span>`;
            if (/^\-?\d+(\.\d+)?$/.test(t)) return ` <span class="y-n">${esc(t)}</span>`;
            return ` <span class="y-s">${esc(t)}</span>`;
        }

        function updateYAML() {
            const y = generateYAML();
            const el = document.getElementById("yaml-output");
            if (el) el.innerHTML = hlYAML(y);
            buildNav();
            saveS();
        }

        // ═══════════════ MODAL ═══════════════
        function openModal(title, formFn, onSave, showSave = true) {
            document.getElementById("modal-title").textContent = title;
            document.getElementById("modal-body").innerHTML = typeof formFn === "function" ? formFn() : formFn;
            const saveBtn = document.getElementById("modal-save");
            saveBtn.onclick = () => {
                if (onSave() !== false) {
                }
            };
            saveBtn.style.display = showSave ? "" : "none";
            document.getElementById("modal-overlay").classList.remove("hidden");
            document.getElementById("modal-overlay").classList.add("flex");
            // bind toggle labels
            document.querySelectorAll('[id$="_lbl"]').forEach((el) => {
                const iid = el.id.replace("_lbl", "");
                const inp = document.getElementById(iid);
                if (inp && inp.type === "checkbox")
                    inp.addEventListener("change", function () {
                        el.textContent = this.checked ? "Enabled" : "Disabled";
                    });
            });
        }
        function closeModal() {
            document.getElementById("modal-overlay").classList.add("hidden");
            document.getElementById("modal-overlay").classList.remove("flex");
        }
        document.getElementById("modal-overlay").addEventListener("click", function (e) {
            if (e.target === this) closeModal();
        });

        // ═══════════════ UTILS ═══════════════
        function v(id) {
            const el = document.getElementById(id);
            return el ? el.value.trim() : "";
        }
        function emptyBox(msg) {
            return `<div class="empty-box"><div class="text-[11px] leading-relaxed whitespace-pre">${msg}</div></div>`;
        }
        function del(col, iid) {
            if (!confirm("Remove this item?")) return;
            S[col] = S[col].filter((x) => x.id !== iid);
            saveS();
            updateYAML();
            buildNav();
            renderStep();
        }
        function upsert(col, item, editId) {
            if (editId) {
                const i = S[col].findIndex((x) => x.id === editId);
                S[col][i] = item;
            } else S[col].push(item);
            saveS();
        }

        async function openBrowsePipelines() {
            try {
                const res = await fetch("/api/list");
                const data = await res.json();
                const files = data.files || [];

                const tree = {};
                files.forEach((f) => {
                    const parts = f.split("/");
                    let curr = tree;
                    parts.forEach((p, i) => {
                        if (!curr[p]) curr[p] = i === parts.length - 1 ? null : {};
                        curr = curr[p];
                    });
                });

                function renderTree(node, path = "") {
                    // Group folders first, then sort alphabetically
                    const entries = Object.entries(node).sort(([a, subA], [b, subB]) => {
                        const isFolderA = subA !== null;
                        const isFolderB = subB !== null;
                        if (isFolderA !== isFolderB) return isFolderA ? -1 : 1;
                        return a.localeCompare(b);
                    });

                    let html =
                        '<div class="flex flex-col gap-1 ml-4 pl-2 border-l dark:border-slate-800 border-slate-100">';
                    entries.forEach(([name, sub]) => {
                        const fullPath = path ? `${path}/${name}` : name;
                        if (sub === null) {
                            html += `<div onclick="loadPipeline('${fullPath}')" class="flex items-center gap-2 p-1.5 rounded hover:bg-[var(--muted)] cursor-pointer text-xs transition-colors">
                                <i data-lucide="file-text" style="width:14px;height:14px;color:var(--muted-fg);opacity:0.7"></i>
                                <span style="color:var(--foreground);opacity:0.9">${name}</span>
                            </div>`;
                        } else {
                            html += `<details class="group" open>
                                <summary class="flex items-center gap-2 p-1.5 rounded hover:bg-[var(--muted)] cursor-pointer text-xs transition-colors list-none">
                                    <i data-lucide="folder" class="group-open:hidden" style="width:14px;height:14px;color:var(--muted-fg)"></i>
                                    <i data-lucide="folder-open" class="hidden group-open:block" style="width:14px;height:14px;color:var(--muted-fg)"></i>
                                    <span style="color:var(--foreground);font-weight:600">${name}</span>
                                </summary>
                                ${renderTree(sub, fullPath)}
                            </details>`;
                        }
                    });
                    return html + "</div>";
                }

                openModal(
                    "Browse Pipelines",
                    () => `
                                        <div class="pipelines-tree max-h-96 overflow-y-auto mb-4">
                                            <div class="flex items-center gap-2 mb-3 px-1 text-[11px] uppercase tracking-wider font-semibold text-[var(--muted-fg)]">
                                                <i data-lucide="folder-open" style="width:12px;height:12px"></i>
                                                Pipelines Directory
                                            </div>
                                            ${renderTree(tree)}
                                        </div>
                `,
                    () => {
                        closeModal();
                    },
                    false
                );
                lucide.createIcons();
            } catch (e) {
                alert("Failed to load pipeline list");
            }
        }

        async function loadPipeline(path) {
            if (!confirm(`Open "${path}"? Any unsaved changes will be lost.`)) return;
            try {
                const res = await fetch(`/api/read?path=${encodeURIComponent(path)}`);
                const data = await res.json();
                if (data.content) {
                    const event = { target: { result: data.content } };
                    // simulate FileReader onload
                    await handleYAMLUpload(data.content, path);
                    closeModal();
                }
            } catch (e) {
                alert("Failed to read pipeline file");
            }
        }

        async function handleYAMLUpload(content, path = "") {
            try {
                const p = jsyaml.load(content);
                const pl = p.pipeline || {};
                S.path = path;

                // Detect shared config
                S.is_shared = (path && path.toLowerCase().includes("shared.yaml")) || (!p.pipeline && p.resources);

                S.pipeline = {
                    name: pl.name || (S.is_shared ? "Shared Configurations" : ""),
                    version: pl.version || "1.0.0",
                    owner: pl.owner || "",
                    description: pl.description || "",
                    status: pl.status || "active",
                };

                S.resources = [];
                if (p.resources) {
                    ["database", "file", "notification"].forEach((cat) => {
                        const c = p.resources[cat];
                        if (!c) return;
                        Object.entries(c).forEach(([name, data]) => {
                            const cfg = data.config || {};
                            const pw = typeof cfg.password === "object" ? cfg.password.env : cfg.password;
                            S.resources.push({
                                id: id(),
                                category: cat,
                                name,
                                db_type: cat === "database" ? data.type : cat === "file" ? cfg.file_type : "email",
                                config: { ...cfg, password: pw },
                            });
                        });
                    });
                }
                S.io_managers = [];
                if (p.io_managers)
                    Object.entries(p.io_managers).forEach(([name, data]) =>
                        S.io_managers.push({ id: id(), name, resource: data.resource, config: data.config || {} })
                    );
                S.assets = [];
                if (p.assets)
                    p.assets.forEach((a) =>
                        S.assets.push({
                            id: id(),
                            name: a.name,
                            description: a.description,
                            compute_kind: a.compute_kind || "sql",
                            io_manager: a.io_manager,
                            resources: a.resources || [],
                            depends_on: a.depends_on || [],
                            materialize: a.materialize || {},
                            columns: a.columns || [],
                            partitions: a.partitions,
                        })
                    );
                S.jobs = [];
                if (p.jobs)
                    p.jobs.forEach((j) =>
                        S.jobs.push({
                            id: id(),
                            name: j.name,
                            description: j.description,
                            asset_selection: j.asset_selection || [],
                            error_policy: j.error_policy,
                        })
                    );
                S.schedules = [];
                if (p.schedules)
                    p.schedules.forEach((s) =>
                        S.schedules.push({
                            id: id(),
                            name: s.name,
                            job: s.job,
                            cron: s.cron,
                            execution_timezone: s.execution_timezone || "US/Eastern",
                            status: s.status || "active",
                        })
                    );
                S.sensors = [];
                if (p.sensors)
                    p.sensors.forEach((s) =>
                        S.sensors.push({
                            id: id(),
                            name: s.name,
                            type: s.type,
                            job: s.job,
                            status: s.status || "active",
                            config: s.config || {},
                        })
                    );
                S.alerts = [];
                if (p.alerts?.channels)
                    p.alerts.channels.forEach((a) =>
                        S.alerts.push({
                            id: id(),
                            name: a.name || "email_alert",
                            type: a.type || "email",
                            resources: a.resources || (a.resource ? [a.resource] : []),
                            on_event: a.on_event || a.notify_on || [],
                            template: a.template,
                        })
                    );

                S.run_monitor = p.run_monitor
                    ? { enabled: true, ...p.run_monitor }
                    : { enabled: false, name: "axon_run_monitor", status: "active", interval_seconds: 60 };
                S.storage_cleanup = p.storage_cleanup
                    ? { enabled: true, ...p.storage_cleanup }
                    : {
                        enabled: false,
                        name: "axon_storage_cleanup",
                        status: "active",
                        days_old: 7,
                        cron: "0 2 * * *",
                        directories: ["/tmp/axon_storage"],
                    };
                S.error_policy = p.error_policy
                    ? {
                        enabled: true,
                        sla_seconds: p.error_policy.sla_seconds || 10800,
                        max_retries: p.error_policy.default_retry?.max_retries || 3,
                        backoff_seconds: p.error_policy.default_retry?.backoff_seconds || 60,
                    }
                    : { enabled: false, sla_seconds: 10800, max_retries: 3, backoff_seconds: 60 };

                document.getElementById("pipeline-title").textContent = S.pipeline.name || "Untitled Pipeline";
                saveS();
                updateYAML();

                if (S.is_shared) {
                    goStep(1);
                    showToast(
                        "Identity, Assets, Jobs, Schedules, and Sensors are disabled for shared configurations",
                        "info"
                    );
                } else {
                    goStep(0);
                }
            } catch (err) {
                alert("Failed to parse YAML:\n" + err.message);
                console.error(err);
            }
        }

        // ═══════════════ EXPORT ═══════════════
        function downloadYAML() {
            const y = generateYAML();
            const fn = (S.pipeline.name || "pipeline").replace(/\s+/g, "_") + ".yaml";
            const a = document.createElement("a");
            a.href = URL.createObjectURL(new Blob([y], { type: "text/yaml" }));
            a.download = fn;
            a.click();
        }
        function copyYAML() {
            navigator.clipboard.writeText(generateYAML()).then(() => {
                const b =
                    document.querySelector(".yaml-header .copy-btn") ||
                    document.querySelector("#right-sidebar button");
                if (b) {
                    const o = b.textContent;
                    b.textContent = "✓";
                    setTimeout(() => (b.textContent = o), 1500);
                }
            });
        }

        // ═══════════════ UPLOAD ═══════════════
        document.getElementById("upload-input").addEventListener("change", function (e) {
            const file = e.target.files[0];
            if (!file) return;
            const r = new FileReader();
            r.onload = async (pe) => {
                await handleYAMLUpload(pe.target.result, file.name);
            };
            r.readAsText(file);
            this.value = "";
        });

        // ═══════════════ SIDEBAR COLLAPSE ═══════════════
        document.getElementById("btn-left-collapse").addEventListener("click", () => {
            const sb = document.getElementById("left-sidebar");
            sb.style.width = sb.offsetWidth > 40 ? "0" : "13rem";
            sb.style.overflow = sb.offsetWidth > 40 ? "hidden" : "";
        });
        document.getElementById("btn-right-collapse").addEventListener("click", () => {
            const sb = document.getElementById("right-sidebar");
            sb.style.width = sb.offsetWidth > 40 ? "0" : "20rem";
        });

        // ═══════════════ THEME ═══════════════
        const root = document.getElementById("root");
        let isDark = localStorage.getItem("axon_theme") !== "light";
        function applyTheme() {
            root.classList.toggle("dark", isDark);
            document.getElementById("theme-icon-sun").style.display = isDark ? "" : "none";
            document.getElementById("theme-icon-moon").style.display = isDark ? "none" : "";
            document.querySelector("#yaml-output")?.classList.toggle("light", !isDark);
        }
        document.getElementById("btn-theme").addEventListener("click", () => {
            isDark = !isDark;
            localStorage.setItem("axon_theme", isDark ? "dark" : "light");
            applyTheme();
        });
        applyTheme();

        // ═══════════════ INITIALIZE ═══════════════
        loadS();
        loadShared().then(() => {
            buildNav();
            renderStep();
            updateYAML();
            lucide.createIcons();
        });
    </script>
</body>

</html>
EOF

echo "Axon source reconstruction complete!"
chmod +x rebuild.sh

# Axon

**A declarative ETL/ELT orchestration framework powered by Dagster and driven entirely by YAML configuration.**

> **Schema Version:** `v1` &nbsp;·&nbsp; **Runtime:** Python 3.10+ &nbsp;·&nbsp; **Orchestrator:** Dagster

---

## Overview

Axon eliminates boilerplate pipeline code by translating YAML declarations into fully functional Dagster assets, jobs, schedules, sensors, and alerts. Instead of writing Python for every new pipeline, teams define their data flows declaratively — Axon handles all the wiring.

It supports two execution paradigms:

- **YAML-Native Pipelines** — Define extraction, transformation, loading, dependencies, scheduling, and alerting purely in YAML. No Python code is necessary. Axon dynamically constructs Dagster Ops and Assets at startup through a factory pattern.
- **Script Orchestration (Ops Mode)** — Use YAML as a thin orchestration layer around existing Python scripts. Axon imports and executes the specified module/function, captures output, manages the runtime environment, and enforces DAG ordering. This lets teams bring legacy scripts into Dagster without rewriting them.

Both paradigms register their components into a single Dagster workspace automatically.

### Core Design Principles

**YAML-First.** Pipelines are declared, not coded. Every aspect of a pipeline — its sources, targets, transformations, schedule, alerting, and retry logic — is expressed in a single `.yaml` file. This makes pipelines auditable, version-controllable, and readable by non-engineers.

**DRY & KISS.** A small set of shared execution components (`_render_template`, `_execute_sql_statement`) handle all core actions — SQL execution, shell commands, Python invocation — with consistent parameter handling and logging throughout. There is no duplication between DB types or asset kinds.

**Enterprise-Grade Observability.** Axon is built around Dagster's UI. A dedicated console logger routes `INFO`/`DEBUG` messages to Dagster's `stdout` tab and reserves `stderr` exclusively for `WARNING`, `ERROR`, and `CRITICAL` exceptions. Every asset materialization opens with an `INITIALIZING MATERIALIZATION` log entry marking execution boundaries. Ops automatically produce `dagster.Output` events that surface custom execution states directly into the UI's metadata tabs.

**Lazy Connections.** Database connections are never established at parse time. Axon only contacts a database when a pipeline asset or sensor actually runs — preventing startup crashes if a database is temporarily unavailable during `dagster parse` cycles.

---

## Table of Contents

- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Installation](#installation)
  - [Credentials](#credentials)
  - [Quick Start](#quick-start)
- [CLI Reference](#cli-reference)
- [Architecture](#architecture)

- **[YAML-Native Pipelines](#configuration-sections)**
  - [Configuration Sections](#configuration-sections)
    - [`api_version`](#api_version)
    - [`pipeline`](#pipeline)
    - [`resources`](#resources)
      - [Oracle](#oracle-type-oracle)
      - [PostgreSQL](#postgresql-type-postgres)
      - [MySQL](#mysql-type-mysql)
      - [File Resources](#file-resources-type-file)
      - [Email / Notification](#email--notification-resource-type-email)
    - [`io_managers`](#io_managers)
      - [Strategy Comparison](#strategy-comparison)
    - [`assets`](#assets)
      - [`materialize`](#materialize--read--write-configuration)
      - [Asset Classification](#asset-classification)
      - [`partitions`](#partitions--data-partitioning)
      - [`columns`](#columns--column-casting--renaming)
    - [`jobs`](#jobs)
    - [`schedules`](#schedules)
    - [`sensors`](#sensors)
      - [File Trigger](#file-trigger-sensor-type-file_trigger)
      - [DB Row Trigger](#db-row-trigger-sensor-type-db_row_trigger)
    - [`alerts`](#alerts)
    - [`run_monitor`](#run_monitor)
    - [`storage_cleanup`](#storage_cleanup)
    - [`error_policy`](#error_policy)
  - [Full Reference Configuration](#full-reference-configuration)
  - [Shared Configuration](#shared-configuration)

- **[Script Orchestration (Ops Mode)](#ops-mode--script-orchestration)**
  - [`pipeline`](#pipeline-1)
  - [`assets`](#assets-1)
  - [`jobs`](#jobs-1)
  - [`schedules`](#schedules-1)
  - [`sensors`](#sensors-1)
  - [Complete Ops Reference YAML](#complete-ops-reference-yaml)

- [Environment Variables](#environment-variables)
- [Design Decisions](#design-decisions)
- [Exception Hierarchy](#exception-hierarchy)
- [Project Layout](#project-layout)
- [Testing](#testing)

---

## Getting Started

### Prerequisites

- Python 3.10 or later
- Access to at least one supported data source (Oracle, PostgreSQL, MySQL, or a file path)
- Database driver packages installed (e.g. `cx_Oracle`, `psycopg2`, `pymysql`) — included via `pyproject.toml`

### Installation

```bash
# Clone the repository
git clone https://github.com/your-org/axon.git
cd axon

# Install the package in editable mode
pip install -e .
```

After installation, the `axon` CLI tool will be available in your path. Try running:

```bash
axon --help
```

### Credentials

Axon reads sensitive values from environment variables. You can export them directly or place them in a `.env` file at the project root:

```bash
# Option 1 — export directly
export ORACLE_PASSWORD=your_oracle_password
export PG_PASSWORD=your_postgres_password
export SMTP_PASSWORD=your_smtp_password

# Option 2 — .env file (auto-loaded at startup)
echo "ORACLE_PASSWORD=your_oracle_password" >> .env
echo "PG_PASSWORD=your_postgres_password" >> .env
```

### Quick Start

Axon provides a streamlined CLI for project scaffolding and pipeline design.

#### 1. Launch the YAML Wizard
The easiest way to build your first pipeline configuration is to use the interactive **YAML Wizard**. It provides a Dagster-inspired UI to help you define resources, assets, and jobs without manual syntax errors.

```bash
axon-yaml-wizard
```
This opens `http://localhost:8000` in your browser. Configure your pipeline and copy the generated YAML.

#### 2. Scaffold a New Project
Create a fully-configured Axon project structure with one command:

```bash
axon-create my_data_project
```

#### 3. Launch the Dagster UI
Axon projects are native Dagster projects. Launch the development server to see your pipelines:

```bash
dg dev
```
Open `http://localhost:3000` to view the Dagster UI.

---

## CLI Reference

The Axon CLI provides standalone binaries for project management and configuration design.

### `axon-yaml-wizard`
Launches the web-based YAML configuration builder.
- `--port`: Specify a custom port (default: 8000).
- `--no-browser`: Start the server without opening the browser automatically.

### `axon-create <project_name>`
Generates a new project directory with:
- `pipelines/`: Folder for your YAML configurations.
- `app/`: Folder for custom Python Ops.
- `workspace.yaml`: Unified entry point.
- `dagster.yaml`: Local instance config.
- `.env.sample`: Template for credentials.

---

## Configuration Sections

Axon uses a **builder pattern** to translate YAML into Dagster definitions at startup. Each section of a pipeline YAML file maps to a dedicated builder class that produces the corresponding Dagster object.

```mermaid
graph TD
    YAML["pipelines/**/*.yaml"] --> CL["ConfigLoader"]
    CL --> PC["PipelineConfig (Pydantic)"]
    PC --> PL["PipelineLoader"]
    PL --> RB["ResourceBuilder"]
    PL --> IOMB["IOManagerBuilder"]
    PL --> AB["AssetBuilder"]
    PL --> JB["JobBuilder"]
    PL --> SCB["ScheduleBuilder"]
    PL --> SEB["SensorBuilder"]
    PL --> ALB["AlertBuilder"]
    RB --> DEFS["Dagster Definitions"]
    IOMB --> DEFS
    AB --> DEFS
    JB --> DEFS
    SCB --> DEFS
    SEB --> DEFS
    ALB --> DEFS
```

### Startup Sequence

1. **ConfigLoader** scans all `.yaml` files under `pipelines/` — including `pipelines/shared/` and `pipelines/ops/` — automatically
2. Each file is parsed and validated against **Pydantic models** — invalid configs surface clear errors before any Dagster code runs
3. **PipelineLoader** orchestrates all builder calls and merges shared configuration from `pipelines/shared/`
4. All resulting Dagster definitions are registered into a single unified workspace

### Data Flow Between Assets

Axon uses a **two-asset model**: source assets read data, target assets write data. Data moves between them via the IO Manager.

```
Source Asset (DB or File)               Target Asset (DB or File)
──────────────────────────              ──────────────────────────
1. Resolve resource from context        1. Receive DataFrame from IO Manager
2. Execute pre-read SQL (if set)        2. Execute pre_load_sql (if set)
3. Read via DB engine or file reader    3. Write with chosen load_strategy
4. Fetch rows in batches                4. Execute post_load_sql (if set)
5. Apply column casts and renames       5. Emit row count to Dagster metadata
6. Yield Polars DataFrame               
   → serialised by IO Manager          
```

All sources — whether Oracle, PostgreSQL, MySQL, CSV, Excel, or Parquet — produce a **Polars DataFrame** as output. This gives every downstream asset a consistent, typed, in-memory representation to work with regardless of where the data came from.

### IO Manager Strategies

The IO Manager acts as the bridge between assets. It decides where to store the DataFrame between the source and target execution:

| Strategy | Behaviour | When to Use |
| :--- | :--- | :--- |
| `memory` | DataFrame lives in a thread-safe in-memory dict | Small datasets, dev/test |
| `parquet` | DataFrame spills to `/tmp/axon_storage/` as a Parquet file | Large datasets, production durability |
| `hybrid` | Auto-selects memory or parquet based on `memory_threshold_mb` | Recommended default for production |

---

## Configuration Sections

Every Axon pipeline is defined by a single YAML file. The sections below document every available field, their types, defaults, and usage. Each section includes an annotated YAML snippet showing exact field requirements.

---

### `api_version`

The `api_version` field declares the schema version of the configuration file. It exists for forward compatibility — future versions of Axon may introduce new schema features behind a version gate.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `api_version` | string | No | `v1` | Schema version. Currently the only supported value is `v1` |

```yaml
api_version: v1  # optional — default: v1
```

---

### `pipeline`

**Code Reference:** [`src/axon/core/models/pipeline.py`](src/axon/core/models/pipeline.py)

The `pipeline` block is the identity of your configuration file. The `name` field is the most important — it is used as the `group_name` for all assets registered from this file, which controls how they are grouped in the Dagster UI. Every asset, job, schedule, and sensor created from this YAML will be namespaced under this name.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique pipeline identifier. Used as `group_name` for all assets in the Dagster UI. Must be unique across all pipeline files |
| `version` | string | No | `1.0.0` | Semantic version of the pipeline. Useful for tracking changes over time |
| `owner` | string | No | `""` | Team or individual responsible for this pipeline |
| `description` | string | No | `""` | Human-readable description shown in the Dagster UI |
| `status` | string | No | `active` | `active` registers the pipeline normally. `inactive` causes the entire file to be skipped at load time — no assets, jobs, schedules, or sensors are created |

```yaml
pipeline:
  name: employee_etl          # REQUIRED — unique identifier across all pipelines
  version: "1.0.0"            # optional — default: "1.0.0"
  owner: data-team            # optional — shown in metadata
  description: "Extracts employee data from Oracle HR and loads into the analytics warehouse"
  status: active              # optional — active | inactive, default: active
```

> [!NOTE]
> Setting `status: inactive` is a clean way to disable a pipeline without deleting its YAML file. The entire pipeline — including its assets, jobs, schedules, and sensors — will be skipped at startup. This is useful for temporarily pausing pipelines during maintenance windows or debugging.

---

### `resources`

**Code Reference:** [`src/axon/core/models/resources.py`](src/axon/core/models/resources.py) · [`src/axon/builders/resources/__init__.py`](src/axon/builders/resources/__init__.py)

Resources define the connections Axon uses to read from and write to external systems. They are organised into three categories:

- `database` — Oracle, PostgreSQL, MySQL connections
- `file` — delimited text, Excel, and Parquet file handlers
- `notification` — email/SMTP for alerting

Resources are always referenced using **dot-notation**: `category.resource_name` (e.g. `database.db_oracle_hr`, `file.shared_csv`, `notification.email_alerts`). Internally, dot-notation keys are normalised to underscores for Dagster attribute access (e.g. `database_db_oracle_hr`).

#### Securing Passwords

Axon supports two ways to supply sensitive values. The `{"env": "VAR_NAME"}` form is strongly recommended for passwords because the value is **masked in the Dagster UI** and never written to logs.

| Mode | Syntax | Behaviour |
| :--- | :--- | :--- |
| String interpolation | `${VAR_NAME}` | The value is substituted at load time. Appears in plain text in the config object |
| EnvVar object | `{"env": "VAR_NAME"}` | Resolved at runtime by Dagster. **Masked in the UI** ✅ Recommended for all secrets |

---

#### Common Database Fields

The following fields apply to **all three database types** (`oracle`, `postgres`, `mysql`):

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.host` | string | **Yes** | — | Hostname or IP address of the database server |
| `config.user` | string | **Yes** | — | Database username to authenticate with |
| `config.password` | mixed | **Yes** | — | Password. Use `{"env": "VAR"}` to keep it out of logs and the Dagster UI |
| `config.pool_size` | int | No | `5` | Number of persistent connections in the connection pool |
| `config.pool_timeout` | int | No | `30` | Seconds to wait for a connection from the pool before raising an error |

> [!IMPORTANT]
> All database engines are created with `pool_pre_ping=True`. Before each query, SQLAlchemy checks whether the connection is still alive and reconnects if not. This makes Axon resilient to database restarts and idle connection timeouts in long-running Dagster deployments.

---

#### Oracle (`type: oracle`)

In addition to the common fields above, Oracle connections require either `service_name` or `sid` — not both.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.port` | int | No | `1521` | Oracle listener port |
| `config.service_name` | string | One of | — | Oracle service name. Use this for modern Oracle setups (mutually exclusive with `sid`) |
| `config.sid` | string | One of | — | Oracle SID. Use this for legacy Oracle setups (mutually exclusive with `service_name`) |

```yaml
resources:
  database:
    db_oracle_hr:                               # arbitrary name — referenced as database.db_oracle_hr
      type: oracle                              # REQUIRED
      config:
        host: oracle.db.example.com            # REQUIRED
        port: 1521                             # optional — default: 1521
        service_name: FREEPDB1                 # REQUIRED (one of service_name or sid)
        # sid: ORCL                            # alternative to service_name — use one, not both
        user: SYSTEM                           # REQUIRED
        password: { "env": "ORACLE_PASSWORD" } # REQUIRED — env form masks value in Dagster UI
        pool_size: 5                           # optional — default: 5
        pool_timeout: 30                       # optional — default: 30
```

---

#### PostgreSQL (`type: postgres`)

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.port` | int | No | `5432` | PostgreSQL listener port |
| `config.database` | string | **Yes** | — | Name of the target database to connect to |
| `config.schema` | string | No | — | Default schema search path. Sets `search_path` on the connection |
| `config.sslmode` | string | No | — | SSL enforcement mode. Options: `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full` |

```yaml
resources:
  database:
    db_pg_analytics:
      type: postgres                              # REQUIRED
      config:
        host: analytics.db.example.com           # REQUIRED
        port: 5432                               # optional — default: 5432
        database: analytics                      # REQUIRED — target database name
        user: etl_user                           # REQUIRED
        password: { "env": "PG_PASSWORD" }       # REQUIRED
        schema: public                           # optional — sets search_path on connect
        sslmode: require                         # optional — disable|allow|prefer|require|verify-ca|verify-full
        pool_size: 10                            # optional — default: 5
        pool_timeout: 30                         # optional — default: 30
```

---

#### MySQL (`type: mysql`)

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.port` | int | No | `3306` | MySQL listener port |
| `config.database` | string | **Yes** | — | Name of the target database to connect to |
| `config.charset` | string | No | `utf8mb4` | Connection character set. `utf8mb4` is recommended as it supports the full Unicode range including emoji |

```yaml
resources:
  database:
    db_mysql_legacy:
      type: mysql                                # REQUIRED
      config:
        host: legacy.db.example.com             # REQUIRED
        port: 3306                              # optional — default: 3306
        database: legacy_app                    # REQUIRED — target database name
        user: reader                            # REQUIRED
        password: { "env": "MYSQL_PASSWORD" }   # REQUIRED
        charset: utf8mb4                        # optional — default: utf8mb4
        pool_size: 5                            # optional — default: 5
        pool_timeout: 30                        # optional — default: 30
```

---

#### File Resources (`type: file`)

File resources define a handler for reading from or writing to flat files. The resource itself only declares the file format — the actual file path and format options are specified in the asset's `materialize` block.

Axon uses **Polars** for all file I/O, which means zero-copy reads and no pandas dependency.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.file_type` | string | **Yes** | — | File format handler. One of `delimited`, `excel`, or `parquet` |

```yaml
resources:
  file:
    shared_csv:
      type: file              # REQUIRED
      config:
        file_type: delimited  # REQUIRED — delimited (CSV/TSV/etc), excel, or parquet

    shared_excel:
      type: file              # REQUIRED
      config:
        file_type: excel      # REQUIRED

    shared_parquet:
      type: file              # REQUIRED
      config:
        file_type: parquet    # REQUIRED — columnar, compressed, schema-embedded; most efficient
```

> [!TIP]
> **Choosing a file format:**
> - Use `delimited` for CSV, TSV, pipe-separated, or any custom-delimiter text files
> - Use `excel` for `.xlsx` workbooks, especially when the source produces multi-sheet files
> - Use `parquet` whenever you control the source — it is columnar, compressed, and schema-aware, making it significantly faster and smaller than CSV for large datasets

---

#### Email / Notification Resource (`type: email`)

The email resource configures an SMTP connection used by alert channels and the reusable `EmailSender` component. It can be referenced from the `alerts` section to dispatch notifications on pipeline events.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.smtp_host` | string | **Yes** | — | Hostname of the SMTP server |
| `config.smtp_port` | int | No | `587` | SMTP port. 587 is the standard STARTTLS port; use 465 for SSL/TLS |
| `config.sender` | string | **Yes** | — | The `From` email address that alerts will be sent from |
| `config.recipients` | string[] | **Yes** | — | List of `To` email addresses that will receive alert notifications |
| `config.use_tls` | bool | No | `true` | Whether to use STARTTLS to upgrade the connection to TLS. Recommended for port 587 |
| `config.password` | mixed | No | — | SMTP authentication password. Use `{"env": "VAR"}` form to mask it in the UI |

```yaml
resources:
  notification:
    email_alerts:
      type: email                                # REQUIRED
      config:
        smtp_host: smtp.example.com             # REQUIRED
        smtp_port: 587                          # optional — default: 587 (STARTTLS port)
        sender: alerts@example.com              # REQUIRED — the From address
        recipients:                             # REQUIRED — one or more To addresses
          - admin@example.com
          - data-team@example.com
        use_tls: true                           # optional — default: true
        password: { "env": "SMTP_PASSWORD" }    # optional — use env form to mask in UI
```

---

### `io_managers`

**Code Reference:** [`src/axon/core/models/assets.py`](src/axon/core/models/assets.py) · [`src/axon/builders/io_managers/__init__.py`](src/axon/builders/io_managers/__init__.py)

IO Managers are the bridge between source and target assets. When a source asset finishes reading, it hands its DataFrame to the IO Manager for storage. When a target asset runs, it retrieves that DataFrame from the IO Manager.

Axon provides three storage strategies to match different dataset sizes and durability needs:

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `resource` | string | No | — | Optional resource reference in dot-notation. Used to associate the IO Manager with a particular database for metadata logging |
| `config.type` | string | No | `memory` | Storage strategy: `memory`, `parquet`, or `hybrid` |
| `config.staging_dir` | string | No | `""` | Sub-directory name appended to `/tmp/axon_storage/` where Parquet staging files are written. Only applies to `parquet` and `hybrid` strategies |
| `config.memory_threshold_mb` | float | No | `100` | The maximum DataFrame size in MB before the `hybrid` strategy spills to disk. Only applies to `hybrid` |

#### Strategy Comparison

| Strategy | Speed | Memory Usage | Crash Recovery | Best For |
| :--- | :--- | :--- | :--- | :--- |
| `memory` | ⚡ Fastest | 🔴 High | ❌ No — lost on crash | Small datasets, local dev, testing |
| `parquet` | 🟢 Fast | 🟢 Low — disk-backed | ✅ Yes — survives restarts | Large datasets, production pipelines |
| `hybrid` | ⚡/🟢 Auto | 🟢 Auto | Partial — large DFs survive | Best general-purpose choice for production |

```yaml
io_managers:
  # ── memory strategy ──────────────────────────────────────────────────────
  # Fastest option. Keeps DataFrames in a thread-safe in-memory dictionary.
  # Data is deleted once the downstream asset reads it.
  fast_io:
    resource: database.db_oracle_hr  # optional — resource reference for metadata
    config:
      type: memory                   # optional — default: memory

  # ── parquet strategy ─────────────────────────────────────────────────────
  # Writes DataFrames to disk at:
  #   /tmp/axon_storage/<staging_dir>/<run_id>/<asset_key>.parquet
  # Uses Snappy compression. Data survives Dagster restarts.
  persistent_io:
    resource: database.db_oracle_hr  # optional
    config:
      type: parquet                  # optional — memory | parquet | hybrid, default: memory
      staging_dir: production_run    # optional — appended to /tmp/axon_storage/

  # ── hybrid strategy ───────────────────────────────────────────────────────
  # DataFrames <= memory_threshold_mb stay in RAM.
  # Larger DataFrames automatically spill to Parquet on disk.
  # Recommended for production use.
  polars_io:
    resource: database.db_oracle_hr  # optional
    config:
      type: hybrid                   # optional — memory | parquet | hybrid, default: memory
      memory_threshold_mb: 100       # optional — default: 100 MB; applies to hybrid only
      staging_dir: staging           # optional — applies to parquet and hybrid only
```

> [!NOTE]
> If `type` is omitted, the IO Manager defaults to `memory`. The `staging_dir` is always appended to the constant base path `/tmp/axon_storage/` — you cannot set an absolute path here.

---

### `assets`

**Code Reference:** [`src/axon/core/models/assets.py`](src/axon/core/models/assets.py) · [`src/axon/builders/assets/__init__.py`](src/axon/builders/assets/__init__.py)

Assets are the core unit of data in Axon. Every step in your pipeline — whether reading from a database, transforming data, or writing to a target — is modelled as an asset.

There are two asset types:

- **Source assets** read data from a database or file and produce a Polars DataFrame. They are the starting point of any pipeline.
- **Target assets** consume a DataFrame from an upstream source asset (via the IO Manager) and write it to a database or file. They declare their upstream dependency using `depends_on`.

The table below describes the top-level fields common to both types:

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique name for this asset within the pipeline. Used as the Dagster asset key in combination with `pipeline.name` |
| `description` | string | No | `""` | Human-readable description shown in the Dagster asset graph and lineage view |
| `compute_kind` | string | No | `sql` | Label shown on the asset tile in the Dagster UI. Use `sql`, `file`, `python`, or any custom string |
| `resources` | string[] | No | `[]` | List of resource references in dot-notation. These become `required_resource_keys` on the Dagster asset |
| `io_manager` | string | No | `null` | Name of the IO Manager from the `io_managers` section. Optional — omit entirely for Python executable (Ops Mode) assets that do not produce DataFrames |
| `depends_on` | string[] | No | `[]` | Names of upstream assets in this pipeline that this asset depends on. Creates edges in the asset graph |
| `materialize` | object | **Yes** | — | The read or write configuration block. Behaviour varies by asset type (see below) |
| `partitions` | object | No | — | Optional partition configuration. Enables time-based or static partitioning of the asset |
| `columns` | object[] | No | `[]` | Optional list of column cast and rename rules applied after reading data |

```yaml
assets:
  - name: read_employees          # REQUIRED — unique within this pipeline
    description: "Reads all active employees from the Oracle HR schema"
    compute_kind: sql             # optional — label in Dagster UI, default: sql
    resources:                    # optional — dot-notation resource references
      - database.db_oracle_hr
    io_manager: polars_io         # optional — must match a key in io_managers (omit for ops/Python assets)
    depends_on:                   # optional — creates upstream dependency edges
      - some_upstream_asset
    materialize: {}               # REQUIRED — see materialize section below
    partitions: {}                # optional — see partitions section below
    columns: []                   # optional — see columns section below
```

---

#### `materialize` — Read / Write Configuration

The `materialize` block defines exactly how an asset interacts with its data source or target. The available fields depend on whether the asset works with a database, a file, or a Python script.

---

**For database-backed assets:**

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `read_sql` | string | For source assets | — | SQL query to execute. The result set becomes the asset's output DataFrame |
| `execute_sql` | string | No | — | An additional SQL statement that is committed before the main read or write. Useful for pre-read table prep or stored procedure calls |
| `batch_size` | int | No | `1000` | Number of rows fetched per round trip for reads, or inserted per batch for writes |
| `target_table` | string | For target assets | — | Fully-qualified destination table (e.g. `schema.table_name`) |
| `load_strategy` | string | No | `append` | How to write data. `replace` truncates first; `append` inserts; `upsert` merges on keys |
| `upsert_keys` | string[] | For upsert | `[]` | Column names used as the merge key in upsert operations. Required when `load_strategy: upsert` |
| `pre_load_sql` | string | No | — | SQL committed before the data write begins. Useful for deleting stale partitions before re-loading |
| `post_load_sql` | string | No | — | SQL committed after the data write completes. Useful for audit logging or refreshing materialized views |
| `execute_shell` | string | No | — | A shell command to run as part of this asset's execution (e.g. `curl`, `bash script.sh`) |

```yaml
# ── Source asset — reads from a database ─────────────────────────────────
materialize:
  read_sql: "SELECT emp_id, emp_name, salary FROM hr.employees WHERE active = 1"
                                          # REQUIRED for source assets
  execute_sql: "CALL hr.pre_extract()"    # optional — committed before read_sql
  batch_size: 500                         # optional — default: 1000

# ── Target asset — writes to a database ──────────────────────────────────
materialize:
  target_table: staging.employees         # REQUIRED for target assets
  load_strategy: upsert                   # optional — replace | append | upsert, default: append
  upsert_keys:                            # REQUIRED when load_strategy is upsert
    - emp_id
  batch_size: 500                         # optional — default: 1000
  pre_load_sql: "DELETE FROM staging.employees WHERE load_date = CURRENT_DATE"
                                          # optional — runs before the write
  post_load_sql: |                        # optional — runs after the write
    INSERT INTO audit.load_log (table_name, load_ts, rows_loaded)
    VALUES ('staging.employees', CURRENT_TIMESTAMP, @@ROWCOUNT)
  execute_shell: "echo 'write complete'"  # optional

# ── Execute-only asset — runs SQL, produces no DataFrame ─────────────────
# Useful for calling stored procedures, rebuilding indexes, or truncating tables.
# Detected when execute_sql is set but read_sql and target_table are both absent.
materialize:
  execute_sql: "CALL analytics.REBUILD_SUMMARY_TABLE()"
```

---

**For file-backed assets:**

File assets are identified by setting `compute_kind: file` on the asset. The `file_path` supports `${partition_key}` substitution when the asset is partitioned.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `file_path` | string | **Yes** | — | Absolute path to the file. Supports `${partition_key}` and `${tag_name}` (e.g., `${sensor.file_path}`) substitution |
| `delimiter` | string | No | `,` | Character used to separate fields in delimited files |
| `header_rows` | int | No | `1` | Number of header rows to read as column names. Set to `0` if the file has no header |
| `footer_rows` | int | No | `0` | Number of trailing rows to ignore |
| `text_enclosure` | string | No | `"` | Character used to quote text fields that contain the delimiter |
| `row_separator` | string | No | `\n` | Row terminator character |
| `encoding` | string | No | `utf-8` | File character encoding |
| `skip_rows` | int | No | `0` | Number of rows to skip from the top of the file before reading the header |
| `sheet_name` | string | No | — | Excel sheet name to read or write. If omitted, the first sheet is used |
| `sheet_index` | int | No | `0` | Zero-based index of the Excel sheet to read. Used when `sheet_name` is not specified |
| `columns` | string[] | No | `[]` | Explicit list of column names. When provided, overrides the header row |
| `null_values` | string[] | No | `[]` | List of string values that should be interpreted as null/missing |

```yaml
# ── Source asset — delimited file (CSV, TSV, pipe-separated, etc.) ────────
materialize:
  file_path: /data/incoming/employees.csv  # REQUIRED
  delimiter: ","                           # optional — default: ","
  header_rows: 1                           # optional — default: 1 (set 0 for no header)
  footer_rows: 0                           # optional — default: 0
  text_enclosure: '"'                      # optional — default: '"'
  row_separator: "\n"                      # optional — default: "\n"
  encoding: "utf-8"                        # optional — default: utf-8
  skip_rows: 0                             # optional — rows to skip before the header
  null_values: ["", "NULL", "N/A", "null"] # optional — treated as null

# ── Source asset — Excel file ─────────────────────────────────────────────
materialize:
  file_path: /data/incoming/report.xlsx    # REQUIRED
  sheet_name: "Employee Data"              # optional — default: first sheet
  sheet_index: 0                           # optional — default: 0
  header_rows: 1                           # optional — default: 1

# ── Target asset — write to file ─────────────────────────────────────────
materialize:
  file_path: /data/outgoing/report.xlsx    # REQUIRED
  sheet_name: "Exported_Data"             # optional
  header_rows: 1                           # optional — default: 1
```

---

**For Ops / script-execution assets:**

These assets dynamically call a Python function using `importlib`. Arguments can be embedded directly in the function string.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `module` | string | **Yes** | — | Dotted Python module path to import (e.g. `app.ops.custom_logic`) |
| `function` | string | **Yes** | — | Function name to invoke. Arguments can be embedded inline (e.g. `run_etl(env="prod", dry_run=False)`) |
| `execute_sql` | string | No | — | An independent SQL statement to run as part of this asset |
| `execute_shell` | string | No | — | A shell command to run as part of this asset |

```yaml
# ── Ops asset — Python function execution ─────────────────────────────────
materialize:
  module: app.ops.employee_sync          # REQUIRED — dotted module path
  function: sync_employees(env="prod")   # REQUIRED — function name with optional args
```

---

#### Asset Classification

Axon automatically classifies each asset entry as either a **source** or a **target** by inspecting the `materialize` block. This determines which internal builder is used.

| Condition | Classification | Builder Called |
| :--- | :--- | :--- |
| `read_sql` is present | **Source** | `_build_source_asset()` |
| `compute_kind: file` is set | **Source** | `_build_source_asset()` |
| Neither condition above | **Target** | `_build_target_asset()` |

> [!IMPORTANT]
> **Execute-only assets** are a special case of the target builder. If `execute_sql` is set but `read_sql`, `target_table`, and `depends_on` are all absent, the asset runs the SQL statement and exits immediately — returning `Output(None)` with `rows_written: 0` in the metadata. This pattern is ideal for stored procedure calls, index rebuilds, or table truncations.

**Write Load Strategies** (target assets only):

| `load_strategy` | Behaviour | Dialect-Specific Implementation |
| :--- | :--- | :--- |
| `replace` | Truncates the table first, then inserts all rows | Standard `TRUNCATE` + `INSERT` on all dialects |
| `append` | Inserts rows without touching existing data (default) | Standard `INSERT` on all dialects |
| `upsert` | Updates existing rows and inserts new ones based on `upsert_keys` | Oracle: `MERGE INTO`, PostgreSQL: `INSERT ... ON CONFLICT`, MySQL: `INSERT ... ON DUPLICATE KEY UPDATE` |

---

#### `partitions` — Data Partitioning

Partitioning allows you to run an asset for a specific slice of data — a single day, a specific region, or any arbitrary string value. When an asset is partitioned, Dagster schedules it to run once per partition key, and the `${partition_key}` variable is injected into your SQL or file path at runtime.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `type` | string | **Yes** | — | Partition scheme. One of `daily`, `hourly`, `monthly`, or `static` |
| `start_date` | string | No | — | The earliest date to create partitions for. Format: `YYYY-MM-DD`. Required for time-based partition types to function correctly |
| `timezone` | string | No | `US/Eastern` | Timezone used to evaluate partition boundaries. See the timezone table below |
| `fmt` | string | No | `%Y-%m-%d` | `strftime` format string applied to the partition date when generating the `${partition_key}` value |
| `values` | string[] | No | `[]` | The list of keys for `static` partitions. Each value becomes an independent run |

```yaml
# ── Time-based daily partition ────────────────────────────────────────────
partitions:
  type: daily                 # REQUIRED — daily | hourly | monthly | static
  start_date: "2023-01-01"    # optional — strongly recommended for time-based types
  timezone: "US/Eastern"      # optional — default: US/Eastern
  fmt: "%Y-%m-%d"             # optional — default: %Y-%m-%d

# ── Static partition (by region, environment, etc.) ───────────────────────
partitions:
  type: static
  values: ["US", "UK", "IN", "AU"]  # REQUIRED for static type
```

Use `${partition_key}` or sensor-provided tags like `${sensor.file_path}` in `read_sql`, `execute_sql`, `file_path`, `pre_load_sql`, and `post_load_sql`:

```yaml
# Inject partition key into a SQL WHERE clause
read_sql: "SELECT * FROM sales WHERE sale_date = '${partition_key}'"

# Use it in a file path
file_path: "/data/incoming/sales_${partition_key}.csv"

# Use it in pre_load_sql to delete the existing partition before reloading
pre_load_sql: "DELETE FROM staging.sales WHERE sale_date = '${partition_key}'"
```

> [!TIP]
> **How Dagster evaluates partition dates:**
> Axon always schedules against the **most recently completed** partition. If a daily pipeline runs today (e.g. March 4), the `${partition_key}` will be yesterday (March 3) because March 3 is the last fully completed day. March 4 is still in progress.

**Handling database-specific date formats:**

Keep `fmt` at the standard `%Y-%m-%d` and convert inside the SQL using native database functions:

```yaml
# PostgreSQL — cast the string key to a DATE
read_sql: "SELECT * FROM sales WHERE sale_date = '${partition_key}'::date"

# Oracle — use TO_DATE or TO_TIMESTAMP
read_sql: "SELECT * FROM sales WHERE sale_date = TO_DATE('${partition_key}', 'YYYY-MM-DD')"

# Oracle — legacy table with YYYYMMDD string column
read_sql: "SELECT * FROM sales WHERE str_date = REPLACE('${partition_key}', '-', '')"
```

**Common timezone identifiers:**

| Timezone String | Offset | Region |
| :--- | :--- | :--- |
| `US/Eastern` | UTC−5 / UTC−4 | US East Coast |
| `US/Central` | UTC−6 / UTC−5 | US Central |
| `US/Mountain` | UTC−7 / UTC−6 | US Mountain |
| `US/Pacific` | UTC−8 / UTC−7 | US West Coast |
| `UTC` | UTC±0 | Universal |
| `Europe/London` | UTC±0 / UTC+1 | UK |
| `Asia/Kolkata` | UTC+5:30 | India |
| `Asia/Dubai` | UTC+4 | Gulf |
| `Australia/Sydney` | UTC+10 / UTC+11 | Australia East |

---

#### `columns` — Column Casting & Renaming

The `columns` block applies type casting and optional renaming to the DataFrame produced by a source asset. Operations are applied **after** data is read and **before** the DataFrame is handed to the IO Manager. All casting is vectorised using Polars expressions — there are no row-by-row Python loops.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | The column name as it appears in the SQL result or file header |
| `to` | string | **Yes** | — | The target Polars type to cast to. See the type table below |
| `as` | string | No | — | If provided, the column is renamed to this value after casting |
| `format` | string | Conditional | — | `strftime` format string. **Required** for `date` and `timestamp` types |
| `precision` | int | No | — | Number of total digits. Only applies to `decimal` |
| `scale` | int | No | — | Number of digits after the decimal point. Only applies to `decimal` |
| `timezone` | string | No | — | Timezone to attach to `timestamp` values after casting |
| `true_values` | string[] | Conditional | `[]` | String values to treat as boolean `true`. **Required** when `to: boolean` |
| `false_values` | string[] | Conditional | `[]` | String values to treat as boolean `false`. **Required** when `to: boolean` |
| `on_failure` | string | No | `error` | What to do when a cast fails. `error` aborts; `null` substitutes null; `coerce` uses a best-effort fallback |

**Supported `to` types:**

| `to` Value | Polars Type | Required Extra Fields | Notes |
| :--- | :--- | :--- | :--- |
| `string` | `pl.Utf8` | — | Converts any type to its string representation |
| `integer` | `pl.Int64` | — | 64-bit signed integer |
| `float` | `pl.Float64` | — | 64-bit floating point |
| `decimal` | `pl.Decimal` | `precision`, `scale` | Fixed-precision decimal for financial data |
| `date` | `pl.Date` | `format` | Calendar date without time |
| `timestamp` | `pl.Datetime` | `format` | Date + time, optionally with timezone |
| `boolean` | `pl.Boolean` | `true_values`, `false_values` | Converts string flags (Y/N, 1/0, etc.) to bool |
| `json` | `pl.Struct` | — | Parses a JSON string column into a Polars Struct |

**`on_failure` behaviour:**

| Value | Behaviour |
| :--- | :--- |
| `error` | Raises a `CastError`, aborts the asset run, and triggers any configured failure alerts |
| `null` | Writes a typed null for any cell that could not be cast; execution continues normally |
| `coerce` | Attempts a best-effort conversion; non-parseable values fall back to the type's default value |

```yaml
columns:
  - name: emp_id              # REQUIRED — must match the source column name exactly
    to: integer               # REQUIRED — target Polars type

  - name: emp_name
    to: string
    as: employee_name         # optional — rename after casting

  - name: salary
    to: float
    on_failure: coerce        # optional — error | null | coerce, default: error

  - name: hire_date
    to: date
    format: "%Y-%m-%d"        # REQUIRED for date and timestamp — must match source format

  - name: last_login_ts
    to: timestamp
    format: "%Y-%m-%d %H:%M:%S"  # REQUIRED for timestamp
    timezone: "US/Eastern"        # optional — attaches timezone info to the Datetime

  - name: contract_value
    to: decimal
    precision: 12             # optional — total digits; decimal only
    scale: 2                  # optional — digits after decimal; decimal only

  - name: is_active
    to: boolean
    true_values: ["Y", "1", "TRUE", "Active"]   # REQUIRED for boolean
    false_values: ["N", "0", "FALSE", "Inactive"] # REQUIRED for boolean

  - name: metadata_json
    to: json                  # parses the column as a JSON string into a Polars Struct
```

**Date & Timestamp Format Reference:**

| Code | Meaning | Example Output |
| :--- | :--- | :--- |
| `%Y` | 4-digit year | `2024` |
| `%y` | 2-digit year | `24` |
| `%m` | Zero-padded month number | `01` → `12` |
| `%b` | Abbreviated month name (locale-aware) | `Jan`, `Feb` |
| `%B` | Full month name (locale-aware) | `January` |
| `%d` | Zero-padded day of month | `01` → `31` |
| `%H` | Hour on 24-hour clock | `00` → `23` |
| `%I` | Hour on 12-hour clock | `01` → `12` |
| `%M` | Zero-padded minute | `00` → `59` |
| `%S` | Zero-padded second | `00` → `59` |
| `%f` | Microseconds (6 digits) | `000000` |
| `%p` | AM or PM indicator | `AM`, `PM` |

**Common format examples:**

| Input String | Format to Use |
| :--- | :--- |
| `2024-12-31` | `%Y-%m-%d` |
| `12/31/2024` | `%m/%d/%Y` |
| `31-Dec-2024` | `%d-%b-%Y` |
| `2024-12-31 23:59:59` | `%Y-%m-%d %H:%M:%S` |
| `31/12/2024 11:59 PM` | `%d/%m/%Y %I:%M %p` |
| `20241231` | `%Y%m%d` |

---

### `jobs`

**Code Reference:** [`src/axon/core/models/jobs.py`](src/axon/core/models/jobs.py) · [`src/axon/builders/jobs/__init__.py`](src/axon/builders/jobs/__init__.py)

Jobs define which assets should be materialized together as a single execution unit. A job is what gets triggered by a schedule or sensor. The `asset_selection` list controls which assets are included — any assets not listed are excluded from that job's execution, even if they are defined in the same pipeline YAML.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique job name. Used as the Dagster job key |
| `description` | string | No | `""` | Human-readable description shown in the Dagster UI |
| `asset_selection` | string[] | **Yes** | — | List of asset names (from this pipeline's `assets` section) to include in the job |
| `tags` | dict | No | `{}` | Arbitrary key-value metadata attached to every run of this job |
| `error_policy` | object | No | — | Per-job retry configuration that overrides the global `error_policy.default_retry` |

#### Executor Behaviour

Axon automatically selects the right Dagster executor for each job by inspecting the IO manager type of every asset in `asset_selection`. No YAML configuration is needed.

| IO manager type(s) in the job | Executor applied | Reason |
| :--- | :--- | :--- |
| Any asset uses `memory` | `in_process_executor` | `InMemoryIOManager._store` is a plain Python dict — it must be shared in one process |
| Any asset uses `hybrid` | `in_process_executor` | `HybridIOManager._routing` dict and its memory path both require the same process |
| All assets use `parquet` | `multiprocess_executor` | Parquet writes to disk and is fully process-safe — full parallelism is preserved |
| Asset or IO manager unresolvable | `in_process_executor` | Conservative fallback — never silently loses data |

> [!NOTE]
> `in_process_executor` only applies to jobs where assets actually exchange data through a shared in-memory store. Jobs backed entirely by `parquet` IO managers continue to run in parallel with `multiprocess_executor` and are not affected.

**`error_policy` (per job):**

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `max_retries` | int | No | `3` | Maximum number of automatic retry attempts before the run is marked as failed |
| `backoff_seconds` | int | No | `60` | Seconds to wait between each retry attempt |

```yaml
jobs:
  - name: employee_etl_job              # REQUIRED — unique job name
    description: "Full employee ETL — extract from Oracle, load into analytics warehouse"
    asset_selection:                    # REQUIRED — assets to materialise in this job
      - read_employees
      - write_employees
    # executor is chosen automatically:
    #   memory/hybrid IO manager → in_process_executor  (data stays in one process)
    #   parquet IO manager       → multiprocess_executor (parallel, disk-safe)
    tags:                               # optional — attached to every run as metadata
      pipeline: employee_etl
      priority: high
      team: data-engineering
    error_policy:                       # optional — overrides global error_policy for this job
      max_retries: 3                    # optional — default: 3
      backoff_seconds: 120              # optional — default: 60
```


---

### `schedules`

**Code Reference:** [`src/axon/core/models/schedules.py`](src/axon/core/models/schedules.py) · [`src/axon/builders/schedules/__init__.py`](src/axon/builders/schedules/__init__.py)

Schedules trigger a job on a recurring cron-based timetable. Each schedule is bound to exactly one job and evaluates its cron expression in the configured timezone.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique schedule name |
| `job` | string | **Yes** | — | Name of the job (from the `jobs` section) that this schedule will trigger |
| `cron` | string | **Yes** | — | Standard 5-field cron expression (minute hour day month weekday) |
| `execution_timezone` | string | No | `US/Eastern` | Timezone in which the cron expression is evaluated. Defaults to `DEFAULT_EXECUTION_TIMEZONE` set in `src/axon/config.py` |
| `status` | string | No | `active` | `active` sets `DefaultScheduleStatus.RUNNING` so the schedule starts immediately. `inactive` skips registration entirely — the schedule will not appear in the UI |

```yaml
schedules:
  - name: daily_6am_et               # REQUIRED — unique schedule name
    job: employee_etl_job            # REQUIRED — must match a job name in the jobs section
    cron: "0 6 * * *"               # REQUIRED — 6:00 AM every day
    execution_timezone: "US/Eastern" # optional — default: DEFAULT_EXECUTION_TIMEZONE in config.py
    status: active                   # optional — active | inactive, default: active
```

**Common cron expressions:**

| Cron | Meaning |
| :--- | :--- |
| `0 6 * * *` | Daily at 6:00 AM |
| `0 6 * * 1-5` | Weekdays at 6:00 AM |
| `0 */4 * * *` | Every 4 hours |
| `0 2 * * 0` | Sundays at 2:00 AM |
| `30 8 1 * *` | First of every month at 8:30 AM |

> [!IMPORTANT]
> `status: active` automatically toggles the schedule to **ON** in the Dagster UI when the workspace loads. If you set `status: inactive`, the schedule is not registered at all and will not appear in the UI. To pause an active schedule without removing it, use the Dagster UI toggle rather than setting `inactive` — `inactive` is for permanently disabling it at config level.

---

### `sensors`

**Code Reference:** [`src/axon/core/models/sensors.py`](src/axon/core/models/sensors.py) · [`src/axon/builders/sensors/__init__.py`](src/axon/builders/sensors/__init__.py)

Sensors trigger jobs based on **conditions** rather than a fixed time. Axon supports two sensor types: file arrival detection and database row counting.

---

#### File Trigger Sensor (`type: file_trigger`)

The file trigger sensor polls a directory at a configurable interval and fires a job run whenever one or more matching files are detected. Optionally, detected files can be moved to an archive directory after the trigger fires to prevent re-processing.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique sensor name |
| `type` | string | **Yes** | — | Must be `file_trigger` |
| `job` | string | **Yes** | — | Name of the job to trigger when a matching file is detected |
| `status` | string | No | `active` | `active` starts the sensor automatically. `inactive` skips registration |
| `config.interval_seconds` | int | No | `60` | How often (in seconds) the sensor polls the directory for new files |
| `config.target_path` | string | **Yes** | — | Absolute path to the directory to monitor |
| `config.file_pattern` | string | No | `*` | Glob pattern to match files against (e.g. `*.csv`, `employees_*.txt`) |
| `config.move_after_detect` | string | No | — | Absolute path to a directory where matched files are moved after the trigger fires. Prevents re-triggering on the same file |

```yaml
sensors:
  - name: csv_file_watcher                 # REQUIRED — unique sensor name
    type: file_trigger                     # REQUIRED
    job: employee_etl_job                  # REQUIRED — job to trigger on file arrival
    status: active                         # optional — active | inactive, default: active
    config:
      interval_seconds: 120                # optional — polling interval, default: 60
      target_path: /data/incoming          # REQUIRED — directory to watch
      file_pattern: "employees_*.csv"      # optional — default: * (matches all files)
      move_after_detect: /data/processed   # optional — move files here after triggering
```

---

#### DB Row Trigger Sensor (`type: db_row_trigger`)

The DB row trigger sensor polls a database on a configurable interval, executes a SQL query that returns a single numeric count, and fires a job run when a specified condition on that count is satisfied.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique sensor name |
| `type` | string | **Yes** | — | Must be `db_row_trigger` |
| `job` | string | **Yes** | — | Name of the job to trigger when the condition is met |
| `status` | string | No | `active` | `active` starts the sensor automatically. `inactive` skips registration |
| `config.interval_seconds` | int | No | `300` | How often (in seconds) to poll the database |
| `config.resource` | string | **Yes** | — | Dot-notation reference to the database resource to poll |
| `config.poll_sql` | string | **Yes** | — | SQL query that must return exactly one row with one numeric column |
| `config.trigger_when` | string | **Yes** | — | A Python expression evaluated against the query result. The result is available as `row_count`. Triggers the job when the expression evaluates to `True` |

```yaml
  - name: new_employee_rows                    # REQUIRED — unique sensor name
    type: db_row_trigger                       # REQUIRED
    job: employee_etl_job                      # REQUIRED
    status: active                             # optional — default: active
    config:
      interval_seconds: 300                    # optional — polling interval, default: 300
      resource: database.db_oracle_hr          # REQUIRED — dot-notation resource reference
      poll_sql: "SELECT COUNT(*) FROM hr.employees WHERE processed = 'N'"
                                               # REQUIRED — must return a single number
      trigger_when: "row_count > 0"            # REQUIRED — expression using row_count variable
```

> [!NOTE]
> **Security:** The `trigger_when` expression is evaluated with `eval()` using empty `__builtins__` to prevent code injection. Only simple comparisons against `row_count` (e.g. `row_count > 0`, `row_count >= 100`) are intended.
>
> **Deduplication:** Each run key includes a timestamp so the sensor never fires duplicate runs for the same evaluation cycle.
>
> **Legacy alias:** `CNT` is supported as an alias for `row_count` in the `trigger_when` expression for backward compatibility with older configurations.

---

### `alerts`

**Code Reference:** [`src/axon/core/models/alerts.py`](src/axon/core/models/alerts.py) · [`src/axon/builders/alerts/__init__.py`](src/axon/builders/alerts/__init__.py)

Alerts dispatch notifications when pipeline run events occur. Axon implements alerting using the **Observer pattern** — each channel registers as an observer and is notified when a matching event is emitted by the run monitor.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `channels[].type` | string | **Yes** | — | The notification channel type. Currently only `email` is supported |
| `channels[].resource` | string | **Yes** | — | Dot-notation reference to the notification resource (e.g. `notification.email_alerts`) |
| `channels[].notify_on` | string[] | **Yes** | — | List of run events that trigger this channel. Options: `FAILURE`, `SUCCESS`, `RETRY`, `SLA_MISS` |
| `channels[].template` | string | No | Built-in default | Custom notification body. Supports `{pipeline_name}`, `{status}`, `{run_id}`, `{duration_seconds}`, `{error_message}` placeholders |

**Alert events explained:**

| Event | When it fires |
| :--- | :--- |
| `FAILURE` | The pipeline run completed with a failed status |
| `SUCCESS` | The pipeline run completed successfully |
| `RETRY` | A retry run completed successfully (not when the retry starts — to avoid double-alerting) |
| `SLA_MISS` | The run duration exceeded `error_policy.sla_seconds` |

```yaml
alerts:
  channels:
    - type: email                                  # REQUIRED — currently: email
      resource: notification.email_alerts          # REQUIRED — dot-notation resource reference
      notify_on:                                   # REQUIRED — one or more event types
        - FAILURE
        - SUCCESS
        - RETRY
        - SLA_MISS
      template: |                                  # optional — custom message body
        Pipeline : {pipeline_name}
        Status   : {status}
        Run ID   : {run_id}
        Duration : {duration_seconds}s
        Error    : {error_message}
```

> [!NOTE]
> **Thread safety:** `AlertDispatcher` takes a snapshot of the registered observers under a lock before dispatching. This means concurrent `register()` calls from the loader thread cannot corrupt an in-progress dispatch loop.
>
> **Failure isolation:** Observer failures are always caught and logged. A broken alert channel will never crash the pipeline or prevent other channels from firing.
>
> **Prerequisite:** Alert events require the `run_monitor` sensor to be configured. Without it, no events will be dispatched.

---

### `run_monitor`

The run monitor is a special global Dagster sensor that watches all pipeline runs and emits `AlertEvent` objects to the alert dispatcher. It is required for `SLA_MISS` detection and `RETRY` alerting to function.

Without a run monitor, `FAILURE` and `SUCCESS` alerts from the `alerts` section will not fire.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique name for this sensor in the Dagster workspace |
| `status` | string | No | `active` | `active` starts the monitor. `inactive` disables all event-driven alerting |
| `interval_seconds` | int | No | `60` | How frequently (in seconds) the monitor polls for completed runs |

```yaml
run_monitor:
  name: axon_run_monitor   # REQUIRED — unique sensor name in the workspace
  status: active                 # optional — active | inactive, default: active
  interval_seconds: 60           # optional — polling interval, default: 60
```

---

### `storage_cleanup`

Axon's Parquet and hybrid IO Managers write staging files to `/tmp/axon_storage/`. The `storage_cleanup` block registers a built-in global job and schedule that automatically deletes files older than a configured age from specified directories. This prevents disk exhaustion on long-running Dagster instances.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | No | `axon_storage_cleanup` | Unique name for the cleanup job in the Dagster workspace |
| `status` | string | No | `active` | `active` registers and enables the scheduled cleanup. `inactive` disables it |
| `days_old` | int | No | `7` | Files older than this many days will be deleted from each target directory |
| `cron` | string | No | `0 2 * * *` | Cron expression for the cleanup schedule. Default runs at 2:00 AM daily |
| `directories` | string[] | No | — | List of directories to clean. Typically `/tmp/axon_storage` |

```yaml
storage_cleanup:
  name: axon_storage_cleanup   # optional — default: axon_storage_cleanup
  status: active                     # optional — active | inactive, default: active
  days_old: 7                        # optional — files older than 7 days are deleted
  cron: "0 2 * * *"                 # optional — default: 2 AM daily
  directories:                       # optional — directories to clean
    - /tmp/axon_storage
```

---

### `error_policy`

**Code Reference:** [`src/axon/core/models/error_policy.py`](src/axon/core/models/error_policy.py)

The `error_policy` block sets pipeline-wide defaults for retry behaviour, SLA monitoring, and notification routing. Per-job `error_policy` blocks (under `jobs[].error_policy`) override the `default_retry` values for that specific job.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `sla_seconds` | int | No | `10800` | Maximum allowed run duration in seconds. If a run exceeds this, an `SLA_MISS` alert fires. Default is 3 hours (10800s) |
| `default_retry.max_retries` | int | No | `3` | Default maximum retry attempts for all jobs in this pipeline. Overridable per job |
| `default_retry.backoff_seconds` | int | No | `60` | Default seconds to wait between retry attempts. Overridable per job |
| `on_failure.notify` | string[] | No | `[]` | Dot-notation resource references for channels to notify when a run fails |
| `on_success.notify` | string[] | No | `[]` | Dot-notation resource references for channels to notify when a run succeeds |
| `on_retry.notify` | string[] | No | `[]` | Dot-notation resource references for channels to notify when a retry succeeds |

```yaml
error_policy:
  sla_seconds: 7200                    # optional — alert if run exceeds 2 hours; default: 10800
  default_retry:
    max_retries: 3                     # optional — applies to all jobs; overridable per job
    backoff_seconds: 60                # optional — wait 60s between retries
  on_failure:
    notify:                            # optional — channels to alert on failure
      - notification.email_alerts
  on_success:
    notify:                            # optional — channels to alert on success
      - notification.email_alerts
  on_retry:
    notify:                            # optional — channels to alert when retry succeeds
      - notification.email_alerts
```

---

## Full Reference Configuration

The following single YAML file demonstrates every available configuration option for the YAML-Native pipeline pathway. All fields are annotated inline with their requirement status, allowed values, and defaults. Use this as a copy-paste starting point for new pipelines.

```yaml
# ═══════════════════════════════════════════════════════════════════════════
# Axon — Complete Pipeline Configuration Reference
# Pipeline: employee_etl
# ═══════════════════════════════════════════════════════════════════════════

api_version: v1  # optional — default: v1

# ── Pipeline Metadata ──────────────────────────────────────────────────────
pipeline:
  name: employee_etl                    # REQUIRED — unique across all pipeline files
  version: "1.0.0"                      # optional — default: "1.0.0"
  owner: data-team                      # optional
  description: "Extracts employee data from Oracle HR and loads into analytics warehouse"
  status: active                        # optional — active | inactive, default: active

# ── Resources ─────────────────────────────────────────────────────────────
resources:
  database:

    # Oracle connection
    db_oracle_hr:
      type: oracle                      # REQUIRED
      config:
        host: oracle.db.example.com     # REQUIRED
        port: 1521                      # optional — default: 1521
        service_name: FREEPDB1          # REQUIRED (one of service_name or sid)
        # sid: ORCL                     # alternative to service_name
        user: SYSTEM                    # REQUIRED
        password: { "env": "ORACLE_PASSWORD" }  # REQUIRED — env form masks in Dagster UI
        pool_size: 5                    # optional — default: 5
        pool_timeout: 30                # optional — default: 30

    # PostgreSQL connection
    db_pg_analytics:
      type: postgres                    # REQUIRED
      config:
        host: analytics.db.example.com  # REQUIRED
        port: 5432                      # optional — default: 5432
        database: analytics             # REQUIRED
        user: etl_user                  # REQUIRED
        password: { "env": "PG_PASSWORD" }      # REQUIRED
        schema: public                  # optional — sets search_path on connect
        sslmode: require                # optional — disable|allow|prefer|require|verify-ca|verify-full
        pool_size: 10                   # optional — default: 5
        pool_timeout: 30                # optional — default: 30

    # MySQL connection
    db_mysql_legacy:
      type: mysql                       # REQUIRED
      config:
        host: legacy.db.example.com     # REQUIRED
        port: 3306                      # optional — default: 3306
        database: legacy_app            # REQUIRED
        user: reader                    # REQUIRED
        password: { "env": "MYSQL_PASSWORD" }   # REQUIRED
        charset: utf8mb4                # optional — default: utf8mb4
        pool_size: 5                    # optional — default: 5
        pool_timeout: 30                # optional — default: 30

  file:
    csv_employees:
      type: file                        # REQUIRED
      config:
        file_type: delimited            # REQUIRED — delimited | excel | parquet

    excel_budget:
      type: file
      config:
        file_type: excel                # REQUIRED

    parquet_events:
      type: file
      config:
        file_type: parquet              # REQUIRED

  notification:
    email_alerts:
      type: email                       # REQUIRED
      config:
        smtp_host: smtp.example.com     # REQUIRED
        smtp_port: 587                  # optional — default: 587
        sender: alerts@example.com      # REQUIRED
        recipients:                     # REQUIRED — one or more addresses
          - admin@example.com
          - data-team@example.com
        use_tls: true                   # optional — default: true
        password: { "env": "SMTP_PASSWORD" }    # optional

# ── IO Managers ────────────────────────────────────────────────────────────
io_managers:
  polars_io:
    resource: database.db_oracle_hr     # optional — resource reference for metadata
    config:
      type: hybrid                      # optional — memory | parquet | hybrid, default: memory
      memory_threshold_mb: 100          # optional — default: 100 MB (hybrid only)
      staging_dir: employee_etl         # optional — appended to /tmp/axon_storage/

# ── Assets ─────────────────────────────────────────────────────────────────
assets:

  # Source asset — reads from a database
  - name: read_employees                # REQUIRED — unique within this pipeline
    description: "Read all active employees from Oracle HR schema"
    compute_kind: sql                   # optional — default: sql
    resources:                          # optional — resource references
      - database.db_oracle_hr
    io_manager: polars_io               # optional — must match a key in io_managers
    materialize:
      read_sql: "SELECT emp_id, emp_name, salary, hire_date FROM hr.employees WHERE active = 1"
                                        # REQUIRED for source assets
      execute_sql: "CALL hr.pre_extract()"  # optional — runs before read_sql
      batch_size: 500                   # optional — default: 1000
    columns:                            # optional — cast and rename columns
      - name: emp_id
        to: integer                     # REQUIRED — target type
      - name: emp_name
        to: string
        as: employee_name               # optional — rename after casting
      - name: salary
        to: float
        on_failure: coerce              # optional — error | null | coerce, default: error
      - name: hire_date
        to: date
        format: "%Y-%m-%d"              # REQUIRED for date and timestamp types

  # Source asset — reads from a delimited file
  - name: read_events
    description: "Read inbound event records from CSV drop zone"
    compute_kind: file                  # REQUIRED to identify as a file source
    resources:
      - file.csv_employees
    io_manager: polars_io
    materialize:
      file_path: /data/incoming/events.csv  # REQUIRED
      delimiter: ","                    # optional — default: ","
      header_rows: 1                    # optional — default: 1 (0 = no header)
      footer_rows: 0                    # optional — default: 0
      text_enclosure: '"'               # optional — default: '"'
      row_separator: "\n"               # optional — default: "\n"
      encoding: "utf-8"                 # optional — default: utf-8
      skip_rows: 0                      # optional — rows to skip before the header
      null_values: ["", "NULL", "N/A"]  # optional — strings treated as null

  # Target asset — writes to a database
  - name: write_employees
    description: "Load processed employees into the analytics staging table"
    compute_kind: sql
    resources:
      - database.db_pg_analytics
    io_manager: polars_io
    depends_on:                         # optional — upstream asset names
      - read_employees
    materialize:
      target_table: staging.employees   # REQUIRED for target assets
      load_strategy: upsert             # optional — replace | append | upsert, default: append
      upsert_keys:                      # REQUIRED when load_strategy is upsert
        - emp_id
      batch_size: 500                   # optional — default: 1000
      pre_load_sql: "DELETE FROM staging.employees WHERE load_date = CURRENT_DATE"
                                        # optional — runs before the write
      post_load_sql: |                  # optional — runs after the write
        INSERT INTO audit.load_log (table_name, load_ts)
        VALUES ('staging.employees', CURRENT_TIMESTAMP)

  # Target asset — writes to a file
  - name: write_events_report
    description: "Export processed events to Excel report"
    compute_kind: file
    resources:
      - file.excel_budget
    io_manager: polars_io
    depends_on:
      - read_events
    materialize:
      file_path: /data/outgoing/events_report.xlsx  # REQUIRED
      sheet_name: "Processed Events"    # optional
      header_rows: 1                    # optional — default: 1

  # Execute-only asset — calls a stored procedure; no DataFrame involved
  - name: rebuild_summary_table
    description: "Trigger the nightly analytics aggregation procedure"
    compute_kind: sql
    resources:
      - database.db_oracle_hr
    io_manager: polars_io
    materialize:
      execute_sql: "CALL HR.REBUILD_SUMMARY()"  # REQUIRED — no read_sql or target_table

  # Partitioned source asset — processes one day at a time
  - name: daily_sales
    description: "Load daily sales data — one partition per day"
    io_manager: polars_io
    resources:
      - database.db_pg_analytics
    materialize:
      read_sql: "SELECT * FROM sales WHERE sale_date = '${partition_key}'::date"
    partitions:
      type: daily                       # REQUIRED — daily | hourly | monthly | static
      start_date: "2023-01-01"          # optional — strongly recommended for time-based
      timezone: "US/Eastern"            # optional — default: US/Eastern
      fmt: "%Y-%m-%d"                   # optional — default: %Y-%m-%d

# ── Jobs ───────────────────────────────────────────────────────────────────
jobs:
  - name: employee_etl_job              # REQUIRED
    description: "Full employee ETL — extract, transform, load"
    asset_selection:                    # REQUIRED — assets to run in this job
      - read_employees
      - write_employees
    tags:                               # optional — metadata on every run
      pipeline: employee_etl
      priority: high
    error_policy:                       # optional — overrides global default_retry
      max_retries: 3                    # optional — default: 3
      backoff_seconds: 120              # optional — default: 60

# ── Schedules ──────────────────────────────────────────────────────────────
schedules:
  - name: daily_6am_et                  # REQUIRED
    job: employee_etl_job               # REQUIRED — must match a job name above
    cron: "0 6 * * *"                  # REQUIRED — 6:00 AM every day
    execution_timezone: "US/Eastern"    # optional — default: DEFAULT_EXECUTION_TIMEZONE
    status: active                      # optional — active | inactive, default: active

# ── Sensors ────────────────────────────────────────────────────────────────
sensors:

  # File trigger — watches a directory for new CSV files
  - name: csv_file_watcher              # REQUIRED
    type: file_trigger                  # REQUIRED
    job: employee_etl_job               # REQUIRED
    status: active                      # optional — default: active
    config:
      interval_seconds: 120             # optional — default: 60
      target_path: /data/incoming       # REQUIRED
      file_pattern: "employees_*.csv"   # optional — default: * (all files)
      move_after_detect: /data/processed  # optional — move files here after trigger fires

  # DB row trigger — fires when unprocessed rows appear
  - name: new_employee_rows_check       # REQUIRED
    type: db_row_trigger                # REQUIRED
    job: employee_etl_job               # REQUIRED
    status: active                      # optional — default: active
    config:
      interval_seconds: 300             # optional — default: 300
      resource: database.db_oracle_hr   # REQUIRED
      poll_sql: "SELECT COUNT(*) FROM hr.employees WHERE processed = 'N'"
                                        # REQUIRED — must return a single number
      trigger_when: "row_count > 0"     # REQUIRED — expression using row_count

# ── Alerts ─────────────────────────────────────────────────────────────────
alerts:
  channels:
    - type: email                       # REQUIRED — currently: email
      resource: notification.email_alerts  # REQUIRED
      notify_on:                        # REQUIRED — FAILURE | SUCCESS | RETRY | SLA_MISS
        - FAILURE
        - SUCCESS
        - RETRY
        - SLA_MISS
      template: |                       # optional — custom message body
        Pipeline : {pipeline_name}
        Status   : {status}
        Run ID   : {run_id}
        Duration : {duration_seconds}s
        Error    : {error_message}

# ── Run Monitor ────────────────────────────────────────────────────────────
run_monitor:
  name: axon_run_monitor          # REQUIRED — unique sensor name
  status: active                        # optional — active | inactive, default: active
  interval_seconds: 60                  # optional — default: 60

# ── Storage Cleanup ────────────────────────────────────────────────────────
storage_cleanup:
  name: axon_storage_cleanup      # optional — default: axon_storage_cleanup
  status: active                        # optional — default: active
  days_old: 7                           # optional — delete files older than 7 days
  cron: "0 2 * * *"                    # optional — default: 2 AM daily
  directories:                          # optional — directories to clean
    - /tmp/axon_storage

# ── Error Policy ───────────────────────────────────────────────────────────
error_policy:
  sla_seconds: 7200                     # optional — SLA alert threshold; default: 10800 (3h)
  default_retry:
    max_retries: 3                      # optional — default: 3
    backoff_seconds: 60                 # optional — default: 60
  on_failure:
    notify:                             # optional
      - notification.email_alerts
  on_success:
    notify:                             # optional
      - notification.email_alerts
  on_retry:
    notify:                             # optional
      - notification.email_alerts
```

---

## Shared Configuration

Axon supports a shared configuration layer that is merged into every pipeline at load time. Place YAML files in `pipelines/shared/` to define resources, alerts, run monitors, and storage cleanup settings that apply globally across all pipelines — without duplicating them in every pipeline file.

**Use cases for shared configuration:**
- A single SMTP alert channel used by all pipelines
- A central `run_monitor` sensor watching all pipeline runs
- A shared database connection referenced by many pipelines
- Global storage cleanup settings

Pipeline-level settings always take precedence over shared settings when there is a conflict.

```yaml
# pipelines/shared/common.yaml

resources:
  database:
    db_shared_warehouse:
      type: postgres
      config:
        host: warehouse.db.example.com
        database: warehouse
        user: shared_user
        password: { "env": "WAREHOUSE_PASSWORD" }

  notification:
    email_alerts:
      type: email
      config:
        smtp_host: smtp.example.com
        sender: alerts@example.com
        recipients:
          - data-team@example.com
        password: { "env": "SMTP_PASSWORD" }

alerts:
  channels:
    - type: email
      resource: notification.email_alerts
      notify_on: [FAILURE, SLA_MISS]

run_monitor:
  name: axon_global_run_monitor
  status: active
  interval_seconds: 60

storage_cleanup:
  status: active
  days_old: 7
  cron: "0 2 * * *"
  directories:
    - /tmp/axon_storage
```

---

## Ops Mode — Script Orchestration

Axon supports a **multi-project workspace** for running YAML-native pipelines and legacy Python scripts side-by-side. Ops Mode lets you integrate existing Python scripts into Dagster scheduling and dependency management without modifying a single line of Python.

**How it works:** Axon automatically discovers Ops Mode pipeline YAML files placed in `pipelines/ops/`. It uses `importlib` to import the specified module at runtime, locates the function by name, and invokes it. Logs are captured, the environment is managed, and the result is wrapped in a Dagster `Output` event so it appears natively in the UI. This means any existing Python script — whether it connects to a database, calls an API, or processes files — can become a Dagster asset by adding a small YAML wrapper. Ops Mode assets do not require an `io_manager` as they directly execute Python functions. The underlying logic for building these assets can be found in `builders/assets/executable.py`.

---

### `pipeline`

The `pipeline` block in Ops Mode is identical to YAML-Native pipelines.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique pipeline identifier; used as `group_name` for all assets |
| `version` | string | No | `1.0.0` | Semantic version |
| `owner` | string | No | `""` | Team or owner responsible |
| `description` | string | No | `""` | Description of the pipeline's purpose |
| `status` | string | No | `active` | `active` or `inactive`; inactive pipelines are skipped entirely |

---

### `assets`

Ops Mode assets use the `module` and `function` fields in `materialize` to specify the Python code to execute. An `io_manager` is not required for Ops Mode assets.

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique asset name |
| `description` | string | No | `""` | Description shown in the Dagster UI |
| `compute_kind` | string | No | `python` | Compute label in the Dagster UI |
| `materialize.module` | string | **Yes** | — | Dotted Python module path (e.g. `app.ops.my_module`) |
| `materialize.function` | string | **Yes** | — | Function name to call. Arguments can be embedded inline (e.g. `run_sync(env="prod")`) |

---

### `jobs`

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique job name |
| `description` | string | No | `""` | Job description |
| `asset_selection` | string[] | **Yes** | — | List of asset names to materialise in this job |

---

### `schedules`

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique schedule name |
| `job` | string | **Yes** | — | Name of the job to trigger |
| `cron` | string | **Yes** | — | Standard cron expression (e.g. `0 0 * * *`) |
| `execution_timezone` | string | No | `US/Eastern` | Timezone for cron evaluation |
| `status` | string | No | `active` | `active` or `inactive` |

---

### `sensors`

Ops Mode supports the `file_trigger` sensor type (same as YAML-Native pipelines).

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | string | **Yes** | — | Unique sensor name |
| `type` | string | **Yes** | — | `file_trigger` currently supported |
| `job` | string | **Yes** | — | Name of the job to trigger when the sensor fires |
| `status` | string | No | `active` | `active` or `inactive` |
| `config.target_path` | string | **Yes** | — | Directory to monitor for new files |
| `config.file_pattern` | string | No | `*` | Glob pattern to match files (e.g. `*.csv`, `incoming_*.xlsx`) |
| `config.move_after_detect` | string | No | — | If provided, files are moved to this directory before triggering. Axon automatically handles filename collisions by appending a millisecond timestamp and counter |
| `config.interval_seconds` | int | No | `60` | Polling frequency in seconds |

> **Dynamic Pathing:** When a file sensor triggers a run, it automatically injects a `sensor.file_path` tag into the Dagster run metadata. You can use `${sensor.file_path}` in your asset's `file_path` configuration to process the exact file discovered by the sensor (including its archived/renamed path).

---

### Complete Ops Reference YAML

```yaml
# ═══════════════════════════════════════════════════════════════════════════
# Axon Ops Mode — Complete Configuration Reference
# ═══════════════════════════════════════════════════════════════════════════

pipeline:
  name: employee_sync_ops               # REQUIRED
  version: "1.0.0"                      # optional — default: "1.0.0"
  owner: data-team                      # optional
  description: "Runs the legacy employee sync Python script via Dagster"
  status: active                        # optional — active | inactive, default: active

assets:
  - name: sync_employees                # REQUIRED
    description: "Calls the legacy Python sync function"
    compute_kind: python                # optional — default: python
    # io_manager is not needed for Ops Mode assets
    materialize:
      module: app.ops.employee_sync     # REQUIRED — dotted module path
      function: run_sync(env="prod")    # REQUIRED — function name with optional inline args

  - name: send_summary_report
    description: "Generates and emails a post-sync summary"
    compute_kind: python
    materialize:
      module: app.ops.reporting
      function: send_daily_report(recipients=["team@example.com"])

jobs:
  - name: employee_sync_job             # REQUIRED
    description: "Run employee sync then send summary report"
    asset_selection:                    # REQUIRED
      - sync_employees
      - send_summary_report

schedules:
  - name: nightly_sync                  # REQUIRED
    job: employee_sync_job              # REQUIRED
    cron: "0 0 * * *"                  # REQUIRED — midnight every day
    execution_timezone: "US/Eastern"    # optional — default: US/Eastern
    status: active                      # optional — active | inactive, default: active

sensors:
  - name: trigger_on_file_drop          # REQUIRED
    type: file_trigger                  # REQUIRED
    job: employee_sync_job              # REQUIRED
    status: active                      # optional — default: active
    config:
      target_path: /data/incoming       # REQUIRED
      file_pattern: "sync_trigger_*.txt" # optional — default: * (all files)
      move_after_detect: /data/archive  # optional — prevents re-triggering
      interval_seconds: 60              # optional — default: 60
```

---

## Environment Variables

Axon resolves environment variables at startup (for `${VAR}` syntax) or at runtime (for `{"env": "VAR"}` syntax). Sensitive values should always use the `{"env": "VAR"}` form to prevent them from appearing in the Dagster UI or log output.

Variables can be provided in two ways:

**Option 1 — Shell environment:**
```bash
export ORACLE_PASSWORD=my_oracle_secret
export PG_PASSWORD=my_postgres_secret
export SMTP_PASSWORD=my_smtp_secret
```

**Option 2 — `.env` file at the project root (auto-loaded at startup):**
```env
# .env
ORACLE_PASSWORD=my_oracle_secret
PG_PASSWORD=my_postgres_secret
MYSQL_PASSWORD=my_mysql_secret
SMTP_PASSWORD=my_smtp_secret
```

> [!WARNING]
> Never commit your `.env` file to version control. Add it to `.gitignore`. Use `{"env": "VAR"}` form in YAML rather than hardcoding passwords or interpolating them with `${VAR}` — the `{"env": "VAR"}` form is masked in the Dagster UI and not stored in the parsed config object.

---

## Design Decisions

| Decision | Choice | Rationale |
| :--- | :--- | :--- |
| Database library | `SQLAlchemy` + native drivers | Single abstraction covers Oracle (`cx_Oracle`), PostgreSQL (`psycopg2`), and MySQL (`pymysql`) with a consistent API |
| File I/O | Polars native readers | Zero-copy reads for CSV, Excel, and Parquet with no pandas dependency. Faster parse, lower memory |
| DataFrame format | Polars | Faster than pandas for most ETL workloads, native Apache Arrow columnar format, all operations vectorised |
| Config validation | Pydantic v2 | Fast, strict schema validation with clear, actionable error messages at startup before any Dagster code runs |
| Asset grouping | `group_name = pipeline_name` | Dagster best practice for multi-pipeline workspaces. Keeps each pipeline's assets visually grouped in the UI |
| Data transport | Hybrid IO Manager | Small DataFrames stay in RAM for speed; large ones spill to Parquet automatically. No manual configuration needed per asset |
| Type casting | Per-column vectorised casters | Each type has its own dedicated caster class. Extensible without touching existing code. All operations run on Polars expressions with no Python loops |
| Alert system | Observer pattern | Alert channels (email, future Slack/Teams) register as observers. Adding a new channel type requires no changes to the dispatcher |
| Email component | Reusable `EmailSender` | Decoupled from the alert system — can be used directly from any asset or op |
| Credential handling | `{"env": "VAR"}` + EnvVar | Secrets stay masked in the Dagster UI and are never stored in the parsed config object. Compatible with Docker secrets, Kubernetes secrets, and Vault |
| Resource key format | Dot-notation → underscore | `database.db_oracle_hr` in YAML becomes `database_db_oracle_hr` as a Python attribute. Readable in config, valid as a Python identifier |
| Thread safety | `threading.Lock` | `InMemoryDataFrameStore` and `AlertDispatcher` both protect their shared state with locks. Safe for multi-threaded Dagster deployments |
| Connection lifecycle | Lazy initialization | Engines are created on first use, not at parse time. Dagster can start and parse configs even if a database is down |

---

## Exception Hierarchy

All Axon exceptions inherit from `AxonError`, making it straightforward to catch and handle framework errors separately from generic Python exceptions.

```text
AxonError (base.py)
├── UnknownTypeError (base.py)    — Unsupported resource/cast/file types
│
├── ConfigurationError (config.py) — YAML validation or structural failures
├── MissingEnvVarError (config.py) — Unresolved ${VAR} references
├── PipelineNotFoundError (config.py) — Requested pipeline YAML not found
│
├── DatabaseError (database.py)    — SQL/Connection/DB-level failures
│
├── CastError (casting.py)         — Column casting failed (on_failure: error)
└── CoerceError (casting.py)       — Coercion failed (on_failure: coerce)
```

## CLI Scaffolding Structure

When you initialize a new project using `axon-create <project_name>`, a local git repository is automatically initialized and the following structure is generated:

```text
my-project/
├── app/                        # Custom Python logic (Purely your code)
│   ├── __init__.py
│   └── ops/                    # Specific operations/scripts
│       ├── __init__.py
│       └── sample_ops.py
│
├── pipelines/                  # YAML configurations
│   ├── sample_pipeline.yaml    # Core pipeline definition
│   ├── ops/                    # YAML-based operation overrides
│   │   └── sample_ops.yaml
│   └── shared/                 # Shared YAML snippets
│       └── shared.yaml
│
├── .env.sample                 # Sample environment secrets
├── .gitignore                  # Git exclusion rules
├── dagster.yaml                # Orchestrator settings
├── pyproject.toml              # Build & dependency metadata
├── workspace.yaml              # Dagster workspace definition
└── README.md                   # Project-specific documentation
```

---

## Project Layout

```
axon/
├── app/                                  # Pure Python Execution Layer (Purely your code)
│   ├── __init__.py                       # Make app a package for easy imports
│   ├── my_custom_module.py               
│   └── ops/                              # Ops Mode (Python script) pipeline definitions
│       └── sample_ops.py
│
├── pipelines/                            # YAML pipeline definitions — auto-discovered at startup
│   ├── shared/                           # Shared config merged into all pipelines
│   │   └── shared.yaml
│   ├── demo/                             # YAML-Native example pipelines
│   │   ├── db2db.yaml
│   │   ├── db2file.yaml
│   │   ├── file2db.yaml
│   │   ├── file2file.yaml
│   │   ├── memory_ingest.yaml
│   │   └── multi_db_ingest.yaml
│   ├── ops/                              # Ops Mode (Python script) pipeline definitions
│   │   └── example_ops.yaml
│   └── my_pipeline.yaml                  # Your pipeline definition goes here
│
├── src/
│   ├── axon/                       # Core framework source
│   │   ├── core/                         # Pure-Python, framework-agnostic engine
│   │   │   ├── models/                   # Pydantic config models
│   │   │   ├── components/               # DB reader/writer, file reader/writer, email
│   │   │   │   ├── database/             #   DataReader, DataWriter (no Dagster deps)
│   │   │   │   ├── file/                 #   FileReader, FileWriter
│   │   │   │   └── email/                #   EmailSender
│   │   │   ├── casting/                  # Vectorised column casters (Polars)
│   │   │   ├── config/                   # ConfigLoader — YAML → PipelineConfig
│   │   │   ├── exceptions/               # Modular exception hierarchy
│   │   │   │   ├── base.py
│   │   │   │   ├── config.py
│   │   │   │   ├── casting.py
│   │   │   │   └── database.py
│   │   │   └── utils/
│   │   │       ├── logger.py             # Console + Dagster dual logger
│   │   │       └── helpers.py            # Shared helpers (e.g. is_privilege_error)
│   │   │
│   │   ├── builders/                     # Translates PipelineConfig → Dagster objects
│   │   │   ├── assets/                   # Asset builders
│   │   │   │   ├── database.py           #   DatabaseAssetBuilder (source + target)
│   │   │   │   ├── file.py               #   FileAssetBuilder (source + target)
│   │   │   │   ├── executable.py         #   ExecutableAssetBuilder (Ops/Python)
│   │   │   │   └── utils.py              #   Shared helpers (render_template, etc.)
│   │   │   ├── resources/                # ResourceBuilder — DB, file, email
│   │   │   ├── io_managers/              # IOManagerBuilder — memory, parquet, hybrid
│   │   │   ├── jobs/                     # JobBuilder
│   │   │   ├── schedules/                # ScheduleBuilder
│   │   │   ├── sensors/                  # SensorBuilder — file_trigger, db_row_trigger
│   │   │   └── alerts/                   # AlertBuilder + AlertDispatcher (Observer)
│   │   │
│   │   ├── loader.py                     # PipelineLoader — orchestrates all builders
│   │   └── definitions.py                # Dagster entry point (defs = _build_defs())
│   │
│   └── axon_cli/                   # CLI tooling
│       ├── ui/                           # YAML Wizard web assets
│       │   └── index.html
│       ├── templates/                    # Jinja2 templates for project scaffolding
│       └── cli.py                        # Click command definitions
│
├── tests/                                # Test suite
├── .env                                  # Local credentials (gitignored)
├── .gitignore
├── dagster.yaml                          # Dagster instance configuration
├── workspace.yaml                        # Dagster workspace entry point
└── pyproject.toml                        # Project dependencies and CLI entry points
```

---

## Testing

Axon has a 62-test suite covering models, casters, factories, and integration paths.

```bash
# Run the full test suite
pytest tests/ -v

# Run only unit tests (no database required)
pytest tests/unit/ -v

# Run only integration tests (requires configured database connections)
pytest tests/integration/ -v

# Run with coverage report
pytest tests/ --cov=axon --cov-report=term-missing -v

# Run a specific test file
pytest tests/unit/test_casters.py -v

# Run tests matching a keyword
pytest tests/ -k "oracle" -v
```

## Troubleshooting Common Issues

### 1. File Sensor Skipping Trigger on Same Filename
**Symptom**: Dagster skips processing a file (e.g. `employees.csv`) if a file with the exact same name was previously loaded, logging `"Skipping 1 run for sensor... already completed with run keys"`.
**Root Cause**: Dagster prevents identical `run_key`s from executing twice to prevent infinite loops. If the `run_key` is just the filename, the second drop of that file is ignored.
**Fix**: In `SensorFactory._build_file_sensor`, append a UNIX timestamp to the `run_key` (e.g., `run_key=f"{sensor_name}_{filename}_{timestamp}"`) to force Dagster to treat every file discovery event as uniquely actionable.

### 2. Zero Rows Inserted Across Target Databases
**Symptom**: Pipeline runs successfully, logs "Inserted 0 rows", but the source file definitely has data.
**Root Cause**: Dagster runs multiprocess execution by default. The `InMemoryIOManager` cannot pass dataframes across process boundaries, silently dropping the data. When `type: parquet` is defined in `io_managers`, it was ignored because standard Pydantic V2 strips "extra" fields during parsing.
**Fix**: 
1. `IOManagerConfig` model explicitly declares `type: Optional[str] = None`.
2. `IOManagerFactory` references `config.type` directly. 
3. The YAML explicitly requests `type: parquet`. This allows dataframes to persist to disk across processes.

### 3. "File not found: ${sensor.file_path}" Error
**Symptom**: Running a pipeline with a dynamic path fails because the tag variable is not successfully injected into the `target_path`.
**Root Cause**: The interpolation engine incorrectly looked for tags or used string substitution that mutated the root pipeline schema across simultaneous jobs.
**Fix**: `AssetFactory._render_template` uses regex `re.sub(r"\$\{([a-zA-Z0-9_.-]+)\}", ...)` against `context.run_tags`, executing safely against a local `rendered_file_path` variable so the global definition remains untouched.

