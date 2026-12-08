"""Functional client for registering metadata in DataHub."""

import logging
from collections.abc import Mapping
from typing import Any

from datahub_client.config import DataHubConfig
from datahub_client.emitter import DatahubEmitter
from datahub_client.metadata import emit_dataset_incident
from datahub_client.metadata import emit_dashboard_operation
from datahub_client.metadata import emit_pipeline_metadata
from datahub_client.metadata import emit_quality_assertion

logger = logging.getLogger(__name__)


class DatahubClient:
    """Expose DataHub metadata registration operations."""

    def __init__(self, config: DataHubConfig) -> None:
        """Create a client with one reusable, explicitly configured emitter.

        Args:
            config: DataHub connection and metadata configuration.
        """
        self._config = config
        self._emitter = DatahubEmitter(config=config)

    def register_pipeline_run(
        self,
        dag_id: str,
        task_id: str,
        flow_name: str,
        airflow_run_id: str,
        execution_ts: str,
        inputs: list[str] | None = None,
        outputs_metadata: list[dict[str, Any]] | None = None,
        status: str | None = None,
        start_time: Any = None,
        outputs: list[str] | None = None,
        column_lineage: dict[str, Any] | None = None,
        raise_on_error: bool = False,
    ) -> bool:
        """Register pipeline metadata in DataHub.

        ``outputs_metadata`` is the preferred output representation.
        The legacy ``outputs`` and ``column_lineage`` arguments remain
        supported for existing callers.

        Returns:
            ``True`` on success and ``False`` on failure, unless
            ``raise_on_error`` is enabled.
        """
        try:
            normalized_outputs = self._normalize_outputs_metadata(
                outputs_metadata=outputs_metadata,
                outputs=outputs,
                column_lineage=column_lineage,
            )

            normalized_inputs = list(inputs or [])

            logger.info("DATAHUB MANUAL REGISTRATION")
            logger.info("dag_id=%s", dag_id)
            logger.info("task_id=%s", task_id)
            logger.info("flow_name=%s", flow_name)
            logger.info("airflow_run_id=%s", airflow_run_id)
            logger.info("execution_ts=%s", execution_ts)
            logger.info("status=%s", status)
            logger.info("inputs=%s", normalized_inputs)
            logger.info("outputs_metadata=%s", normalized_outputs)

            if not normalized_outputs:
                logger.warning("no outputs received")

            emit_pipeline_metadata(
                emitter=self._emitter,
                dag_id=dag_id,
                task_id=task_id,
                flow_name=flow_name,
                airflow_run_id=airflow_run_id,
                execution_ts=execution_ts,
                inputs=normalized_inputs,
                outputs_metadata=normalized_outputs,
                status=status,
                start_time=start_time,
                config=self._config,
            )

            logger.info("metadata emitted")
            return True

        except Exception:
            logger.exception("error registering pipeline metadata")
            if raise_on_error:
                raise
            return False

    def register_dashboard_operation(
        self,
        flow_name: str,
        dashboard_id: str,
        task_id: str,
        run_id: str,
        execution_ts: Any,
        status: str | None = None,
        inputs: list[str] | None = None,
        outputs_metadata: list[dict[str, Any]] | None = None,
        raise_on_error: bool = False,
    ) -> bool:
        """Register one operational event associated with a dashboard.

        The metadata module owns entity preparation, lineage and DataHub
        process-instance emission. This method only delegates the operation
        and applies the client's error-handling contract.

        Returns:
            ``True`` on success and ``False`` on failure, unless
            ``raise_on_error`` is enabled.
        """
        try:
            emit_dashboard_operation(
                emitter=self._emitter,
                flow_name=flow_name,
                dashboard_id=dashboard_id,
                task_id=task_id,
                run_id=run_id,
                execution_ts=execution_ts,
                status=status,
                inputs=inputs,
                outputs_metadata=outputs_metadata,
                config=self._config,
            )
            logger.info(
                "Dashboard operation registered: dashboard=%s task=%s run=%s",
                dashboard_id,
                task_id,
                run_id,
            )
            return True
        except Exception:
            logger.exception("Error registering dashboard operation.")
            if raise_on_error:
                raise
            return False

    @staticmethod
    def _normalize_outputs_metadata(
        outputs_metadata: list[dict[str, Any]] | None = None,
        outputs: list[str] | None = None,
        column_lineage: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Return independent, validated output metadata dictionaries."""
        if outputs_metadata is not None:
            normalized: list[dict[str, Any]] = []

            for idx, output_meta in enumerate(outputs_metadata):
                if not isinstance(output_meta, Mapping):
                    raise TypeError(f"output[{idx}] must be dict")

                item = dict(output_meta)

                if "path" not in item:
                    raise ValueError("outputs_metadata requires 'path'")

                item.setdefault("column_lineage", column_lineage or {})
                item.setdefault("version", None)

                version = item["version"]
                if version is not None and not isinstance(
                    version, (str, int, float)
                ):
                    raise TypeError("version must be str/int/float")

                if version is not None:
                    item["version"] = str(version)

                normalized.append(item)

            return normalized

        return [
            {
                "path": output,
                "version": None,
                "column_lineage": column_lineage or {},
            }
            for output in (outputs or [])
        ]

    def register_dataset_incident(
        self,
        dataset: str,
        title: str,
        description: str,
        incident_type: str = "CUSTOM",
        custom_type: str | None = None,
        priority: str = "HIGH",
        source_type: str = "MANUAL",
        source_urn: str | None = None,
        started_at: int | None = None,
        raise_on_error: bool = False,
    ) -> str | None:
        """Register an incident associated with a DataHub dataset."""
        try:
            return emit_dataset_incident(
                emitter=self._emitter,
                dataset=dataset,
                title=title,
                description=description,
                incident_type=incident_type,
                custom_type=custom_type,
                priority=priority,
                source_type=source_type,
                source_urn=source_urn,
                started_at=started_at,
                config=self._config,
            )
        except Exception:
            logger.exception("Error registering dataset incident.")
            if raise_on_error:
                raise
            return None

    def register_quality_assertion(
        self,
        dataset: str,
        rule_name: str,
        status: str,
        description: str | None = None,
        affected_rows: int | None = None,
        total_rows: int | None = None,
        logic: str | None = None,
        external_url: str | None = None,
        timestamp_ms: int | None = None,
        raise_on_error: bool = False,
    ) -> str | None:
        """Register a quality assertion and its result in DataHub."""
        try:
            return emit_quality_assertion(
                emitter=self._emitter,
                dataset=dataset,
                rule_name=rule_name,
                status=status,
                description=description,
                affected_rows=affected_rows,
                total_rows=total_rows,
                logic=logic,
                external_url=external_url,
                timestamp_ms=timestamp_ms,
                config=self._config,
            )
        except Exception:
            logger.exception("Error registering quality assertion.")
            if raise_on_error:
                raise
            return None