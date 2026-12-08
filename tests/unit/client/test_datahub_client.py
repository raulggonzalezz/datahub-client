"""Unit tests for the DataHub functional client."""

from unittest.mock import Mock

import pytest

from datahub_client import datahub_client as client_module
from datahub_client.config import DataHubConfig


@pytest.fixture
def config():
    return DataHubConfig(
        url="http://datahub-gms:8080",
        token="test-token",
        dataset_platform="s3",
        environment="DEV",
        dataflow_cluster="tracecore-cluster",
        dataflow_orchestrator="airflow",
        dataflow_id="tracecore",
        dashboard_platform="superset",
    )


@pytest.fixture
def client(monkeypatch, config):
    emitter = Mock()
    emitter_factory = Mock(return_value=emitter)
    monkeypatch.setattr(client_module, "DatahubEmitter", emitter_factory)

    instance = client_module.DatahubClient(config=config)

    return instance, emitter, emitter_factory


def test_client_initializes_emitter_with_same_config(client, config):
    _, _, emitter_factory = client

    emitter_factory.assert_called_once_with(config=config)


def test_register_pipeline_run_passes_config_and_current_metadata_arguments(
    client,
    config,
    monkeypatch,
):
    instance, emitter, _ = client
    emit = Mock()
    monkeypatch.setattr(client_module, "emit_pipeline_metadata", emit)

    result = instance.register_pipeline_run(
        dag_id="orders_dag",
        task_id="aggregate_orders",
        flow_name="orders",
        airflow_run_id="scheduled__run-1",
        execution_ts="2026-11-04T10:00:00",
        inputs=["s3://lake/raw/orders"],
        outputs_metadata=[
            {
                "path": "s3://lake/curated/orders",
                "version": 1,
                "column_lineage": {"total": ["amount"]},
            }
        ],
        status="SUCCESS",
        start_time="2026-11-04T10:00:00",
    )

    assert result is True
    emit.assert_called_once_with(
        emitter=emitter,
        dag_id="orders_dag",
        task_id="aggregate_orders",
        flow_name="orders",
        airflow_run_id="scheduled__run-1",
        execution_ts="2026-11-04T10:00:00",
        inputs=["s3://lake/raw/orders"],
        outputs_metadata=[
            {
                "path": "s3://lake/curated/orders",
                "version": "1",
                "column_lineage": {"total": ["amount"]},
            }
        ],
        status="SUCCESS",
        start_time="2026-11-04T10:00:00",
        config=config,
    )


def test_register_pipeline_run_supports_legacy_outputs(
    client,
    config,
    monkeypatch,
):
    instance, _, _ = client
    emit = Mock()
    monkeypatch.setattr(client_module, "emit_pipeline_metadata", emit)

    result = instance.register_pipeline_run(
        dag_id="orders_dag",
        task_id="aggregate_orders",
        flow_name="orders",
        airflow_run_id="run-1",
        execution_ts="2026-11-04T10:00:00",
        outputs=["s3://lake/curated/orders"],
        column_lineage={"total": ["amount"]},
    )

    assert result is True
    assert emit.call_args.kwargs["config"] is config
    assert emit.call_args.kwargs["outputs_metadata"] == [
        {
            "path": "s3://lake/curated/orders",
            "version": None,
            "column_lineage": {"total": ["amount"]},
        }
    ]


def test_register_pipeline_run_returns_false_on_error(client, monkeypatch):
    instance, _, _ = client
    emit = Mock(side_effect=RuntimeError("DataHub unavailable"))
    monkeypatch.setattr(client_module, "emit_pipeline_metadata", emit)

    result = instance.register_pipeline_run(
        dag_id="dag",
        task_id="task",
        flow_name="flow",
        airflow_run_id="run",
        execution_ts="2026-11-04T10:00:00",
    )

    assert result is False


def test_register_pipeline_run_reraises_when_requested(client, monkeypatch):
    instance, _, _ = client
    emit = Mock(side_effect=RuntimeError("DataHub unavailable"))
    monkeypatch.setattr(client_module, "emit_pipeline_metadata", emit)

    with pytest.raises(RuntimeError, match="DataHub unavailable"):
        instance.register_pipeline_run(
            dag_id="dag",
            task_id="task",
            flow_name="flow",
            airflow_run_id="run",
            execution_ts="2026-11-04T10:00:00",
            raise_on_error=True,
        )


def test_normalize_outputs_metadata_copies_and_normalizes_values():
    original = {
        "path": "s3://lake/output",
        "version": 3,
    }

    normalized = client_module.DatahubClient._normalize_outputs_metadata(
        outputs_metadata=[original],
    )

    assert normalized == [
        {
            "path": "s3://lake/output",
            "version": "3",
            "column_lineage": {},
        }
    ]
    assert original == {"path": "s3://lake/output", "version": 3}


@pytest.mark.parametrize(
    ("outputs_metadata", "error", "message"),
    [
        ([None], TypeError, "output[0] must be dict"),
        ([{"version": 1}], ValueError, "outputs_metadata requires 'path'"),
        (
            [{"path": "s3://lake/output", "version": []}],
            TypeError,
            "version must be str/int/float",
        ),
    ],
)
def test_normalize_outputs_metadata_rejects_invalid_values(
    outputs_metadata,
    error,
    message,
):
    with pytest.raises(error) as exc_info:
        client_module.DatahubClient._normalize_outputs_metadata(
            outputs_metadata=outputs_metadata,
        )

    assert str(exc_info.value) == message


def test_register_dataset_incident_passes_config(client, config, monkeypatch):
    instance, emitter, _ = client
    emit = Mock(return_value="urn:li:incident:123")
    monkeypatch.setattr(client_module, "emit_dataset_incident", emit)

    result = instance.register_dataset_incident(
        dataset="s3://lake/orders",
        title="Late data",
        description="The dataset arrived late.",
        started_at=123456,
    )

    assert result == "urn:li:incident:123"
    emit.assert_called_once_with(
        emitter=emitter,
        dataset="s3://lake/orders",
        title="Late data",
        description="The dataset arrived late.",
        incident_type="CUSTOM",
        custom_type=None,
        priority="HIGH",
        source_type="MANUAL",
        source_urn=None,
        started_at=123456,
        config=config,
    )


def test_register_dataset_incident_error_contract(client, monkeypatch):
    instance, _, _ = client
    emit = Mock(side_effect=RuntimeError("DataHub unavailable"))
    monkeypatch.setattr(client_module, "emit_dataset_incident", emit)

    assert instance.register_dataset_incident(
        dataset="s3://lake/orders",
        title="Late data",
        description="The dataset arrived late.",
    ) is None

    with pytest.raises(RuntimeError, match="DataHub unavailable"):
        instance.register_dataset_incident(
            dataset="s3://lake/orders",
            title="Late data",
            description="The dataset arrived late.",
            raise_on_error=True,
        )


def test_register_quality_assertion_passes_config(client, config, monkeypatch):
    instance, emitter, _ = client
    emit = Mock(return_value="urn:li:assertion:123")
    monkeypatch.setattr(client_module, "emit_quality_assertion", emit)

    result = instance.register_quality_assertion(
        dataset="s3://lake/orders",
        rule_name="not_null_order_id",
        status="SUCCESS",
        description="Order ID must not be null.",
        affected_rows=0,
        total_rows=100,
        logic="order_id IS NOT NULL",
        external_url="https://quality.example/rules/1",
        timestamp_ms=123456,
    )

    assert result == "urn:li:assertion:123"
    emit.assert_called_once_with(
        emitter=emitter,
        dataset="s3://lake/orders",
        rule_name="not_null_order_id",
        status="SUCCESS",
        description="Order ID must not be null.",
        affected_rows=0,
        total_rows=100,
        logic="order_id IS NOT NULL",
        external_url="https://quality.example/rules/1",
        timestamp_ms=123456,
        config=config,
    )


def test_register_quality_assertion_error_contract(client, monkeypatch):
    instance, _, _ = client
    emit = Mock(side_effect=RuntimeError("DataHub unavailable"))
    monkeypatch.setattr(client_module, "emit_quality_assertion", emit)

    assert instance.register_quality_assertion(
        dataset="s3://lake/orders",
        rule_name="not_null_order_id",
        status="FAILURE",
    ) is None

    with pytest.raises(RuntimeError, match="DataHub unavailable"):
        instance.register_quality_assertion(
            dataset="s3://lake/orders",
            rule_name="not_null_order_id",
            status="FAILURE",
            raise_on_error=True,
        )


def test_register_dashboard_operation_passes_all_arguments(client, config, monkeypatch):
    instance, emitter, _ = client
    emit = Mock()
    monkeypatch.setattr(client_module, "emit_dashboard_operation", emit)
    inputs = ["s3://lake/sales/customers", "s3://lake/sales/orders"]
    outputs_metadata = [{"path": "s3://lake/sales/export"}]

    result = instance.register_dashboard_operation(
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="login",
        run_id="operation-123",
        execution_ts="2026-11-07T12:30:00Z",
        status="SUCCESS",
        inputs=inputs,
        outputs_metadata=outputs_metadata,
    )

    assert result is True
    emit.assert_called_once_with(
        emitter=emitter,
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="login",
        run_id="operation-123",
        execution_ts="2026-11-07T12:30:00Z",
        status="SUCCESS",
        inputs=inputs,
        outputs_metadata=outputs_metadata,
        config=config,
    )


def test_register_dashboard_operation_uses_default_optional_arguments(
    client, config, monkeypatch
):
    instance, emitter, _ = client
    emit = Mock()
    monkeypatch.setattr(client_module, "emit_dashboard_operation", emit)

    result = instance.register_dashboard_operation(
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="view",
        run_id="operation-124",
        execution_ts=123456,
    )

    assert result is True
    emit.assert_called_once_with(
        emitter=emitter,
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="view",
        run_id="operation-124",
        execution_ts=123456,
        status=None,
        inputs=None,
        outputs_metadata=None,
        config=config,
    )


def test_register_dashboard_operation_returns_false_on_error(client, monkeypatch):
    instance, _, _ = client
    monkeypatch.setattr(
        client_module,
        "emit_dashboard_operation",
        Mock(side_effect=RuntimeError("DataHub unavailable")),
    )

    assert instance.register_dashboard_operation(
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="login",
        run_id="operation-125",
        execution_ts="2026-11-07T12:30:00Z",
    ) is False


def test_register_dashboard_operation_reraises_when_requested(client, monkeypatch):
    instance, _, _ = client
    monkeypatch.setattr(
        client_module,
        "emit_dashboard_operation",
        Mock(side_effect=RuntimeError("DataHub unavailable")),
    )

    with pytest.raises(RuntimeError, match="DataHub unavailable"):
        instance.register_dashboard_operation(
            flow_name="sales",
            dashboard_id="sales_application",
            task_id="login",
            run_id="operation-126",
            execution_ts="2026-11-07T12:30:00Z",
            raise_on_error=True,
        )
