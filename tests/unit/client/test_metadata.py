"""Unit tests for DataHub metadata configuration propagation."""

from typing import Any

import pytest

from datahub_client.config import DataHubConfig
from datahub_client import metadata


@pytest.fixture
def datahub_config() -> DataHubConfig:
    return DataHubConfig(
        url="http://datahub.example",
        token="test-token",
        dataset_platform="s3",
        environment="PROD",
        dataflow_cluster="tracecore-cluster",
        dataflow_orchestrator="airflow",
        dataflow_id="default-flow",
        dashboard_platform="superset",
    )


class FakeEmitter:
    def __init__(self) -> None:
        self.emitted: list[Any] = []

    def get_aspect(self, entity_urn: str, aspect_type: type) -> None:
        return None

    def get_domain(self, entity_urn: str) -> list[str]:
        return ["urn:li:domain:existing"]

    def emit(self, proposal: Any) -> None:
        self.emitted.append(proposal)

    def set_domain(self, entity_urn: str, domain_name: str) -> None:
        raise AssertionError("No domain assignment should be required")


def test_ensure_dataset_passes_configuration(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    received: dict[str, Any] = {}

    def build_dataset_urn(dataset_path: str, *, config: DataHubConfig) -> str:
        received["config"] = config
        return "urn:li:dataset:(urn:li:dataPlatform:s3,bucket.table,PROD)"

    monkeypatch.setattr(metadata, "make_dataset_urn", build_dataset_urn)
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)

    result = metadata.ensure_dataset(
        emitter,
        "s3://bucket/table",
        config=datahub_config,
    )

    assert result == "urn:li:dataset:(urn:li:dataPlatform:s3,bucket.table,PROD)"
    assert received["config"] is datahub_config
    # Dataset properties and the TraceCore environment metadata are emitted separately.
    assert len(emitter.emitted) == 3


def test_ensure_dataset_schema_passes_configuration(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    received: dict[str, Any] = {}

    def get_platform_urn(*, config: DataHubConfig) -> str:
        received["config"] = config
        return "urn:li:dataPlatform:s3"

    monkeypatch.setattr(metadata, "get_dataset_platform_urn", get_platform_urn)

    metadata.ensure_dataset_schema(
        emitter=emitter,
        dataset_urn="urn:li:dataset:(urn:li:dataPlatform:s3,bucket.table,PROD)",
        fields={"id", "name"},
        config=datahub_config,
    )

    assert received["config"] is datahub_config
    assert len(emitter.emitted) == 1


def test_emit_pipeline_metadata_passes_configuration_to_urn_builders(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    received: dict[str, Any] = {}
    flow_urn = "urn:li:dataFlow:(airflow,default-flow,tracecore-cluster)"
    job_urn = f"urn:li:dataJob:({flow_urn},daily-task)"

    def build_dataflow(flow_name: str | None = None, *, config: DataHubConfig) -> str:
        received["flow_config"] = config
        return flow_urn

    def build_datajob(
        job_name: str,
        flow_name: str | None = None,
        *,
        config: DataHubConfig,
    ) -> str:
        received["job_config"] = config
        return job_urn

    monkeypatch.setattr(metadata, "make_dataflow_urn", build_dataflow)
    monkeypatch.setattr(metadata, "make_datajob_urn", build_datajob)
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)

    metadata.emit_pipeline_metadata(
        emitter=emitter,
        dag_id="daily-dag",
        task_id="daily-task",
        flow_name="default-flow",
        inputs=[],
        outputs_metadata=[],
        status="SUCCESS",
        config=datahub_config,
    )

    assert received["flow_config"] is datahub_config
    assert received["job_config"] is datahub_config
    # DataFlow/DataJob metadata now includes their active Status aspects.
    assert len(emitter.emitted) == 7


def test_ensure_assertion_passes_configuration_to_dataset_urn(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    received: dict[str, Any] = {}

    def build_dataset_urn(dataset_path: str, *, config: DataHubConfig) -> str:
        received["config"] = config
        return "urn:li:dataset:(urn:li:dataPlatform:s3,bucket.table,PROD)"

    monkeypatch.setattr(metadata, "make_dataset_urn", build_dataset_urn)
    monkeypatch.setattr(metadata, "make_assertion_urn", lambda *_: "urn:li:assertion:test")
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)

    result = metadata.ensure_assertion(
        emitter=emitter,
        dataset_path="s3://bucket/table",
        rule_name="not-null-id",
        config=datahub_config,
    )

    assert result == "urn:li:assertion:test"
    assert received["config"] is datahub_config
    assert len(emitter.emitted) == 1


def test_emit_quality_assertion_propagates_same_configuration(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    received: dict[str, Any] = {}

    def ensure_dataset(emitter: Any, dataset: str, *, config: DataHubConfig) -> str:
        received["dataset_config"] = config
        return "urn:li:dataset:test"

    def ensure_assertion(**kwargs: Any) -> str:
        received["assertion_config"] = kwargs["config"]
        return "urn:li:assertion:test"

    def emit_assertion_run(**kwargs: Any) -> None:
        received["run_args"] = kwargs

    monkeypatch.setattr(metadata, "ensure_dataset", ensure_dataset)
    monkeypatch.setattr(metadata, "ensure_assertion", ensure_assertion)
    monkeypatch.setattr(metadata, "emit_assertion_run", emit_assertion_run)

    result = metadata.emit_quality_assertion(
        emitter=object(),
        dataset="s3://bucket/table",
        rule_name="not-null-id",
        status="SUCCESS",
        timestamp_ms=123,
        config=datahub_config,
    )

    assert result == "urn:li:assertion:test"
    assert received["dataset_config"] is datahub_config
    assert received["assertion_config"] is datahub_config
    assert received["run_args"]["timestamp_ms"] == 123


def test_emit_dataset_incident_propagates_configuration(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    received: dict[str, Any] = {}

    def ensure_dataset(emitter: Any, dataset: str, *, config: DataHubConfig) -> str:
        received["config"] = config
        return "urn:li:dataset:test"

    monkeypatch.setattr(metadata, "ensure_dataset", ensure_dataset)
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)

    result = metadata.emit_dataset_incident(
        emitter=emitter,
        dataset="s3://bucket/table",
        title="Dataset issue",
        description="A dataset issue was detected.",
        config=datahub_config,
    )

    import uuid

    assert result is not None
    assert result.startswith("urn:li:incident:")

    incident_id = result.removeprefix("urn:li:incident:")
    uuid.UUID(incident_id)
    
    assert received["config"] is datahub_config
    assert len(emitter.emitted) == 1


@pytest.mark.parametrize(
    ("execution_ts", "expected"),
    [
        (123456789, 123456789),
        (123456789.9, 123456789),
        ("1970-01-01T00:00:01Z", 1000),
        ("1970-01-01T01:00:01+01:00", 1000),
        ("1970-01-01T00:00:01", 1000),
    ],
)
def test_execution_timestamp_millis(execution_ts, expected):
    assert metadata._execution_timestamp_millis(execution_ts) == expected


@pytest.mark.parametrize("execution_ts", [True, False, None, object()])
def test_execution_timestamp_millis_rejects_invalid_types(execution_ts):
    with pytest.raises(TypeError):
        metadata._execution_timestamp_millis(execution_ts)


def test_execution_timestamp_millis_rejects_invalid_iso_string():
    with pytest.raises(ValueError):
        metadata._execution_timestamp_millis("not-a-timestamp")


def test_ensure_dashboard_creates_key_info_and_governance_metadata(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    dashboard_urn = "urn:li:dashboard:(superset,sales_application)"
    input_urn = "urn:li:dataset:(urn:li:dataPlatform:s3,sales.orders,PROD)"
    monkeypatch.setattr(
        metadata, "make_dashboard_urn", lambda *_args, **_kwargs: dashboard_urn
    )
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)
    monkeypatch.setattr(metadata, "ensure_environment_property", lambda *_: None)

    result = metadata.ensure_dashboard(
        emitter,
        "sales_application",
        [input_urn],
        "urn:li:dataFlow:(airflow,sales,tracecore-cluster)",
        config=datahub_config,
    )

    assert result == dashboard_urn
    key = next(
        proposal.aspect for proposal in emitter.emitted
        if isinstance(proposal.aspect, metadata.DashboardKeyClass)
    )
    info = next(
        proposal.aspect for proposal in emitter.emitted
        if isinstance(proposal.aspect, metadata.DashboardInfoClass)
    )
    assert key.dashboardTool == "superset"
    assert key.dashboardId == "sales_application"
    assert info.title == "sales_application"
    assert info.customProperties["tracecore.dataflow_urn"] == (
        "urn:li:dataFlow:(airflow,sales,tracecore-cluster)"
    )
    assert [edge.destinationUrn for edge in info.datasetEdges] == [input_urn]


def test_ensure_dashboard_preserves_existing_info_and_deduplicates_edges(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    dashboard_urn = "urn:li:dashboard:(superset,sales_application)"
    existing_input = "urn:li:dataset:(urn:li:dataPlatform:s3,sales.customers,PROD)"
    new_input = "urn:li:dataset:(urn:li:dataPlatform:s3,sales.orders,PROD)"
    existing_info = metadata.DashboardInfoClass(
        title="Sales overview",
        description="Existing description",
        lastModified=metadata.ChangeAuditStampsClass(),
        customProperties={"owner": "analytics"},
        datasetEdges=[metadata.EdgeClass(destinationUrn=existing_input)],
    )

    class ExistingInfoEmitter(FakeEmitter):
        def get_aspect(self, entity_urn: str, aspect_type: type) -> Any:
            if entity_urn == dashboard_urn and aspect_type is metadata.DashboardInfoClass:
                return existing_info
            return None

    emitter = ExistingInfoEmitter()
    monkeypatch.setattr(
        metadata, "make_dashboard_urn", lambda *_args, **_kwargs: dashboard_urn
    )
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)
    monkeypatch.setattr(metadata, "ensure_environment_property", lambda *_: None)

    metadata.ensure_dashboard(
        emitter,
        "sales_application",
        [existing_input, new_input],
        "urn:li:dataFlow:(airflow,sales,tracecore-cluster)",
        config=datahub_config,
    )

    info = next(
        proposal.aspect for proposal in emitter.emitted
        if isinstance(proposal.aspect, metadata.DashboardInfoClass)
    )
    assert info.title == "Sales overview"
    assert info.description == "Existing description"
    assert info.customProperties["owner"] == "analytics"
    assert info.customProperties["tracecore.dataflow_urn"] == (
        "urn:li:dataFlow:(airflow,sales,tracecore-cluster)"
    )
    assert {edge.destinationUrn for edge in info.datasetEdges} == {
        existing_input, new_input
    }


def test_emit_dashboard_operation_registers_dashboard_job_and_process(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    flow_urn = "urn:li:dataFlow:(airflow,sales,tracecore-cluster)"
    job_urn = f"urn:li:dataJob:({flow_urn},login)"
    dashboard_urn = "urn:li:dashboard:(superset,sales_application)"
    input_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:s3,sales.customers,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:s3,sales.orders,PROD)",
    ]
    received: dict[str, Any] = {}
    monkeypatch.setattr(
        metadata, "make_dataflow_urn", lambda *_args, **_kwargs: flow_urn
    )
    monkeypatch.setattr(
        metadata, "make_datajob_urn", lambda *_args, **_kwargs: job_urn
    )
    monkeypatch.setattr(
        metadata,
        "ensure_dataset",
        lambda _emitter, path, *, config: (
            input_urns[0] if path.endswith("customers") else input_urns[1]
        ),
    )
    monkeypatch.setattr(
        metadata, "ensure_dashboard", lambda *_args, **_kwargs: dashboard_urn
    )
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)
    monkeypatch.setattr(metadata, "ensure_environment_property", lambda *_: None)

    class FakeProcessInstance:
        def __init__(self, **kwargs: Any) -> None:
            received["instance_kwargs"] = kwargs

        def emit_process_start(self, **kwargs: Any) -> None:
            received["start_kwargs"] = kwargs

        def emit_process_end(self, **kwargs: Any) -> None:
            received["end_kwargs"] = kwargs

    monkeypatch.setattr(metadata, "DataProcessInstance", FakeProcessInstance)

    result = metadata.emit_dashboard_operation(
        emitter=emitter,
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="login",
        run_id="operation-123",
        execution_ts="1970-01-01T00:00:01Z",
        status="SUCCESS",
        inputs=["s3://lake/sales/customers", "s3://lake/sales/orders"],
        outputs_metadata=[],
        config=datahub_config,
    )

    assert result == dashboard_urn
    assert received["instance_kwargs"]["id"] == "operation-123"
    assert received["instance_kwargs"]["orchestrator"] == "airflow"
    assert received["instance_kwargs"]["cluster"] == "tracecore-cluster"
    assert received["instance_kwargs"]["inlets"] == input_urns
    assert received["instance_kwargs"]["outlets"] == []
    assert received["start_kwargs"]["start_timestamp_millis"] == 1000
    assert received["end_kwargs"]["end_timestamp_millis"] == 1000
    assert received["end_kwargs"]["result"] == metadata.InstanceRunResult.SUCCESS

    job_info = next(
        proposal.aspect for proposal in emitter.emitted
        if isinstance(proposal.aspect, metadata.DataJobInfoClass)
    )
    assert job_info.flowUrn == flow_urn
    assert job_info.customProperties["tracecore.dashboard_urn"] == dashboard_urn
    job_io = next(
        proposal.aspect for proposal in emitter.emitted
        if isinstance(proposal.aspect, metadata.DataJobInputOutputClass)
    )
    assert job_io.inputDatasets == input_urns
    assert job_io.outputDatasets == []


def test_emit_dashboard_operation_marks_non_success_as_failure(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    received: dict[str, Any] = {}
    monkeypatch.setattr(
        metadata, "make_dataflow_urn",
        lambda *_args, **_kwargs: "urn:li:dataFlow:(airflow,sales,tracecore-cluster)",
    )
    monkeypatch.setattr(
        metadata, "make_datajob_urn",
        lambda *_args, **_kwargs: (
            "urn:li:dataJob:(urn:li:dataFlow:(airflow,sales,tracecore-cluster),view)"
        ),
    )
    monkeypatch.setattr(
        metadata, "ensure_dashboard",
        lambda *_args, **_kwargs: "urn:li:dashboard:(superset,sales_application)",
    )
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)
    monkeypatch.setattr(metadata, "ensure_environment_property", lambda *_: None)

    class FakeProcessInstance:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def emit_process_start(self, **kwargs: Any) -> None:
            pass

        def emit_process_end(self, **kwargs: Any) -> None:
            received.update(kwargs)

    monkeypatch.setattr(metadata, "DataProcessInstance", FakeProcessInstance)
    metadata.emit_dashboard_operation(
        emitter=emitter,
        flow_name="sales",
        dashboard_id="sales_application",
        task_id="view",
        run_id="operation-124",
        execution_ts=2000,
        status="FAILED",
        inputs=[],
        outputs_metadata=[],
        config=datahub_config,
    )
    assert received["result"] == metadata.InstanceRunResult.FAILURE


def test_emit_dashboard_operation_rejects_invalid_output_metadata(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    monkeypatch.setattr(
        metadata, "make_dataflow_urn",
        lambda *_args, **_kwargs: "urn:li:dataFlow:(airflow,sales,tracecore-cluster)",
    )
    monkeypatch.setattr(
        metadata, "make_dashboard_urn",
        lambda *_args, **_kwargs: "urn:li:dashboard:(superset,sales_application)",
    )
    monkeypatch.setattr(metadata, "ensure_entity_active", lambda *_: None)
    monkeypatch.setattr(metadata, "ensure_environment_property", lambda *_: None)

    with pytest.raises(TypeError, match="each outputs_metadata item must be a dict"):
        metadata.emit_dashboard_operation(
            emitter=emitter,
            flow_name="sales",
            dashboard_id="sales_application",
            task_id="export",
            run_id="operation-125",
            execution_ts=2000,
            inputs=[],
            outputs_metadata=[None],
            config=datahub_config,
        )


def test_dashboard_output_lineage_emits_dataset_and_upstream_lineage(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
) -> None:
    emitter = FakeEmitter()
    output_urn = "urn:li:dataset:(urn:li:dataPlatform:s3,sales.export,PROD)"
    input_urn = "urn:li:dataset:(urn:li:dataPlatform:s3,sales.orders,PROD)"
    received: dict[str, Any] = {}
    monkeypatch.setattr(
        metadata, "ensure_dataset", lambda *_args, **_kwargs: output_urn
    )
    monkeypatch.setattr(
        metadata, "_candidate_input_urns_for_column",
        lambda _emitter, _input_urns, column: ([input_urn], column),
    )
    monkeypatch.setattr(
        metadata, "make_schema_field_urn",
        lambda dataset, field: f"{dataset}.{field}",
    )
    monkeypatch.setattr(
        metadata, "ensure_dataset_schema",
        lambda **kwargs: received.setdefault("schemas", []).append(kwargs),
    )

    result = metadata._emit_dashboard_output_lineage(
        emitter,
        [input_urn],
        {
            "path": "s3://lake/sales/export",
            "column_lineage": {"customer_id": ["id"]},
        },
        config=datahub_config,
    )

    assert result == output_urn
    lineage = next(
        proposal.aspect for proposal in emitter.emitted
        if isinstance(proposal.aspect, metadata.UpstreamLineageClass)
    )
    assert [upstream.dataset for upstream in lineage.upstreams] == [input_urn]
    assert len(lineage.fineGrainedLineages) == 1
    assert len(received["schemas"]) == 2


@pytest.mark.parametrize(
    ("column_lineage", "message"),
    [
        ([], "output column_lineage must be a dict"),
        ({"output": "input"}, "must be a list or tuple"),
        ({1: ["input"]}, "output column names must be strings"),
        ({"output": [1]}, "input column names must be strings"),
    ],
)
def test_dashboard_output_lineage_rejects_invalid_column_lineage(
    monkeypatch: pytest.MonkeyPatch,
    datahub_config: DataHubConfig,
    column_lineage: Any,
    message: str,
) -> None:
    monkeypatch.setattr(
        metadata, "ensure_dataset",
        lambda *_args, **_kwargs: "urn:li:dataset:test-output",
    )
    with pytest.raises(TypeError, match=message):
        metadata._emit_dashboard_output_lineage(
            FakeEmitter(),
            ["urn:li:dataset:test-input"],
            {"path": "s3://lake/output", "column_lineage": column_lineage},
            config=datahub_config,
        )
