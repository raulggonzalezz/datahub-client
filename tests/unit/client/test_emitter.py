"""Unit tests for the DataHub emitter."""

import json
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from datahub_client import emitter as emitter_module
from datahub_client.config import DataHubConfig
from datahub_client.emitter import DatahubEmitter


@pytest.fixture
def datahub_config():
    return DataHubConfig(
        url="http://datahub.test:8080",
        token="test-token",
        dataset_platform="hive",
        environment="DEV",
        dataflow_cluster="tracecore-cluster",
        dataflow_orchestrator="airflow",
        dataflow_id="tracecore",
        dashboard_platform="superset",
    )


@pytest.fixture
def emitter_dependencies(monkeypatch):
    rest_emitter = Mock()
    graph = Mock()
    graph_config = Mock()

    rest_emitter_class = Mock(return_value=rest_emitter)
    graph_class = Mock(return_value=graph)
    graph_config_class = Mock(return_value=graph_config)

    monkeypatch.setattr(
        "datahub_client.emitter.DatahubRestEmitter",
        rest_emitter_class,
    )
    monkeypatch.setattr(
        "datahub_client.emitter.DataHubGraph",
        graph_class,
    )
    monkeypatch.setattr(
        "datahub_client.emitter.DatahubClientConfig",
        graph_config_class,
    )

    return {
        "rest_emitter": rest_emitter,
        "graph": graph,
        "graph_config": graph_config,
        "rest_emitter_class": rest_emitter_class,
        "graph_class": graph_class,
        "graph_config_class": graph_config_class,
    }


def test_init_uses_explicit_configuration(datahub_config, emitter_dependencies):
    emitter = DatahubEmitter(config=datahub_config)

    emitter_dependencies["rest_emitter_class"].assert_called_once_with(
        gms_server="http://datahub.test:8080",
        token="test-token",
    )
    emitter_dependencies["graph_config_class"].assert_called_once_with(
        server="http://datahub.test:8080",
        token="test-token",
    )
    emitter_dependencies["graph_class"].assert_called_once_with(
        emitter_dependencies["graph_config"],
    )
    assert emitter.config is datahub_config
    assert emitter.emitter is emitter_dependencies["rest_emitter"]
    assert emitter.graph is emitter_dependencies["graph"]


def test_emit_sends_proposal_and_calls_success_callback(
    datahub_config,
    emitter_dependencies,
):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    proposal = object()
    callback = Mock()

    emitter.emit(proposal, callback=callback)

    emitter_dependencies["rest_emitter"].emit.assert_called_once_with(proposal)
    callback.assert_called_once_with(None)


def test_emit_calls_error_callback_and_reraises(
    datahub_config,
    emitter_dependencies,
):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    proposal = object()
    error = RuntimeError("DataHub unavailable")
    callback = Mock()
    emitter_dependencies["rest_emitter"].emit.side_effect = error

    with pytest.raises(RuntimeError, match="DataHub unavailable"):
        emitter.emit(proposal, callback=callback)

    callback.assert_called_once_with(error)


def test_trace_mcp_appends_json_to_file(
    datahub_config,
    emitter_dependencies,
    tmp_path,
):
    emitter = DatahubEmitter(
        config=datahub_config,
        trace=True,
        trace_file=str(tmp_path / "emitted.jsonl"),
    )
    proposal = SimpleNamespace(
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:hive,orders,DEV)",
        aspect=SimpleNamespace(to_obj=Mock(return_value={"name": "orders"})),
    )

    emitter._trace_mcp(proposal)

    content = (tmp_path / "emitted.jsonl").read_text(encoding="utf-8")
    logged_record = json.loads(content.strip())
    assert logged_record == {
        "entity": proposal.entityUrn,
        "aspect": "SimpleNamespace",
        "payload": {"name": "orders"},
    }


def test_get_aspect_returns_graph_result(datahub_config, emitter_dependencies):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    aspect = object()
    emitter_dependencies["graph"].get_aspect.return_value = aspect

    result = emitter.get_aspect("urn:li:dataset:test", object)

    assert result is aspect
    emitter_dependencies["graph"].get_aspect.assert_called_once_with(
        "urn:li:dataset:test",
        object,
    )


def test_get_aspect_returns_none_when_graph_lookup_fails(
    datahub_config,
    emitter_dependencies,
):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    emitter_dependencies["graph"].get_aspect.side_effect = RuntimeError(
        "Graph unavailable"
    )

    assert emitter.get_aspect("urn:li:dataset:test", object) is None


def test_get_domain_returns_domain_urns(datahub_config, emitter_dependencies):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    domains = SimpleNamespace(domains=["urn:li:domain:finance"])
    emitter.get_aspect = Mock(return_value=domains)

    assert emitter.get_domain("urn:li:dataset:test") == [
        "urn:li:domain:finance"
    ]
    emitter.get_aspect.assert_called_once_with(
        "urn:li:dataset:test",
        emitter_module.DomainsClass,
    )


def test_get_domain_returns_none_when_no_domains(datahub_config, emitter_dependencies):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    emitter.get_aspect = Mock(return_value=None)

    assert emitter.get_domain("urn:li:dataset:test") is None


def test_set_domain_creates_domain_and_assigns_it(
    datahub_config,
    emitter_dependencies,
    monkeypatch,
):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    monkeypatch.setattr(
        "datahub_client.emitter.make_domain_urn",
        Mock(return_value="urn:li:domain:finance"),
    )
    emitter.get_aspect = Mock(return_value=None)
    emitter.emit = Mock()

    emitter.set_domain(
        "urn:li:dataset:(urn:li:dataPlatform:hive,orders,DEV)",
        "finance",
    )

    assert emitter.get_aspect.call_args_list == [
        call("urn:li:domain:finance", emitter_module.DomainPropertiesClass),
    ]
    assert emitter.emit.call_count == 2
    assert emitter.emit.call_args_list[0].args[0].entityUrn == (
        "urn:li:domain:finance"
    )
    assert emitter.emit.call_args_list[1].args[0].entityUrn == (
        "urn:li:dataset:(urn:li:dataPlatform:hive,orders,DEV)"
    )


def test_set_domain_reuses_existing_domain(datahub_config, emitter_dependencies, monkeypatch):
    emitter = DatahubEmitter(config=datahub_config, trace=False)
    monkeypatch.setattr(
        "datahub_client.emitter.make_domain_urn",
        Mock(return_value="urn:li:domain:finance"),
    )
    emitter.get_aspect = Mock(return_value=object())
    emitter.emit = Mock()

    emitter.set_domain(
        "urn:li:dataset:(urn:li:dataPlatform:hive,orders,DEV)",
        "finance",
    )

    emitter.get_aspect.assert_called_once_with(
        "urn:li:domain:finance",
        emitter_module.DomainPropertiesClass,
    )
    emitter.emit.assert_called_once()
