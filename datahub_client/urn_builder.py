"""Build DataHub entity URNs using explicit configuration."""

from datahub_client.config import DataHubConfig


# ==========================================================
# Helpers
# ==========================================================


def _clean(value: str) -> str:
    if not value:
        return value

    val = value.strip().replace("s3a://", "").replace("s3://", "")

    if val.endswith("/"):
        val = val[:-1]

    return val.replace("/", ".").replace(" ", "-")


# ==========================================================
# Data Platform URNs
# ==========================================================


def get_dataset_platform_urn(*, config: DataHubConfig) -> str:
    """Build the URN identifying the configured dataset platform.

    Args:
        config: DataHub configuration containing the dataset platform.

    Returns:
        The DataHub data platform URN.
    """
    return f"urn:li:dataPlatform:{config.dataset_platform}"


# ==========================================================
# Core Entities
# ==========================================================


def make_dataset_urn(name: str, *, config: DataHubConfig) -> str:
    """Build a dataset URN for the configured platform and environment.

    Args:
        name: Dataset name or storage path.
        config: DataHub configuration containing the dataset platform
            and environment.

    Returns:
        The DataHub dataset URN.
    """
    name = _clean(name)

    return (
        f"urn:li:dataset:("
        f"urn:li:dataPlatform:{config.dataset_platform},"
        f"{name},"
        f"{config.environment})"
    )


def make_schema_field_urn(dataset_urn: str, column: str) -> str:
    """Build a schema field URN used by DataHub column lineage.

    Args:
        dataset_urn: URN of the parent dataset.
        column: Field or column name.

    Returns:
        The DataHub schema field URN.
    """
    column = _clean(column)

    return f"urn:li:schemaField:({dataset_urn},{column})"


def make_dataflow_urn(
    flow_name: str | None = None,
    *,
    config: DataHubConfig,
) -> str:
    """Build a DataFlow URN using the configured orchestrator and cluster.

    Args:
        flow_name: Optional flow name. The configured default is used when
            omitted or empty.
        config: DataHub configuration containing the orchestrator,
            cluster and default flow identifier.

    Returns:
        The DataHub DataFlow URN.
    """
    flow = _clean(flow_name) if flow_name else _clean(config.dataflow_id)

    return (
        f"urn:li:dataFlow:("
        f"{config.dataflow_orchestrator},"
        f"{flow},"
        f"{config.dataflow_cluster})"
    )


def make_datajob_urn(
    job_name: str,
    flow_name: str | None = None,
    *,
    config: DataHubConfig,
) -> str:
    """Build a DataJob URN within the configured DataFlow.

    Args:
        job_name: Name of the DataJob.
        flow_name: Optional name of the parent DataFlow.
        config: DataHub configuration used to build the parent DataFlow.

    Returns:
        The DataHub DataJob URN.
    """
    job_name = _clean(job_name)
    dataflow_urn = make_dataflow_urn(flow_name, config=config)

    return f"urn:li:dataJob:({dataflow_urn},{job_name})"


# ==========================================================
# New Governance Entities
# ==========================================================


def make_dashboard_urn(dashboard_id: str, *, config: DataHubConfig) -> str:
    """Build a dashboard URN for the configured dashboard platform.

    Args:
        dashboard_id: Identifier of the dashboard.
        config: DataHub configuration containing the dashboard platform.

    Returns:
        The DataHub dashboard URN.
    """
    platform = _clean(config.dashboard_platform)
    dashboard_id = _clean(dashboard_id)

    return f"urn:li:dashboard:({platform},{dashboard_id})"


def make_container_urn(container_id: str) -> str:
    """Build a container URN.

    Args:
        container_id: Identifier of the container.

    Returns:
        The DataHub container URN.
    """
    container_id = _clean(container_id)

    return f"urn:li:container:{container_id}"


# ==========================================================
# Supporting Entities
# ==========================================================


def make_tag_urn(tag: str) -> str:
    """Build a tag URN."""
    return f"urn:li:tag:{_clean(tag)}"


def make_glossary_term_urn(term: str) -> str:
    """Build a glossary term URN."""
    return f"urn:li:glossaryTerm:{_clean(term)}"


def make_domain_urn(domain: str) -> str:
    """Build a domain URN."""
    return f"urn:li:domain:{_clean(domain)}"


def make_user_urn(username: str) -> str:
    """Build a corporate user URN."""
    return f"urn:li:corpuser:{_clean(username)}"


def make_chart_urn(chart_id: str, *, config: DataHubConfig) -> str:
    """Build a chart URN for the configured dashboard platform.

    Args:
        chart_id: Identifier of the chart.
        config: DataHub configuration containing the dashboard platform.

    Returns:
        The DataHub chart URN.
    """
    platform = _clean(config.dashboard_platform)
    chart_id = _clean(chart_id)

    return f"urn:li:chart:({platform},{chart_id})"


def make_assertion_urn(dataset: str, rule_name: str) -> str:
    """Build a deterministic Assertion URN.

    The same dataset and rule name always produce the same URN, allowing
    multiple Assertion Runs to be attached to a single Assertion.

    Args:
        dataset: Dataset identifier.
        rule_name: Name of the assertion rule.

    Returns:
        The deterministic DataHub Assertion URN.
    """
    dataset = _clean(dataset)
    rule_name = _clean(rule_name)

    assertion_id = (
        f"{dataset}__{rule_name}"
        .replace(" ", "_")
        .replace("/", "_")
        .replace(":", "_")
        .replace(".", "_")
    )

    return f"urn:li:assertion:{assertion_id}"