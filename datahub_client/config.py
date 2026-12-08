"""Configuration model for the DataHub client integration."""

from dataclasses import dataclass


@dataclass(frozen=True)
class DataHubConfig:
    """Hold the connection and metadata settings required by DataHub clients.

    Attributes:
        url: DataHub GMS server URL.
        token: Optional DataHub authentication token.
        dataset_platform: Platform identifier used in dataset URNs.
        environment: TraceCore environment used in dataset URNs and metadata.
        dataflow_cluster: Cluster identifier used in dataflow URNs.
        dataflow_orchestrator: Orchestrator identifier used in dataflow URNs.
        dataflow_id: Dataflow identifier used in dataflow URNs.
        dashboard_platform: Platform identifier used in dashboard URNs.
    """

    url: str
    token: str | None
    dataset_platform: str
    environment: str
    dataflow_cluster: str
    dataflow_orchestrator: str
    dataflow_id: str
    dashboard_platform: str