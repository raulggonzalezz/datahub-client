"""DataHub metadata emission and graph access."""

import json
import logging
from typing import List, Optional

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    DomainPropertiesClass,
    DomainsClass,
)

from datahub_client.config import DataHubConfig
from datahub_client.urn_builder import make_domain_urn


logger = logging.getLogger("datahub_emitter")
logging.basicConfig(level=logging.INFO)


class DatahubEmitter:
    """Emit metadata proposals and read aspects from DataHub."""

    def __init__(
        self,
        config: DataHubConfig,
        trace: bool = True,
        trace_file: str | None = None,
    ) -> None:
        """Initialize the REST emitter and graph client.

        Args:
            config: Explicit DataHub connection and metadata configuration.
            trace: Whether emitted metadata proposals are logged.
            trace_file: Optional path where emitted proposals are appended.
        """
        self.config = config
        self.gms_url = config.url
        self.token = config.token

        self.trace = trace
        self.trace_file = trace_file

        self.emitter = DatahubRestEmitter(
            gms_server=self.gms_url,
            token=self.token,
        )

        graph_config = DatahubClientConfig(
            server=self.gms_url,
            token=self.token,
        )

        self.graph = DataHubGraph(graph_config)

    # ---------------------------------------------------------
    # TRACE UTILS
    # ---------------------------------------------------------

    def _trace_mcp(self, mcp) -> None:
        """Log a metadata proposal and optionally append it to a file."""
        if not self.trace:
            return

        try:
            aspect_name = mcp.aspect.__class__.__name__
            urn = mcp.entityUrn
            payload = mcp.aspect.to_obj()

            trace = {
                "entity": urn,
                "aspect": aspect_name,
                "payload": payload,
            }

            text = json.dumps(trace, indent=2)

            logger.info("\nDATAHUB MCP EMITTED\n%s\n", text)

            if self.trace_file:
                with open(self.trace_file, "a", encoding="utf-8") as file:
                    file.write(text)
                    file.write("\n\n")

        except Exception as exc:
            logger.warning("Trace MCP failed: %s", exc)

    # ---------------------------------------------------------
    # Emit
    # ---------------------------------------------------------

    def emit(self, mcp, callback=None) -> None:
        """Emit one metadata proposal.

        Args:
            mcp: DataHub metadata change proposal.
            callback: Optional callback receiving ``None`` on success or
                the raised exception on failure.

        Raises:
            Exception: Re-raises failures reported by the REST emitter.
        """
        try:
            self._trace_mcp(mcp)
            self.emitter.emit(mcp)

            if callback:
                callback(None)

        except Exception as exc:
            logger.error("DATAHUB EMIT ERROR: %s", exc)

            if callback:
                callback(exc)

            raise

    # ---------------------------------------------------------
    # get_aspect
    # ---------------------------------------------------------

    def get_aspect(self, entity_urn: str, aspect_type):
        """Retrieve an aspect, returning ``None`` when the lookup fails."""
        try:
            return self.graph.get_aspect(entity_urn, aspect_type)

        except Exception as exc:
            logger.warning(
                "DataHub get_aspect failed for %s %s: %s",
                entity_urn,
                getattr(aspect_type, "__name__", aspect_type),
                exc,
            )
            return None

    def get_domain(self, entity_urn: str) -> Optional[List[str]]:
        """Return the domain URNs assigned to an entity, if any."""
        existing_domains = self.get_aspect(entity_urn, DomainsClass)

        if existing_domains and existing_domains.domains:
            return existing_domains.domains

        return None

    def set_domain(self, entity_urn: str, domain_name: str) -> None:
        """Assign a domain to an entity, creating the domain if necessary."""
        domain_urn = make_domain_urn(domain_name)

        if self.get_aspect(domain_urn, DomainPropertiesClass) is None:
            domain_properties = DomainPropertiesClass(
                name=domain_name,
                description=f"Dominio {domain_name} creado automaticamente",
            )
            mcp_domain = MetadataChangeProposalWrapper(
                entityType="domain",
                changeType=ChangeTypeClass.UPSERT,
                entityUrn=domain_urn,
                aspectName="domainProperties",
                aspect=domain_properties,
            )
            self.emit(mcp_domain)

        entity_type = entity_urn.split(":")[2]
        domains_aspect = DomainsClass(domains=[domain_urn])

        mcp_entity = MetadataChangeProposalWrapper(
            entityType=entity_type,
            changeType=ChangeTypeClass.UPSERT,
            entityUrn=entity_urn,
            aspectName="domains",
            aspect=domains_aspect,
        )

        self.emit(mcp_entity)
