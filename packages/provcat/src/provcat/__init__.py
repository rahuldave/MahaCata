"""provcat: resolve, read and write catalog URIs, with a local cache."""

from .cache import Cache, LocalCache
from .catalog import Catalog, Snapshot
from .node_cache import NodeBlobCache, assert_distinct_inodes, project_readonly, project_writable
from .config import ConfigSource, EmptyConfig, EtcdConfig, YamlConfig, open_config
from .discover import ManifestDiscovery, discover_manifest_folders, discover_manifest_folders_detailed
from .errors import ConfigError, NotFound, OfflineMiss, ProvcatError, ResolveError, StoreError, UriError
from .hooks import AccessDenied, Context, Hooks, Request
from .mcp import (
    AGENT_MCP_HOSTING_MODES,
    MCP_API_VERSION,
    MCP_KINDS,
    MCP_TRANSPORTS,
    AgentMcpBoundContext,
    AgentMcpHosting,
    AgentMcpSignature,
    AgentMcpTarget,
    McpAuthConfig,
    McpManifest,
    McpPolicyConfig,
    list_mcps,
    parse_mcp_manifest,
    read_mcp,
    validate_mcp_uri,
    write_mcp,
)
from .resolver import Resolution, Resolver, TemplateResolver
from .stores import DRIVERS, CommitInfo, Entry, Store, register_driver
from .uri import Selector, Uri, parse

__all__ = [
    "AGENT_MCP_HOSTING_MODES",
    "AccessDenied",
    "AgentMcpBoundContext",
    "AgentMcpHosting",
    "AgentMcpSignature",
    "AgentMcpTarget",
    "Cache",
    "Catalog",
    "CommitInfo",
    "ConfigError",
    "ConfigSource",
    "Context",
    "DRIVERS",
    "EmptyConfig",
    "Entry",
    "EtcdConfig",
    "Hooks",
    "LocalCache",
    "MCP_API_VERSION",
    "MCP_KINDS",
    "MCP_TRANSPORTS",
    "ManifestDiscovery",
    "McpAuthConfig",
    "McpManifest",
    "McpPolicyConfig",
    "NodeBlobCache",
    "NotFound",
    "OfflineMiss",
    "ProvcatError",
    "Request",
    "Resolution",
    "ResolveError",
    "Resolver",
    "Selector",
    "Snapshot",
    "Store",
    "StoreError",
    "TemplateResolver",
    "Uri",
    "UriError",
    "YamlConfig",
    "assert_distinct_inodes",
    "discover_manifest_folders",
    "discover_manifest_folders_detailed",
    "list_mcps",
    "open_config",
    "parse",
    "parse_mcp_manifest",
    "project_readonly",
    "project_writable",
    "read_mcp",
    "register_driver",
    "validate_mcp_uri",
    "write_mcp",
]
