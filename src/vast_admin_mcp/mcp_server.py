"""MCP server tools for vast-admin-mcp."""

import asyncio
import functools
import inspect
import json
import logging
import os
import types
from typing import Optional, List, Dict, Any
from urllib.parse import quote

from fastmcp import FastMCP
from mcp.types import TextContent
from fastmcp.tools import ToolResult

# Try to import starlette for health check endpoint
try:
    from starlette.responses import FileResponse, JSONResponse
    STARLETTE_AVAILABLE = True
except ImportError:
    STARLETTE_AVAILABLE = False


def _install_threadpool_tool_offload(mcp: FastMCP) -> None:
    """Wrap ``mcp.tool`` so blocking synchronous VMS tool handlers run in worker threads.

    Tool handlers in ``mcp_server.py`` (static, dynamic, merged, and write tools) perform
    synchronous HTTP calls via ``vastpy`` / ``requests``. Running them directly on uvicorn's
    asyncio event loop serializes concurrent tool calls and starves ``GET /health`` liveness
    probes. Offloading each tool invocation via ``asyncio.to_thread`` keeps the event loop
    responsive while preserving ``contextvars`` (e.g. FastMCP's per-request HTTP headers)
    and exact tool signatures for FastMCP schema generation.
    """
    orig_tool = mcp.tool

    def _wrap_func(fn):
        if inspect.iscoroutinefunction(fn):
            @functools.wraps(fn)
            async def _offloaded(*args, **kwargs):
                return await asyncio.to_thread(lambda: asyncio.run(fn(*args, **kwargs)))
        else:
            @functools.wraps(fn)
            async def _offloaded(*args, **kwargs):
                return await asyncio.to_thread(fn, *args, **kwargs)
        _offloaded.__signature__ = inspect.signature(fn)
        return _offloaded

    def _offloaded_tool(*d_args, **d_kwargs):
        if len(d_args) == 1 and callable(d_args[0]) and not d_kwargs:
            return orig_tool(_wrap_func(d_args[0]))
        inner = orig_tool(*d_args, **d_kwargs)
        return lambda fn: inner(_wrap_func(fn))

    mcp.tool = _offloaded_tool  # type: ignore[method-assign]


def _make_result(data: Any) -> ToolResult:
    """Wrap tool output in a ToolResult with text-only content (no structuredContent).
    
    This prevents FastMCP from emitting duplicate output (compact JSON text +
    structured JSON) in the MCP response, which causes VS Code and other MCP
    clients to display the same data twice.
    """
    text = json.dumps(data, default=str) if not isinstance(data, str) else data
    return ToolResult(content=[TextContent(type="text", text=text)])


def _run_write(dry_run: bool, func, *args, **kwargs) -> Any:
    """Run a write function; with dry_run, nothing is sent and the recorded requests are returned."""
    from .write_control import dry_run as dry_run_scope, dry_run_result
    with dry_run_scope(bool(dry_run)) as recorded:
        result = func(*args, **kwargs)
    return dry_run_result(recorded) if recorded is not None else result

from .functions import (
    list_clusters, list_performance, list_performance_graph, list_monitors, list_dynamic, list_view_instances, list_fields, describe_tool, query_users,
    list_dataflow
)
from .config import TEMPLATE_MODIFICATIONS_FILE, get_default_template_path, DATAFLOW_DEFAULT_TOP_N_DIAGRAM, GRAPH_TEMP_DIR
from .template_parser import TemplateParser


GRAPH_ROUTE_PREFIX = "/graphs"


def _format_http_host(host: str) -> str:
    """Return a client-usable host for generated URLs."""
    if host in ("0.0.0.0", "::", ""):
        return "127.0.0.1"
    if ":" in host and not host.startswith("["):
        return f"[{host}]"
    return host


def _build_graph_http_url(filename: str, host: str, port: int, ssl_enabled: bool = False) -> str:
    """Build the URL clients should use to fetch a generated graph."""
    public_base_url = os.environ.get("VAST_ADMIN_MCP_PUBLIC_BASE_URL", "").rstrip("/")
    graph_path = f"{GRAPH_ROUTE_PREFIX}/{quote(filename)}"
    if public_base_url:
        return f"{public_base_url}{graph_path}"

    scheme = "https" if ssl_enabled else "http"
    return f"{scheme}://{_format_http_host(host)}:{port}{graph_path}"


def _add_http_graph_link(graph_data: Dict[str, Any], host: str, port: int, ssl_enabled: bool = False) -> Dict[str, Any]:
    """Replace file:// graph URI with an HTTP URL for non-stdio clients."""
    file_path = graph_data.get("file_path")
    if not file_path:
        return graph_data

    filename = os.path.basename(file_path)
    if not filename:
        return graph_data

    result = dict(graph_data)
    original_uri = result.get("resource_uri")
    if original_uri:
        result["local_resource_uri"] = original_uri
    result["resource_uri"] = _build_graph_http_url(filename, host, port, ssl_enabled=ssl_enabled)
    result["display_note"] = "Please display the graph image using the resource_uri HTTP URL. The graph visualizes performance metrics over time."
    return result


def _resolve_graph_file_path(filename: str) -> Optional[str]:
    """Resolve a generated graph filename without allowing directory traversal."""
    safe_filename = os.path.basename(filename)
    if filename != safe_filename:
        return None

    graph_dir = os.path.abspath(GRAPH_TEMP_DIR)
    graph_path = os.path.abspath(os.path.join(graph_dir, safe_filename))
    if not graph_path.startswith(graph_dir + os.sep) or not os.path.isfile(graph_path):
        return None
    return graph_path

# Import create functions (only used when read_write=True)
if True:  # Always import, but only register when read_write=True
    try:
        from .create_functions import (
            create_view, create_view_from_template, create_snapshot, create_clone, create_quota,
            create_support_bundle, create_tenant, modify_tenant, create_vippool, create_user, create_viewpolicy,
            create_s3_key, create_group,
        )
        from .dataengine_functions import enable_dataengine
        CREATE_FUNCTIONS_AVAILABLE = True
    except ImportError as e:
        logging.warning(f"Create functions not available: {e}")
        CREATE_FUNCTIONS_AVAILABLE = False
        create_view = None
        create_view_from_template = None
        create_snapshot = None
        create_clone = None
        create_quota = None
        create_support_bundle = None
        create_tenant = None
        modify_tenant = None
        create_vippool = None
        create_user = None
        create_viewpolicy = None
        create_s3_key = None
        create_group = None
        enable_dataengine = None

try:
    from .delete_functions import delete_dynamic
    DELETE_FUNCTIONS_AVAILABLE = True
except ImportError as e:
    logging.warning(f"Delete functions not available: {e}")
    DELETE_FUNCTIONS_AVAILABLE = False
    delete_dynamic = None


def create_auth_provider(auth_config: Optional[Dict[str, Any]] = None):
    """Create authentication provider based on config.
    
    Args:
        auth_config: Authentication configuration dict with 'type' and provider-specific settings
        
    Returns:
        Authentication provider instance or None
    """
    if not auth_config:
        return None
    
    auth_type = auth_config.get("type")
    
    if not auth_type or auth_type == "none":
        return None
    
    if auth_type == "bearer":
        # Bearer token auth is handled via middleware, not FastMCP's auth system
        # Return None here - middleware will be set up in create_mcp_server()
        logging.info("Bearer token auth configured (will use middleware)")
        return None
    
    if auth_type == "oauth":
        provider = auth_config.get("provider")
        client_id = auth_config.get("client_id")
        client_secret = auth_config.get("client_secret")
        base_url = auth_config.get("base_url")
        
        if provider == "github":
            try:
                from fastmcp.server.auth.providers.github import GitHubProvider
                logging.info("HTTP authentication enabled (GitHub OAuth)")
                return GitHubProvider(
                    client_id=client_id,
                    client_secret=client_secret,
                    base_url=base_url
                )
            except ImportError:
                logging.warning("GitHubProvider not available")
        elif provider == "google":
            try:
                from fastmcp.server.auth.providers.google import GoogleProvider
                logging.info("HTTP authentication enabled (Google OAuth)")
                return GoogleProvider(
                    client_id=client_id,
                    client_secret=client_secret,
                    base_url=base_url
                )
            except ImportError:
                logging.warning("GoogleProvider not available")
        elif provider == "generic":
            oidc_issuer = auth_config.get("oidc_issuer")
            
            if oidc_issuer:
                try:
                    from fastmcp.server.auth import OIDCProxy
                    logging.info(f"HTTP authentication enabled (OIDC: {oidc_issuer})")
                    return OIDCProxy(
                        issuer_url=oidc_issuer,
                        client_id=client_id,
                        client_secret=client_secret,
                        base_url=base_url
                    )
                except ImportError:
                    logging.warning("OIDCProxy not available")
            else:
                try:
                    from fastmcp.server.auth import OAuthProxy
                    from fastmcp.server.auth.providers.jwt import JWTVerifier
                    
                    token_verifier = JWTVerifier(
                        jwks_uri=auth_config.get("jwks_url"),
                        issuer=auth_config.get("issuer"),
                        audience=auth_config.get("audience")
                    )
                    
                    logging.info("HTTP authentication enabled (Generic OAuth)")
                    return OAuthProxy(
                        upstream_authorization_endpoint=auth_config.get("authorization_url"),
                        upstream_token_endpoint=auth_config.get("token_url"),
                        upstream_client_id=client_id,
                        upstream_client_secret=client_secret,
                        token_verifier=token_verifier,
                        base_url=base_url
                    )
                except ImportError:
                    logging.warning("OAuthProxy not available")
    
    return None


def start_mcp(
    read_write: bool = False,
    transport: str = "stdio",
    host: str = "127.0.0.1",
    port: int = 8000,
    path: str = "/mcp/",
    auth_config: Optional[Dict[str, Any]] = None,
    disable_graph_auth: bool = False,
    ssl_certfile: Optional[str] = None,
    ssl_keyfile: Optional[str] = None
):
    """Start the MCP server with configurable transport and authentication.
    
    Args:
        read_write: Enable read-write mode (register create/delete tools)
        transport: Transport protocol - 'stdio' or 'http'
        host: Bind address for HTTP transport (default: 127.0.0.1)
        port: Port for HTTP transport (default: 8000)
        path: URL path for HTTP transport (default: /mcp/)
        auth_config: Authentication configuration dict
        disable_graph_auth: If True, generated graph PNG links bypass bearer auth
        ssl_certfile: Path to SSL certificate file for HTTPS
        ssl_keyfile: Path to SSL private key file for HTTPS
    """
    mode_str = "read-write" if read_write else "readonly"
    transport_str = f"{transport}" if transport == "stdio" else f"{transport} on {host}:{port}"
    logging.info(f"Starting MCP server in {mode_str} mode via {transport_str}...")
    
    # Set up authentication for HTTP transport
    auth = None
    bearer_token = None
    http_middleware = []
    
    if transport != "stdio" and auth_config:
        auth_type = auth_config.get("type")
        if auth_type == "bearer":
            # Use middleware for bearer token auth (doesn't set up OAuth endpoints)
            bearer_token = auth_config.get("token")
            if bearer_token:
                logging.info("HTTP authentication enabled (bearer token via middleware)")
        else:
            # Use FastMCP's auth system for OAuth-based auth
            auth = create_auth_provider(auth_config)
    
    # Create bearer token middleware if configured
    if bearer_token and STARLETTE_AVAILABLE:
        from starlette.middleware import Middleware
        from starlette.middleware.base import BaseHTTPMiddleware
        from starlette.responses import Response
        
        class BearerTokenMiddleware(BaseHTTPMiddleware):
            """Middleware to validate Bearer token in Authorization header."""
            
            def __init__(self, app, token: str, disable_graph_auth: bool = False):
                super().__init__(app)
                self.token = token
                self.disable_graph_auth = disable_graph_auth
            
            async def dispatch(self, request, call_next):
                # Skip auth for health check and, when configured, generated graph endpoints
                if request.url.path == "/health":
                    return await call_next(request)
                if self.disable_graph_auth and request.url.path.startswith(f"{GRAPH_ROUTE_PREFIX}/"):
                    return await call_next(request)
                
                # Check Authorization header
                auth_header = request.headers.get("Authorization", "")
                if auth_header.startswith("Bearer "):
                    provided_token = auth_header[7:]  # Remove "Bearer " prefix
                    if provided_token == self.token:
                        return await call_next(request)
                
                # Return 401 Unauthorized
                return Response(
                    content='{"error": "Unauthorized", "message": "Invalid or missing bearer token"}',
                    status_code=401,
                    media_type="application/json"
                )
        
        http_middleware = [
            Middleware(
                BearerTokenMiddleware,
                token=bearer_token,
                disable_graph_auth=disable_graph_auth
            )
        ]
    
    mcp = FastMCP("VAST Admin MCP Server", auth=auth)
    _install_threadpool_tool_offload(mcp)
    
    # Add health check endpoint for HTTP transport
    if transport != "stdio" and STARLETTE_AVAILABLE:
        @mcp.custom_route("/health", methods=["GET"])
        async def health_check(request):
            return JSONResponse({
                "status": "healthy",
                "service": "vast-admin-mcp",
                "mode": mode_str,
                "transport": transport
            })

        @mcp.custom_route(f"{GRAPH_ROUTE_PREFIX}/{{filename}}", methods=["GET"])
        async def graph_file(request):
            filename = request.path_params["filename"]
            graph_path = _resolve_graph_file_path(filename)
            if not graph_path:
                return JSONResponse({"error": "Graph not found"}, status_code=404)

            return FileResponse(graph_path, media_type="image/png", filename=os.path.basename(graph_path))

    @mcp.tool(name="list_clusters_vast", description="Retrieve information about VAST clusters, their status, capacity and usage. IMPORTANT: Call this tool FIRST when you need to query 'all clusters' or discover available cluster names before using other tools like list_views_vast.")
    async def list_clusters_mcp(
        clusters: str = ''
    ):
        """
        Use this tool to retrieve a list of all clusters monitored under the same VMS.
        
        IMPORTANT WORKFLOW: When a user asks to query "all clusters" or "all available clusters", 
        you MUST call this tool FIRST to discover the list of available cluster names, then use 
        those cluster names (comma-separated) as the 'cluster' argument in other tools like 
        list_views_vast, list_tenants_vast, etc.

        Args:
            clusters (str): Comma-separated list of non-default cluster names, same credentials as the default credentials will be used. Defaults to None, will use the clusters from config.

        Returns:
            A list of clusters. Each item includes status, version, GUI-aligned capacity
            (Usable/Logical Used, Pending Deletion, Free, Capacity totals, DRR), IOPS, and Throughput.
            The 'Cluster' field is the cluster name to use in other tools.
        """
        try:
            clusters_result = list_clusters(
                clusters=clusters if clusters else None
            )
            return _make_result(clusters_result)
        except Exception as e:
            logging.error(f"Error listing clusters: {e}")
            raise

    @mcp.tool(name="list_performance_vast", description="Retrieve performance metrics for VAST cluster objects (cluster, cnode, host, user, vippool, view, tenant)")
    async def list_performance_mcp(
        object_name: str,
        cluster: str,
        timeframe: Optional[str] = '5m',
        instances: str = ''
    ):
        """
        Use this tool to retrieve performance metrics for VAST cluster objects using the ad_hoc_query API.

        CRITICAL: The object_name parameter must be the OBJECT TYPE only (e.g., "view", "cnode", "tenant"), NOT a specific instance name.
        If you want metrics for a specific instance like "view-142", you MUST:
        1. Set object_name to the type: "view"
        2. Set instances to the specific instance in the correct format: "tenant_name:view_name" (e.g., "tenant1:view-142")

        Args:
            object_name (str): Object TYPE to get metrics for. Must be EXACTLY one of: cluster, cnode, host, user, vippool, view, tenant.
                              - For "cluster": Returns overall cluster performance metrics (instances parameter is ignored).
                              - For other types: Returns metrics for all instances unless instances parameter is specified.
                              DO NOT include instance names or identifiers here (e.g., use "view" NOT "view-142" or "view_name").
                              If you have a specific instance like "view-142", set object_name="view" and use instances parameter.
            cluster (str): Target cluster address or name (required). Use list_clusters_vast() first to discover available cluster names.
            timeframe (str): Time frame for metrics (e.g., 5m, 1h, 24h). Defaults to '5m'.
            instances (str): Comma-separated list of specific instance identifiers. 
                            - For most object types: provide instance names directly (e.g., "cnode1,cnode2").
                            - For views (which are tenant-specific): MUST use format "tenant_name:view_name" (e.g., "tenant1:myview").
                              Use view name, NOT view path. Example: "tenant1:view1,tenant2:view2".
                            - Leave empty string to get metrics for all instances of the object type.
                            - If object_name is "view" and you want specific views, instances is REQUIRED in "tenant:view_name" format.

        Returns:
            A dict where each key is the instance name which contains a list of performance metrics. Each item contains metric, IOPS 95th Percentile, IOPS Average, IOPS Max, BW 95th Percentile, BW Average, BW Max, LATENCY 95th Percentile, LATENCY Average, LATENCY Max for the different objects.
            
        Examples:
            - Get cluster performance metrics: object_name="cluster", cluster="vast3115-var", instances=""
            - Get all view metrics: object_name="view", cluster="vast3115-var", instances=""
            - Get specific view "view-142": object_name="view", cluster="vast3115-var", instances="tenant1:view-142"
            - Get all cnode metrics: object_name="cnode", cluster="vast3115-var", instances=""
            - Get specific cnodes: object_name="cnode", cluster="vast3115-var", instances="cnode1,cnode2"
            - Get tenant metrics: object_name="tenant", cluster="vast3115-var", instances=""
        """
        try:
            performance_data = list_performance(
                object_name=object_name,
                cluster=cluster,
                timeframe=timeframe or '5m',
                instances=instances or None
            )

            return _make_result(performance_data)
        except Exception as e:
            logging.error(f"Error listing performance metrics: {e}")
            raise

    @mcp.tool(name="list_dataflow_vast", description="Show dataflow analytics as tabular data: how hosts communicate with VAST components (views, VIPs, cnodes). Returns timestamp and a table of traffic flows with bandwidth and IOPS. For a visual topology diagram, use list_dataflow_diagram_vast instead.")
    async def list_dataflow_mcp(
        cluster: str,
        timeframe: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        protocol_filter: Optional[str] = None,
        sort_by: str = 'bw',
        sort_type: str = 'total',
        limit: int = 200,
        results_num: int = 100,
        filter_user: Optional[str] = None,
        filter_host: Optional[str] = None,
        filter_tenant: Optional[str] = None,
        filter_viewpath: Optional[str] = None,
        filter_vip: Optional[str] = None,
        filter_vippool: Optional[str] = None,
        filter_cnode: Optional[str] = None,
        show_vips: bool = False,
    ):
        """
        Retrieve dataflow analytics TABLE from the VAST iodata API.
        Shows how hosts, users, VIPs, views, vippools, and cnodes are connected,
        along with bandwidth (BW) and IOPS metrics for each view.

        This tool returns TABULAR DATA only (no diagram).
        For a visual Mermaid topology diagram, use list_dataflow_diagram_vast instead.

        Time filtering: Use EITHER 'timeframe' for relative windows (e.g., "10m", "1h") OR
        'start_time'/'end_time' for absolute ISO ranges. Do NOT use both.

        IMPORTANT: filter_viewpath requires the view PATH (e.g., "/data/share1", "/volumes/abc"), NOT the view name.
        View paths always start with "/". If a plain name is given without "/" it will be auto-prefixed with "/".
        Use list_views_vast() to find the correct path for a specific view if needed.

        filter_viewpath has dual behavior:
        - With wildcards (*, ?, !): Fetches all data and filters client-side. E.g., "*myshare*", "!/data*".
        - Without wildcards (plain path): Pushes the filter to the API for exact server-side matching. E.g., "/data/share1". This is more efficient for exact lookups.

        Args:
            cluster (str): Target cluster address or name (required). Use list_clusters_vast() first to discover available cluster names.
            timeframe (str): Relative time window (e.g., "5m", "10m", "1h", "24h", "7d"). Default is realtime when not provided. Mutually exclusive with start_time/end_time.
            start_time (str): Absolute start of time range in ISO 8601 format (e.g., "2025-02-16T10:00:00.000Z"). Mutually exclusive with timeframe.
            end_time (str): Absolute end of time range in ISO 8601 format (e.g., "2025-02-16T10:00:00.000Z"). Mutually exclusive with timeframe.
            protocol_filter (str): Filter by protocol. Must be one of: NFS, NFS4, S3, SMB. Leave empty for all protocols.
            sort_by (str): API sort field (default: "bw"). Common values: bw, read_bw, write_bw.
            sort_type (str): API sort type (default: "total").
            limit (int): API result limit (default: 200).
            results_num (int): API results_num (default: 100).
            filter_user (str): Wildcard filter for User column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "root" (exact match), "10.*" (starts with "10."), "*admin*" (contains "admin"), "*smith" (ends with "smith"), "!*test*" (does NOT contain "test"), "*" (any non-empty value). Returns all if not specified.
            filter_host (str): Wildcard filter for Host column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "10.0.0.1" (exact match), "10.*" (starts with "10."), "*100*" (contains "100"), "!*192*" (does NOT contain "192"), "*" (any non-empty value). Returns all if not specified.
            filter_tenant (str): Wildcard filter for Tenant column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "default" (exact match), "prod*" (starts with "prod"), "*test*" (contains "test"), "*" (any non-empty value). Returns all if not specified.
            filter_viewpath (str): Filter for View PATH — MUST be a path (starting with "/"), NOT a view name. View paths always start with "/"; if a plain name without "/" is given it is auto-prefixed. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact path and pushed to the API. Examples: "/data/share1" (exact path, API pushdown), "*logs*" (contains "logs", client-side), "/data/*" (starts with "/data/", client-side), "!*/temp*" (does NOT contain "/temp", client-side), "*" (any non-empty value). Returns all if not specified.
            filter_vip (str): Wildcard filter for VIP column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "10.0.0.1" (exact match), "10.33.*" (starts with "10.33."), "*" (any non-empty value). Returns all if not specified.
            filter_vippool (str): Wildcard filter for Vippool column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "pool1" (exact match), "*replication*" (contains "replication"), "*" (any non-empty value). Returns all if not specified.
            filter_cnode (str): Wildcard filter for Cnode column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "cnode-1" (exact match), "cnode-130*" (starts with "cnode-130"), "*" (any non-empty value). Returns all if not specified.
            show_vips (bool): If True, include VIP column in the table output. Default: False.

        Returns:
            A JSON object with the following fields:

            - timestamp (str): ISO 8601 timestamp of the data snapshot (e.g., "2026-02-12T17:29:52Z").

            - dataflow (list[dict]): A list of rows, each representing a unique traffic flow.
              Each row contains:
                - Tenant (str): Tenant name or ID.
                - View (str): The view path (e.g., "/data/share1").
                - Users (str): User name and UID (e.g., "root (0)").
                - Hosts (str): Client host IP address.
                - Vippool (str): VIP pool name.
                - Cnodes (str): CNode name handling the traffic.
                - BW (str): Human-readable bandwidth rate (e.g., "1.99 GB/s", "25.78 MB/s").
                - RD_IOPS (int): Read IOPS.
                - WR_IOPS (int): Write IOPS.
                - VIP (str): VIP address (only present when show_vips=True).
              Present this data as a markdown TABLE to the user.

        Examples:
            - Get current dataflow for cluster: cluster="vast3115-var"
            - Get dataflow for last hour: cluster="vast3115-var", timeframe="1h"
            - Get NFS traffic only: cluster="vast3115-var", protocol_filter="NFS"
            - Find hosts using a view path pattern: cluster="vast3115-var", filter_viewpath="*myshare*"
            - Get exact view path (API pushdown): cluster="vast3115-var", filter_viewpath="/data/share1"
            - Get dataflow for absolute time range: cluster="vast3115-var", start_time="2025-02-16T10:00:00.000Z", end_time="2025-02-16T12:00:00.000Z"
            - Get S3 traffic for a specific view path: cluster="vast3115-var", protocol_filter="S3", filter_viewpath="/data/bucket1"
        """
        try:
            # Smart routing for filter_viewpath: wildcards → client-side, plain path → API pushdown
            # Auto-prefix "/" for non-wildcarded values that don't start with "/"
            api_view_filter = None
            client_view_filter = None
            if filter_viewpath:
                if any(c in filter_viewpath for c in ('*', '?', '!')):
                    client_view_filter = filter_viewpath
                else:
                    if not filter_viewpath.startswith('/'):
                        filter_viewpath = '/' + filter_viewpath
                    api_view_filter = filter_viewpath

            dataflow_data = list_dataflow(
                cluster=cluster,
                view_filter=api_view_filter,
                timeframe=timeframe or None,
                start_time=start_time or None,
                end_time=end_time or None,
                protocol_filter=protocol_filter or None,
                sort_by=sort_by,
                sort_type=sort_type,
                limit=limit,
                results_num=results_num,
                filter_user=filter_user or None,
                filter_host=filter_host or None,
                filter_tenant=filter_tenant or None,
                filter_view=client_view_filter,
                filter_vip=filter_vip or None,
                filter_vippool=filter_vippool or None,
                filter_cnode=filter_cnode or None,
                show_vips=show_vips,
            )

            # Remove mermaid_diagram — use list_dataflow_diagram_vast for diagrams
            dataflow_data.pop("mermaid_diagram", None)

            return _make_result(dataflow_data)
        except Exception as e:
            logging.error(f"Error listing dataflow: {e}")
            raise

    @mcp.tool(name="list_dataflow_diagram_vast", description="Show dataflow topology as a visual Mermaid diagram: Hosts -> CNodes -> Views with bandwidth and IOPS labels. Returns a ready-to-render Mermaid diagram. For tabular data, use list_dataflow_vast instead.")
    async def list_dataflow_diagram_mcp(
        cluster: str,
        timeframe: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        protocol_filter: Optional[str] = None,
        sort_by: str = 'bw',
        sort_type: str = 'total',
        limit: int = 200,
        results_num: int = 100,
        filter_user: Optional[str] = None,
        filter_host: Optional[str] = None,
        filter_tenant: Optional[str] = None,
        filter_viewpath: Optional[str] = None,
        filter_vip: Optional[str] = None,
        filter_vippool: Optional[str] = None,
        filter_cnode: Optional[str] = None,
        top_n_diagram: int = DATAFLOW_DEFAULT_TOP_N_DIAGRAM,
    ):
        """
        Retrieve a dataflow topology DIAGRAM from the VAST iodata API as a Mermaid graph.
        Shows the visual topology: Hosts -> CNodes -> Views, with bandwidth and IOPS labels.

        This tool returns a Mermaid diagram ONLY (no table data).
        For tabular dataflow data, use list_dataflow_vast instead.

        Time filtering: Use EITHER 'timeframe' for relative windows (e.g., "10m", "1h") OR
        'start_time'/'end_time' for absolute ISO ranges. Do NOT use both.

        IMPORTANT: filter_viewpath requires the view PATH (e.g., "/data/share1", "/volumes/abc"), NOT the view name.
        View paths always start with "/". If a plain name is given without "/" it will be auto-prefixed with "/".
        Use list_views_vast() to find the correct path for a specific view if needed.

        filter_viewpath has dual behavior:
        - With wildcards (*, ?, !): Fetches all data and filters client-side. E.g., "*myshare*", "!/data*".
        - Without wildcards (plain path): Pushes the filter to the API for exact server-side matching. E.g., "/data/share1". This is more efficient for exact lookups.

        Args:
            cluster (str): Target cluster address or name (required). Use list_clusters_vast() first to discover available cluster names.
            timeframe (str): Relative time window (e.g., "5m", "10m", "1h", "24h", "7d"). Default is realtime when not provided. Mutually exclusive with start_time/end_time.
            start_time (str): Absolute start of time range in ISO 8601 format (e.g., "2025-02-16T10:00:00.000Z"). Mutually exclusive with timeframe.
            end_time (str): Absolute end of time range in ISO 8601 format (e.g., "2025-02-16T10:00:00.000Z"). Mutually exclusive with timeframe.
            protocol_filter (str): Filter by protocol. Must be one of: NFS, NFS4, S3, SMB. Leave empty for all protocols.
            sort_by (str): API sort field (default: "bw"). Common values: bw, read_bw, write_bw.
            sort_type (str): API sort type (default: "total").
            limit (int): API result limit (default: 200).
            results_num (int): API results_num (default: 100).
            filter_user (str): Wildcard filter for User column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "root" (exact match), "10.*" (starts with "10."), "*admin*" (contains "admin"), "*smith" (ends with "smith"), "!*test*" (does NOT contain "test"), "*" (any non-empty value). Returns all if not specified.
            filter_host (str): Wildcard filter for Host column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "10.0.0.1" (exact match), "10.*" (starts with "10."), "*100*" (contains "100"), "!*192*" (does NOT contain "192"), "*" (any non-empty value). Returns all if not specified.
            filter_tenant (str): Wildcard filter for Tenant column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "default" (exact match), "prod*" (starts with "prod"), "*test*" (contains "test"), "*" (any non-empty value). Returns all if not specified.
            filter_viewpath (str): Filter for View PATH — MUST be a path (starting with "/"), NOT a view name. View paths always start with "/"; if a plain name without "/" is given it is auto-prefixed. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact path and pushed to the API. Examples: "/data/share1" (exact path, API pushdown), "*logs*" (contains "logs", client-side), "/data/*" (starts with "/data/", client-side), "!*/temp*" (does NOT contain "/temp", client-side), "*" (any non-empty value). Returns all if not specified.
            filter_vip (str): Wildcard filter for VIP column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "10.0.0.1" (exact match), "10.33.*" (starts with "10.33."), "*" (any non-empty value). Returns all if not specified.
            filter_vippool (str): Wildcard filter for Vippool column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "pool1" (exact match), "*replication*" (contains "replication"), "*" (any non-empty value). Returns all if not specified.
            filter_cnode (str): Wildcard filter for Cnode column. You MUST include wildcard characters (* or ?) for pattern matching — without them the value is treated as an exact match. Examples: "cnode-1" (exact match), "cnode-130*" (starts with "cnode-130"), "*" (any non-empty value). Returns all if not specified.
            top_n_diagram (int): Maximum number of hosts and views to show in the diagram, ranked by bandwidth. When there are more hosts or views than this limit, only the top N by BW are shown and a summary node indicates how many more exist (e.g., "... and 123 more hosts"). Set to 0 for no limit. Default: 5.

        Returns:
            A JSON object with the following fields:

            - timestamp (str): ISO 8601 timestamp of the data snapshot (e.g., "2026-02-12T17:29:52Z").

            - mermaid_diagram (str): A ready-to-render Mermaid diagram string already wrapped
              in a ```mermaid fenced code block. The diagram shows the dataflow topology:
              Hosts -> CNodes -> Views, with bandwidth and IOPS labels on each node.
              When top_n_diagram is set, only the top N hosts and views (by BW) are shown,
              with summary nodes for the remainder.

              DISPLAY INSTRUCTIONS: Copy the mermaid_diagram value EXACTLY as-is into your
              response. It is already formatted as a ```mermaid fenced code block and will
              render as a visual diagram. Do NOT unwrap, modify, or regenerate it.

        Examples:
            - Get diagram for cluster: cluster="vast3115-var"
            - Get diagram for last hour: cluster="vast3115-var", timeframe="1h"
            - Get NFS topology: cluster="vast3115-var", protocol_filter="NFS"
            - Diagram for view path pattern: cluster="vast3115-var", filter_viewpath="*myshare*"
            - Diagram for exact view path (API pushdown): cluster="vast3115-var", filter_viewpath="/data/share1"
            - Show all hosts/views (no limit): cluster="vast3115-var", top_n_diagram=0
            - Show top 10 hosts/views: cluster="vast3115-var", top_n_diagram=10
        """
        try:
            # Smart routing for filter_viewpath: wildcards → client-side, plain path → API pushdown
            # Auto-prefix "/" for non-wildcarded values that don't start with "/"
            api_view_filter = None
            client_view_filter = None
            if filter_viewpath:
                if any(c in filter_viewpath for c in ('*', '?', '!')):
                    client_view_filter = filter_viewpath
                else:
                    if not filter_viewpath.startswith('/'):
                        filter_viewpath = '/' + filter_viewpath
                    api_view_filter = filter_viewpath

            dataflow_data = list_dataflow(
                cluster=cluster,
                view_filter=api_view_filter,
                timeframe=timeframe or None,
                start_time=start_time or None,
                end_time=end_time or None,
                protocol_filter=protocol_filter or None,
                sort_by=sort_by,
                sort_type=sort_type,
                limit=limit,
                results_num=results_num,
                filter_user=filter_user or None,
                filter_host=filter_host or None,
                filter_tenant=filter_tenant or None,
                filter_view=client_view_filter,
                filter_vip=filter_vip or None,
                filter_vippool=filter_vippool or None,
                filter_cnode=filter_cnode or None,
                show_vips=False,
                top_n_diagram=top_n_diagram,
            )

            mermaid_raw = dataflow_data.get("mermaid_diagram", "")

            if not mermaid_raw:
                return ToolResult(
                    content=[TextContent(type="text", text="No dataflow data found.")],
                )

            return ToolResult(
                content=[TextContent(type="text", text=f"```mermaid\n{mermaid_raw}\n```")],
            )
        except Exception as e:
            logging.error(f"Error listing dataflow diagram: {e}")
            raise

    @mcp.tool(name="list_monitors_vast", description="List all available predefined monitors for performance graphs")
    async def list_monitors_mcp(
        cluster: str,
        object_type: str = ''
    ):
        """
        List all available predefined monitors that can be used for performance graphs.
        
        Use this tool to discover available monitors before calling list_performance_graph_vast.
        Each monitor contains a prop_list that defines which metrics will be plotted.

        Args:
            cluster (str): Target cluster address or name (required). Use list_clusters_vast() first to discover available cluster names.
            object_type (str): Optional filter by object type (e.g., "cluster", "view", "cnode"). Leave empty to list all monitors.

        Returns:
            List of monitor dictionaries containing:
            - id: Monitor ID (used internally)
            - name: Monitor name (use this in list_performance_graph_vast)
            - object_type: Object type this monitor applies to
            - prop_list: List of metrics that will be plotted
            - time_frame: Default timeframe for this monitor
            - granularity: Data granularity
            
        Examples:
            - List all monitors: cluster="vast3115-var", object_type=""
            - List cluster monitors only: cluster="vast3115-var", object_type="cluster"
            - List view monitors: cluster="vast3115-var", object_type="view"
        """
        try:
            monitors = list_monitors(
                cluster=cluster,
                object_type=object_type or None
            )
            return _make_result(monitors)
        except Exception as e:
            logging.error(f"Error listing monitors: {e}")
            raise

    @mcp.tool(name="list_performance_graph_vast", description="Retrieve time-series performance metrics and optional PNG graph using a predefined monitor. Use format='json' for structured time-series points without generating a PNG, or format='png' (default) to also return an image resource URI.")
    async def list_performance_graph_mcp(
        monitor_name: str,
        cluster: str,
        timeframe: Optional[str] = None,
        instances: str = '',
        object_name: str = '',
        format: str = 'png',
        include_series: bool = True,
        max_points: int = 30,
    ):
        """
        Generate a time-series performance graph using a predefined VAST monitor.
        
        This tool creates a PNG graph showing performance metrics over time from a predefined monitor
        and returns the file path and resource URI for MCP client display. Each item in the monitor's
        prop_list becomes a separate line in the graph.
        
        CRITICAL: When this tool returns a result, you MUST display the graph image to the user.
        Use the resource_uri field to display the image. Do NOT just show the file path or URL as text.
        The resource_uri is a file:// URI that can be used to display the image in the chat interface.
        
        IMPORTANT: Use list_monitors_vast() first to discover available monitor names.

        Args:
            monitor_name (str): Name of the predefined monitor (required). Use list_monitors_vast() to see available monitors.
            cluster (str): Target cluster address or name (required). Use list_clusters_vast() first to discover available cluster names.
            timeframe (str): Optional time frame for metrics (e.g., 5m, 1h, 24h). If not provided, uses the monitor's default time_frame.
            instances (str): Comma-separated list of specific instance identifiers. 
                            - For most object types: provide instance names directly (e.g., "cnode1,cnode2").
                            - For views (which are tenant-specific): MUST use format "tenant_name:view_name" (e.g., "tenant1:myview").
                              Use view name, NOT view path. Example: "tenant1:view1,tenant2:view2".
                            - Leave empty string to get metrics for all instances.
            object_name (str): Optional object type for validation. If provided, validates that monitor's object_type matches.
            format (str): Output format: "png" (default, generates PNG image + statistics + compact series) or "json" (skips PNG generation and returns statistics + compact time-series points only).
            include_series (bool): Include downsampled timestamped series points in the response (defaults to True; always True when format="json").
            max_points (int): Maximum points per metric series when downsampling (clamped to 2..200, defaults to 30).

        Returns:
            Dictionary containing:
            - resource_uri: URI to access the graph image (file:// or http(s):// URI; present when format="png")
            - file_path: Absolute file path to the graph image (present when format="png")
            - monitor_name: The monitor name that was used
            - timeframe: The timeframe used
            - instances: List of instance names that were plotted
            - statistics: Dictionary containing performance statistics (min/avg/p95/max per metric)
            - series: Downsampled time-series points (max_points, summary.metrics[].points[{ts, value}], and per-instance series when multiple instances exist)
            
        Examples:
            - Get graph for "Cluster SMB IOPS" monitor: monitor_name="Cluster SMB IOPS", cluster="vast3115-var"
            - Get graph with custom timeframe: monitor_name="Cluster SMB IOPS", cluster="vast3115-var", timeframe="1h"
            - Get graph for specific instances: monitor_name="Cluster SMB IOPS", cluster="vast3115-var", instances="cnode1,cnode2"
        """
        try:
            graph_data = list_performance_graph(
                monitor_name=monitor_name,
                cluster=cluster,
                timeframe=timeframe,
                instances=instances or None,
                object_name=object_name or None,
                format=format or 'png',
                include_series=include_series,
                max_points=max_points,
            )
            if transport != "stdio" and graph_data.get("file_path"):
                graph_data = _add_http_graph_link(
                    graph_data,
                    host=host,
                    port=port,
                    ssl_enabled=bool(ssl_certfile and ssl_keyfile)
                )
            return _make_result(graph_data)
        except Exception as e:
            logging.error(f"Error generating performance graph: {e}")
            raise

    @mcp.tool(name="list_view_instances_vast", description="List view instances to help discover available views with tenant, name, path, protocols, and bucket information")
    async def list_view_instances_mcp(
        cluster: str,
        tenant: str = '',
        name: str = '',
        path: str = ''
    ):
        """
        List view instances to help discover available views.
        
        This tool helps LLMs discover available view instances with their paths and tenants.
        It returns a list of views with tenant, name, path, protocols, and has_bucket information.
        
        Args:
            cluster (str): Target cluster address or name (required)
            tenant (str): Filter by tenant name (optional, supports wildcards)
            name (str): Filter by view name (optional, supports wildcards like *pvc*)
            path (str): Filter by view path (optional, supports wildcards like */data/*)
        
        Returns:
            A list of dictionaries, each containing:
            - tenant: Tenant name
            - name: View name
            - path: View path
            - protocols: List of enabled protocols (e.g., ["NFS", "S3"])
            - has_bucket: Boolean indicating if S3 bucket is configured
        """
        try:
            result = list_view_instances(
                cluster=cluster,
                tenant=tenant if tenant else None,
                name=name if name else None,
                path=path if path else None
            )
            return _make_result(result)
        except Exception as e:
            logging.error(f"Error listing view instances: {e}")
            raise

    @mcp.tool(name="list_fields_vast", description="Get available fields and arguments for a command (accepts YAML names like data-protection or tool names like list_data_protection_vast)")
    async def list_fields_mcp(
        command_name: str
    ):
        """
        Get available fields and arguments for a command with metadata.
        
        This tool helps LLMs understand what fields are available for a command,
        including their types, units, and whether they're sortable or filterable.
        Also returns tool arguments (including flags like sync_stats).
        
        Args:
            command_name (str): YAML command name (e.g. "views", "data-protection")
                or MCP tool name (e.g. "list_views_vast", "list_data_protection_vast")
        
        Returns:
            Dictionary containing:
            - command: Command name
            - fields: List of field dictionaries, each containing:
              - name: Field name
              - type: Field type (string, capacity, datetime, etc.)
              - unit: Unit for numeric/capacity fields (bytes, iops, etc.)
              - sortable: Whether the field can be used for sorting
              - filterable: Whether the field can be used for filtering
              - api_field: API parameter name (if different from display name)
              - description: Field description
            - arguments: List of tool arguments (name/type/description), including
              non-output flags such as sync_stats
        """
        try:
            result = list_fields(command_name=command_name)
            return _make_result(result)
        except Exception as e:
            logging.error(f"Error listing fields: {e}")
            raise

    @mcp.tool(name="describe_tool_vast", description="Get tool schema with examples, defaults, and accepted formats for any tool")
    async def describe_tool_mcp(
        tool_name: str
    ):
        """
        Get tool schema with examples and accepted formats.
        
        This tool returns comprehensive tool description including arguments with types,
        defaults, formats, examples, common pitfalls, and return structure.
        
        Args:
            tool_name (str): Name of the tool (e.g., "list_views_vast", "list_performance_vast", "list_view_instances_vast", "create_view_vast", "create_snapshot_vast")
        
        Returns:
            Dictionary containing:
            - tool_name: Tool name
            - description: Tool description
            - arguments: List of argument dictionaries with:
              - name: Argument name
              - type: Argument type
              - required: Whether argument is required
              - default: Default value (if any)
              - description: Argument description
              - examples: Example values
              - accepted_formats: Accepted format patterns
              - aliases: List of aliases (if any)
            - return_structure: Description of return value structure
            - examples: Usage examples
            - common_pitfalls: Common mistakes and how to avoid them
        """
        try:
            result = describe_tool(tool_name=tool_name)
            return _make_result(result)
        except Exception as e:
            logging.error(f"Error describing tool: {e}")
            raise

    try:
        @mcp.tool(name="query_users_vast", description="Query user names from VAST cluster using users/names endpoint")
        async def query_users_mcp(
            cluster: str,
            tenant: str = 'default',
            prefix: str = '',
            top: Optional[int] = 20
        ):
            """
            Query user names from VAST cluster using users/names endpoint.
            
            This tool queries users matching a prefix and returns detailed user information
            including UID, GID, groups, origins, and S3 permissions.
            
            Args:
                cluster (str): Target cluster address or name (required). Use list_clusters_vast() first to discover available cluster names.
                tenant (str): Tenant name to query (required, defaults to 'default').
                prefix (str): Prefix to filter usernames (required, must be at least 1 character).
                top (Optional[int]): Maximum number of results to return (optional, defaults to 20, maximum: 50 due to API limit).
            
            Returns:
                List of user dictionaries. Each dictionary contains:
                - login_name: Login name
                - fqdn: Fully qualified domain name
                - name: Display name
                - uid: User ID
                - gid: Leading group GID
                - group: Leading group name
                - primary group: Primary group name
                - groups: Comma-separated list of group names
                - origins: Comma-separated key:value pairs of user origins
                - s3 info: Comma-separated S3 permissions and connection info (e.g., "allow create bucket", "allow delete bucket", "superuser", "s3 connectons:N")
                - access_keys: Comma-separated list of enabled S3 access keys
                - identity policies: Comma-separated list of S3 identity policy names
                
            Examples:
                - Query users with prefix "hmarko": cluster="vast3115-var", tenant="default", prefix="hmarko"
                - Query users with custom limit: cluster="vast3115-var", tenant="tenant1", prefix="admin", top=50
            """
            try:
                users_data = query_users(
                    cluster=cluster,
                    tenant=tenant or 'default',
                    prefix=prefix,
                    top=top or 20
                )
                return _make_result(users_data)
            except Exception as e:
                logging.error(f"Error querying users: {e}")
                raise
    except Exception as e:
        logging.warning(f"Could not register query_users_vast tool: {e}")

    @mcp.tool(name="whoami_vast", description="Show who the VAST credentials of this request belong to on a cluster: username, user type, tenant and roles")
    async def whoami_mcp(cluster: str):
        """
        Identify the caller on a VAST cluster. For per-user (per_request) clusters this is the owner of
        the caller's own VMS token, as VMS reports it; for stored credentials, the configured user.

        Args:
            cluster: Cluster address or name. Required.
        Returns:
            {cluster, username, user_type, tenant_id, tenant_name, roles, auth}
        """
        try:
            from .identity import whoami
            return _make_result(whoami(cluster))
        except Exception as e:
            logging.error(f"Error identifying caller: {e}")
            raise

    @mcp.tool(name="dataengine_status_vast", description="Show the DataEngine provisioning status of a tenant (in_progress, completed or an error)")
    async def dataengine_status_mcp(cluster: str, tenant: str):
        """
        DataEngine provisioning status of a tenant, as started by enable_dataengine_vast.

        Args:
            cluster: Cluster address or name. Required.
            tenant: Tenant name. Required.
        Returns:
            The status object (status, started_at, completed_at, message, parameters).
        """
        try:
            from .dataengine_functions import dataengine_status
            return _make_result(dataengine_status(cluster=cluster, tenant=tenant))
        except Exception as e:
            logging.error(f"Error reading DataEngine status: {e}")
            raise

    @mcp.tool(name="list_dataengine_kubernetes_clusters_vast", description="List the Kubernetes clusters registered for DataEngine in a tenant, with their namespaces and VRNs")
    async def list_dataengine_kubernetes_clusters_mcp(cluster: str, tenant: str):
        """
        Args:
            cluster: Cluster address or name. Required.
            tenant: Tenant name. Required.
        """
        from .dataengine_functions import list_dataengine
        return _make_result(list_dataengine('kubernetes_clusters', cluster=cluster, tenant=tenant))

    @mcp.tool(name="list_dataengine_container_registries_vast", description="List the container registries registered for DataEngine in a tenant, with the Kubernetes cluster and namespace each serves")
    async def list_dataengine_container_registries_mcp(cluster: str, tenant: str):
        """
        Args:
            cluster: Cluster address or name. Required.
            tenant: Tenant name. Required.
        """
        from .dataengine_functions import list_dataengine
        return _make_result(list_dataengine('container_registries', cluster=cluster, tenant=tenant))

    @mcp.tool(name="list_dataengine_mtls_vast", description="List the DataEngine mTLS credentials of a tenant (names and ids only; certificates and keys are never shown)")
    async def list_dataengine_mtls_mcp(cluster: str, tenant: str):
        """
        Args:
            cluster: Cluster address or name. Required.
            tenant: Tenant name. Required.
        """
        from .dataengine_functions import list_dataengine
        return _make_result(list_dataengine('mtls', cluster=cluster, tenant=tenant))

    @mcp.tool(name="list_topics_vast", description="List Event Broker (Kafka) topics for a tenant and optional broker bucket")
    async def list_topics_mcp(cluster: str, tenant: str, database_name: str = ''):
        """
        Args:
            cluster: Cluster address or name. Required.
            tenant: Tenant name. Required.
            database_name: Optional broker bucket / database name to filter by.
        """
        from .dataengine_functions import list_topics
        return _make_result(list_topics(cluster=cluster, tenant=tenant, database_name=database_name or None))
        import traceback
        logging.debug(traceback.format_exc())

    # Dynamically register tools from YAML templates
    default_template_path = get_default_template_path()
    if os.path.exists(TEMPLATE_MODIFICATIONS_FILE) or default_template_path:
        try:
            parser = TemplateParser(TEMPLATE_MODIFICATIONS_FILE, default_template_path=default_template_path)
            all_commands = parser.get_all_commands()
        except Exception as e:
            logging.warning(f"Could not load template parser from {TEMPLATE_MODIFICATIONS_FILE}: {e}")
            parser = None
        
        if parser:
            for command_name in all_commands:
                try:
                    template = parser.get_template(command_name)
                    if not template:
                        continue
                    
                    # Check if MCP tool creation is disabled for this command
                    create_mcp_tool = template.get('create_mcp_tool', True)  # Default to True if not specified
                    if not create_mcp_tool:
                        logging.debug(f"Skipping MCP tool registration for '{command_name}' (create_mcp_tool: false)")
                        continue
                    
                    # Get description
                    description = parser.get_description(command_name) or f"Retrieve {command_name} from VAST cluster"
                    
                    # Get arguments
                    args_config = parser.get_arguments(command_name)
                    
                    # Add order and top arguments for all dynamic tools
                    args_config.append({
                        'name': 'order',
                        'type': 'str',
                        'mandatory': False,
                        'description': 'Sort results by field. Format: "field_name:direction" using colon separator. IMPORTANT: Use underscores for field names (e.g., "logical_used" not "logical used"). Examples: "physical_used:desc", "logical_used:asc", "name:desc". Direction: Use a/as/asc/ascending for ascending, or d/de/desc/descending for descending. Default is asc if omitted. Multiple fields: "field1:desc,field2:asc".'
                    })
                    args_config.append({
                        'name': 'top',
                        'type': 'int',
                        'mandatory': False,
                        'description': 'Limit output to top N results'
                    })
                    
                    # Create tool name - sanitize command_name to be a valid Python identifier
                    # Replace hyphens and spaces with underscores for function names
                    sanitized_command_name = command_name.replace('-', '_').replace(' ', '_')
                    tool_name = f"list_{sanitized_command_name}_vast"
                    # Use original command_name for the actual API call
                    
                    # Build function with explicit parameters (FastMCP doesn't support **kwargs in signature)
                    # Create function code dynamically with explicit parameters
                    # Convert argument names with spaces to valid Python identifiers (underscores)
                    param_defs = []
                    param_names = []
                    arg_name_mapping = {}  # Maps Python param name to original arg name
                    
                    for arg in args_config:
                        arg_name = arg.get('name')
                        arg_type = arg.get('type', 'str')
                        arg_mandatory = arg.get('mandatory', False)
                        is_filter = arg.get('filter', False)
                        
                        # Convert spaces to underscores for Python identifier
                        python_param_name = arg_name.replace(' ', '_')
                        arg_name_mapping[python_param_name] = arg_name
                        
                        param_names.append(python_param_name)
                        
                        # For int arguments with filter:true, use str type to allow filter syntax (e.g., ">1TB")
                        # This matches the CLI behavior
                        if arg_type == 'int' and is_filter:
                            arg_type_for_sig = 'str'
                        # For list type with argument_list=true, it's represented as str (comma-separated)
                        elif arg_type == 'list' and arg.get('argument_list', False):
                            arg_type_for_sig = 'str'
                        else:
                            arg_type_for_sig = arg_type
                        
                        # Set default value based on type
                        if arg_mandatory:
                            # Required parameter - no default
                            if arg_type_for_sig == 'int':
                                param_defs.append(f"{python_param_name}: int")
                            elif arg_type_for_sig == 'bool':
                                param_defs.append(f"{python_param_name}: bool")
                            else:
                                param_defs.append(f"{python_param_name}: str")
                        else:
                            # Optional parameter with default
                            if arg_type_for_sig == 'int':
                                param_defs.append(f"{python_param_name}: int = 0")
                            elif arg_type_for_sig == 'bool':
                                param_defs.append(f"{python_param_name}: bool = False")
                            else:
                                param_defs.append(f"{python_param_name}: str = ''")
                    
                    # Build docstring
                    # The description already includes arguments if {{arguments}} was in the template
                    # So we just use it as-is, or build it if it doesn't have arguments
                    if 'Args:' in description or 'Arguments:' in description:
                        # Description already has arguments - need to append order and top descriptions
                        order_arg = [arg for arg in args_config if arg.get('name') == 'order']
                        top_arg = [arg for arg in args_config if arg.get('name') == 'top']
                        
                        order_top_lines = []
                        if order_arg:
                            order_desc = order_arg[0].get('description', '')
                            order_top_lines.append(f"        order (str) (optional): {order_desc} Defaults to empty string.")
                        if top_arg:
                            top_desc = top_arg[0].get('description', '')
                            order_top_lines.append(f"        top (int) (optional): {top_desc} Defaults to 0.")
                        
                        if 'Returns:' not in description:
                            docstring = description + "\n" + "\n".join(order_top_lines) + "\n\n        Returns:\n            A list of dictionaries containing the requested information."
                        else:
                            # Insert order/top before Returns section
                            parts = description.rsplit('Returns:', 1)
                            docstring = parts[0] + "\n".join(order_top_lines) + "\n        Returns:" + parts[1]
                    else:
                        # Description doesn't have arguments, build full docstring
                        docstring_parts = [description, "\n        Args:"]
                        for arg in args_config:
                            arg_name = arg.get('name')
                            arg_desc = arg.get('description', '')
                            arg_mandatory = arg.get('mandatory', False)
                            arg_type = arg.get('type', 'str')
                            mandatory_str = " (required)" if arg_mandatory else ""
                            docstring_parts.append(f"            {arg_name} ({arg_type}): {arg_desc}{mandatory_str}")
                        docstring_parts.append("\n        Returns:")
                        docstring_parts.append("            A list of dictionaries containing the requested information.")
                        docstring = "\n        ".join(docstring_parts)
                    
                    # Build kwargs dict construction code
                    # Use original arg names (with spaces) in kwargs, but Python param names in code
                    kwargs_build = ["    kwargs = {}"]
                    for python_param_name in param_names:
                        original_arg_name = arg_name_mapping[python_param_name]
                        arg_config = next((a for a in args_config if a.get('name') == original_arg_name), {})
                        arg_type = arg_config.get('type', 'str')
                        
                        if arg_type == 'str':
                            kwargs_build.append(f"    if {python_param_name} and {python_param_name} != '': kwargs['{original_arg_name}'] = {python_param_name}")
                        elif arg_type == 'int':
                            kwargs_build.append(f"    if {python_param_name} is not None and {python_param_name} != 0: kwargs['{original_arg_name}'] = {python_param_name}")
                        elif arg_type == 'bool':
                            kwargs_build.append(f"    if {python_param_name} is not None: kwargs['{original_arg_name}'] = {python_param_name}")
                        elif arg_type == 'list':
                            # For list type, check if it's a non-empty string (comma-separated) or non-empty list
                            # Since list type is represented as str in function signature when argument_list is true
                            kwargs_build.append(f"    if {python_param_name} and {python_param_name} != '': kwargs['{original_arg_name}'] = {python_param_name}")
                    
                    # Build debug info for MCP debugging mode
                    params_debug = []
                    for pn in param_names:
                        orig_name = arg_name_mapping.get(pn, pn)
                        arg_config = next((a for a in args_config if a.get('name') == orig_name), {})
                        params_debug.append({
                            "python_param_name": pn,
                            "original_arg_name": orig_name,
                            "type": arg_config.get('type', 'str'),
                            "mandatory": arg_config.get('mandatory', False)
                        })
                    
                    args_debug = []
                    for a in args_config:
                        args_debug.append({
                            "name": a.get('name'),
                            "type": a.get('type', 'str'),
                            "mandatory": a.get('mandatory', False),
                            "description": a.get('description', '')[:200]
                        })
                    
                    # Get fields info for debugging
                    fields_debug = []
                    for f in parser.get_fields(command_name):
                        if not f.get('hide', False):
                            # Infer field type
                            field_type = 'string'
                            if 'convert' in f:
                                field_type = 'capacity'
                            elif 'jq' in f:
                                field_type = 'string (from list)'
                            elif any(kw in f.get('name', '').lower() for kw in ['time', 'date']):
                                field_type = 'datetime'
                            
                            fields_debug.append({
                                "name": f.get('name'),
                                "field": f.get('field', ''),
                                "type": field_type
                            })
                    
                    # Serialize debug data as JSON strings (will be parsed in the function)
                    params_json_str = json.dumps(params_debug, indent=2)
                    args_json_str = json.dumps(args_debug, indent=2)
                    fields_json_str = json.dumps(fields_debug, indent=2)
                    description_json_str = json.dumps(docstring)
                    
                    # Build function code with explicit parameters
                    # Add mcp parameter for debugging (always last, always optional)
                    func_params_with_mcp = ', '.join(param_defs) + ', mcp: bool = False'
                    
                    # Use repr() to properly escape JSON strings for embedding in Python code
                    params_json_repr = repr(params_json_str)
                    args_json_repr = repr(args_json_str)
                    fields_json_repr = repr(fields_json_str)
                    description_json_repr = repr(description_json_str)
                    
                    # Build the debug_info dict construction code as separate lines to avoid f-string escaping issues
                    # Use string formatting to insert the repr values
                    debug_info_lines = [
                        '        import json',
                        '        debug_info = {',
                        f'            "tool_name": "{tool_name}",',
                        f'            "command_name": "{command_name}",',
                        f'            "description": json.loads({description_json_repr}),',
                        f'            "function_signature": "async def {tool_name}_func({func_params_with_mcp}) -> List[Dict]",',
                        f'            "parameters": json.loads({params_json_repr}),',
                        f'            "arguments_config": json.loads({args_json_repr}),',
                        f'            "fields": json.loads({fields_json_repr})',
                        '        }',
                        '        return [debug_info]'
                    ]
                    
                    # Build alias mapping code
                    alias_mapping_dict = {}  # Use dict to avoid duplicates
                    for arg in args_config:
                        arg_name = arg.get('name', '')
                        aliases = arg.get('aliases', [])
                        if aliases:
                            # Map each alias to the actual argument name
                            # Also map Python param name (with underscores) to actual name
                            python_param_name = arg_name.replace(' ', '_')
                            for alias in aliases:
                                # Map original alias
                                alias_mapping_dict[alias] = arg_name
                                # Map Python version (with underscores) if different
                                alias_python = alias.replace(' ', '_')
                                if alias_python != alias:
                                    alias_mapping_dict[alias_python] = arg_name
                            # Also map the Python param name itself if different from arg_name
                            if python_param_name != arg_name:
                                alias_mapping_dict[python_param_name] = arg_name
                    
                    # Convert to code lines
                    alias_mapping_lines = [f'        "{k}": "{v}",' for k, v in sorted(alias_mapping_dict.items())]
                    alias_mapping_code = '\n'.join(alias_mapping_lines) if alias_mapping_lines else '        # No aliases defined'
                    
                    # Escape backslashes in docstring to prevent invalid escape sequence warnings
                    # First escape backslashes, then escape braces for f-string
                    escaped_docstring = docstring.replace('\\', '\\\\').replace('{', '{{').replace('}', '}}')
                    
                    func_code = f"""async def {tool_name}_func({func_params_with_mcp}):
    \"\"\"{escaped_docstring}\"\"\"
    # Debug mode: show MCP tool structure and description
    if mcp:
{chr(10).join(debug_info_lines)}
    
{chr(10).join(kwargs_build)}
    
    # Handle aliases: map alias parameter names to actual parameter names
    # This allows LLMs to use aliases like "clusters" instead of "cluster"
    alias_mapping = {{
{alias_mapping_code}
    }}
    # Replace any alias keys with actual argument names
    kwargs_normalized = {{}}
    for key, value in kwargs.items():
        if key in alias_mapping:
            kwargs_normalized[alias_mapping[key]] = value
        else:
            kwargs_normalized[key] = value
    kwargs = kwargs_normalized
    
    try:
        from vast_admin_mcp.functions import list_dynamic
        results = list_dynamic('{command_name}', **kwargs)
        return _make_result(results)
    except Exception as e:
        import logging
        logging.error(f"Error executing {command_name}: {{e}}")
        raise
"""
                    
                    # Execute function definition in clean namespace
                    exec_namespace = {
                        'List': List,
                        'Dict': Dict,
                        'logging': logging,
                        '_make_result': _make_result
                    }
                    exec(func_code, exec_namespace)
                    
                    # Get the function
                    tool_func = exec_namespace[f'{tool_name}_func']
                    
                    # Register with FastMCP
                    mcp.tool(name=tool_name, description=description)(tool_func)
                    
                    logging.info(f"Registered dynamic tool: {tool_name}")
                except Exception as e:
                    logging.warning(f"Could not register dynamic tool 'list_{command_name}_vast' from template file {TEMPLATE_MODIFICATIONS_FILE}: {e}")
                    import traceback
                    logging.debug(f"Traceback for {command_name}: {traceback.format_exc()}")
    else:
        logging.info(f"Template file {TEMPLATE_MODIFICATIONS_FILE} not found and no default template. Only static tools will be available.")

    # Register merged commands from YAML templates
    default_template_path = get_default_template_path()
    if os.path.exists(TEMPLATE_MODIFICATIONS_FILE) or default_template_path:
        try:
            parser = TemplateParser(TEMPLATE_MODIFICATIONS_FILE, default_template_path=default_template_path)
            merged_command_names = parser.get_merged_command_names()
            
            for merged_name in merged_command_names:
                merged_template = parser.get_merged_command_template(merged_name)
                if not merged_template:
                    continue
                
                # Get description
                description = parser.get_description(merged_name) or f"Retrieve merged {merged_name} from VAST cluster"
                
                # Get merged arguments
                args_config = parser.get_merged_arguments(merged_name)
                
                # Add order and top arguments for all merged tools
                args_config.append({
                    'name': 'order',
                    'type': 'str',
                    'mandatory': False,
                    'description': 'Sort results by field. Format: "field_name:direction" using colon separator. IMPORTANT: Use underscores for field names (e.g., "logical_used" not "logical used"). Examples: "physical_used:desc", "logical_used:asc", "name:desc". Direction: Use a/as/asc/ascending for ascending, or d/de/desc/descending for descending. Default is asc if omitted. Multiple fields: "field1:desc,field2:asc".'
                })
                args_config.append({
                    'name': 'top',
                    'type': 'int',
                    'mandatory': False,
                    'description': 'Limit output to top N results'
                })
                
                # Create tool name - sanitize merged_name to be a valid Python identifier
                sanitized_merged_name = merged_name.replace('-', '_').replace(' ', '_')
                tool_name = f"list_{sanitized_merged_name}_vast"
                
                # Build function with explicit parameters (same pattern as dynamic tools)
                param_defs = []
                param_names = []
                arg_name_mapping = {}
                
                for arg in args_config:
                    arg_name = arg.get('name')
                    arg_type = arg.get('type', 'str')
                    arg_mandatory = arg.get('mandatory', False)
                    is_filter = arg.get('filter', False)
                    
                    python_param_name = arg_name.replace(' ', '_')
                    arg_name_mapping[python_param_name] = arg_name
                    param_names.append(python_param_name)
                    
                    if arg_type == 'int' and is_filter:
                        arg_type_for_sig = 'str'
                    elif arg_type == 'list' and arg.get('argument_list', False):
                        arg_type_for_sig = 'str'
                    else:
                        arg_type_for_sig = arg_type
                    
                    if arg_mandatory:
                        if arg_type_for_sig == 'int':
                            param_defs.append(f"{python_param_name}: int")
                        elif arg_type_for_sig == 'bool':
                            param_defs.append(f"{python_param_name}: bool")
                        else:
                            param_defs.append(f"{python_param_name}: str")
                    else:
                        if arg_type_for_sig == 'int':
                            param_defs.append(f"{python_param_name}: int = 0")
                        elif arg_type_for_sig == 'bool':
                            param_defs.append(f"{python_param_name}: bool = False")
                        else:
                            param_defs.append(f"{python_param_name}: str = ''")
                
                # Build docstring
                if 'Args:' in description or 'Arguments:' in description:
                    # Description already has arguments - need to append order and top descriptions
                    order_arg = [arg for arg in args_config if arg.get('name') == 'order']
                    top_arg = [arg for arg in args_config if arg.get('name') == 'top']
                    
                    order_top_lines = []
                    if order_arg:
                        order_desc = order_arg[0].get('description', '')
                        order_top_lines.append(f"        order (str) (optional): {order_desc} Defaults to empty string.")
                    if top_arg:
                        top_desc = top_arg[0].get('description', '')
                        order_top_lines.append(f"        top (int) (optional): {top_desc} Defaults to 0.")
                    
                    if 'Returns:' not in description:
                        docstring = description + "\n" + "\n".join(order_top_lines) + "\n\n        Returns:\n            A list of dictionaries containing the requested information."
                    else:
                        # Insert order/top before Returns section
                        parts = description.rsplit('Returns:', 1)
                        docstring = parts[0] + "\n".join(order_top_lines) + "\n        Returns:" + parts[1]
                else:
                    docstring_parts = [description, "\n        Args:"]
                    for arg in args_config:
                        arg_name = arg.get('name')
                        arg_desc = arg.get('description', '')
                        arg_mandatory = arg.get('mandatory', False)
                        arg_type = arg.get('type', 'str')
                        mandatory_str = " (required)" if arg_mandatory else ""
                        docstring_parts.append(f"            {arg_name} ({arg_type}): {arg_desc}{mandatory_str}")
                    docstring_parts.append("\n        Returns:")
                    docstring_parts.append("            A list of dictionaries containing the requested information.")
                    docstring = "\n        ".join(docstring_parts)
                
                # Build kwargs dict construction code
                kwargs_build = ["    kwargs = {}"]
                for python_param_name in param_names:
                    original_arg_name = arg_name_mapping[python_param_name]
                    arg_config = next((a for a in args_config if a.get('name') == original_arg_name), {})
                    arg_type = arg_config.get('type', 'str')
                    
                    if arg_type == 'str':
                        kwargs_build.append(f"    if {python_param_name} and {python_param_name} != '': kwargs['{original_arg_name}'] = {python_param_name}")
                    elif arg_type == 'int':
                        kwargs_build.append(f"    if {python_param_name} is not None and {python_param_name} != 0: kwargs['{original_arg_name}'] = {python_param_name}")
                    elif arg_type == 'bool':
                        kwargs_build.append(f"    if {python_param_name} is not None: kwargs['{original_arg_name}'] = {python_param_name}")
                    elif arg_type == 'list':
                        kwargs_build.append(f"    if {python_param_name} and {python_param_name} != '': kwargs['{original_arg_name}'] = {python_param_name}")
                
                # Build debug info
                source_functions = merged_template.get('functions', [])
                params_debug = []
                for pn in param_names:
                    orig_name = arg_name_mapping.get(pn, pn)
                    arg_config = next((a for a in args_config if a.get('name') == orig_name), {})
                    params_debug.append({
                        "python_param_name": pn,
                        "original_arg_name": orig_name,
                        "type": arg_config.get('type', 'str'),
                        "mandatory": arg_config.get('mandatory', False)
                    })
                
                args_debug = []
                for a in args_config:
                    args_debug.append({
                        "name": a.get('name'),
                        "type": a.get('type', 'str'),
                        "mandatory": a.get('mandatory', False),
                        "description": a.get('description', '')[:200]
                    })
                
                # Get merged fields info for debugging
                merged_field_names = parser.get_merged_fields(merged_name)
                fields_debug = [{"name": fn, "type": "string"} for fn in merged_field_names]
                
                params_json_str = json.dumps(params_debug, indent=2)
                args_json_str = json.dumps(args_debug, indent=2)
                fields_json_str = json.dumps(fields_debug, indent=2)
                description_json_str = json.dumps(docstring)
                source_funcs_json_str = json.dumps(source_functions)
                
                func_params_with_mcp = ', '.join(param_defs) + ', mcp: bool = False'
                
                params_json_repr = repr(params_json_str)
                args_json_repr = repr(args_json_str)
                fields_json_repr = repr(fields_json_str)
                description_json_repr = repr(description_json_str)
                source_funcs_json_repr = repr(source_funcs_json_str)
                
                debug_info_lines = [
                    '        import json',
                    '        debug_info = {',
                    f'            "tool_name": "{tool_name}",',
                    f'            "merged_name": "{merged_name}",',
                    f'            "source_functions": json.loads({source_funcs_json_repr}),',
                    f'            "description": json.loads({description_json_repr}),',
                    f'            "function_signature": "async def {tool_name}_func({func_params_with_mcp}) -> List[Dict]",',
                    f'            "parameters": json.loads({params_json_repr}),',
                    f'            "arguments_config": json.loads({args_json_repr}),',
                    f'            "fields": json.loads({fields_json_repr})',
                    '        }',
                    '        return [debug_info]'
                ]
                
                # Build alias mapping code
                alias_mapping_dict = {}
                for arg in args_config:
                    arg_name = arg.get('name', '')
                    aliases = arg.get('aliases', [])
                    if aliases:
                        python_param_name = arg_name.replace(' ', '_')
                        for alias in aliases:
                            alias_mapping_dict[alias] = arg_name
                            alias_python = alias.replace(' ', '_')
                            if alias_python != alias:
                                alias_mapping_dict[alias_python] = arg_name
                        if python_param_name != arg_name:
                            alias_mapping_dict[python_param_name] = arg_name
                
                alias_mapping_lines = [f'        "{k}": "{v}",' for k, v in sorted(alias_mapping_dict.items())]
                alias_mapping_code = '\n'.join(alias_mapping_lines) if alias_mapping_lines else '        # No aliases defined'
                
                # Escape backslashes in docstring to prevent invalid escape sequence warnings
                escaped_docstring = docstring.replace('\\', '\\\\').replace('{', '{{').replace('}', '}}')
                
                func_code = f"""async def {tool_name}_func({func_params_with_mcp}):
    \"\"\"{escaped_docstring}\"\"\"
    # Debug mode: show MCP tool structure and description
    if mcp:
{chr(10).join(debug_info_lines)}
    
{chr(10).join(kwargs_build)}
    
    # Handle aliases: map alias parameter names to actual parameter names
    alias_mapping = {{
{alias_mapping_code}
    }}
    # Replace any alias keys with actual argument names
    kwargs_normalized = {{}}
    for key, value in kwargs.items():
        if key in alias_mapping:
            kwargs_normalized[alias_mapping[key]] = value
        else:
            kwargs_normalized[key] = value
    kwargs = kwargs_normalized
    
    try:
        from vast_admin_mcp.functions import list_merged
        results = list_merged('{merged_name}', **kwargs)
        return _make_result(results)
    except Exception as e:
        import logging
        logging.error(f"Error executing merged {merged_name}: {{e}}")
        raise
"""
                
                # Execute function definition in clean namespace
                exec_namespace = {
                    'List': List,
                    'Dict': Dict,
                    'logging': logging,
                    '_make_result': _make_result
                }
                exec(func_code, exec_namespace)
                
                # Get the function
                tool_func = exec_namespace[f'{tool_name}_func']
                
                # Register with FastMCP
                mcp.tool(name=tool_name, description=description)(tool_func)
                
                logging.info(f"Registered merged tool: {tool_name}")
        except Exception as e:
            logging.warning(f"Could not load merged tools from template file {TEMPLATE_MODIFICATIONS_FILE}: {e}")

    # Register create tools only when --read-write is enabled (same gate as delete).
    if CREATE_FUNCTIONS_AVAILABLE and read_write:
        readonly_error_msg = "This operation is not available in readonly mode. The MCP server must be started with the --read-write flag to enable create/delete operations. Please restart the MCP server using: vast-admin-mcp mcp --read-write"
        
        @mcp.tool(name="create_view_vast", description="Create a new VAST view")
        async def create_view_mcp(
            cluster: str,
            tenant: str = 'default',
            path: str = '',
            protocols: Optional[str] = None,
            bucket: str = '',
            bucket_owner: str = '',
            share: str = '',
            policy: str = '',
            hard_quota: str = '',
            qos_policy: str = '',
            kafka_vip_pools: str = '',
            name: str = '',
            is_kafka_unencrypted_conn_allowed: Optional[bool] = None,
            kafka_unencrypted_auth_mechanism: str = '',
            kafka_is_authorization_required: Optional[bool] = None,
            dry_run: bool = False,
        ):
            """
            Create a view in a VAST cluster. Provide cluster and path at minimum.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name that owns the view. Defaults to 'default' if not provided.
                path: View path (e.g., /s3/mybucket, /nfs/myshare). Required.
                protocols: Comma seperated list of protocols to enable (e.g., NFS,S3,SMB,ENDPOINT,DATABASE,KAFKA). if not specified, NFS will be used. when S3 or ENDPOINT is specified, bucket and bucket_owner must be provided. when SMB is specified, share must be provided. DATABASE requires S3. KAFKA requires kafka_vip_pools. (protocols are case-insensitive)
                bucket: Bucket name for S3 protocol. Must be provided if S3 or ENDPOINT protocol is requested.
                bucket_owner: Bucket owner name for S3 protocol. Must be provided if S3 or ENDPOINT protocol is enabled.
                share: Share name for NFS/SMB protocol. Must be provided if SMB is in the protocols list.
                policy: View policy name.
                hard_quota: Hard quota for the view (e.g., 10GB, 100GB, 1TB).
                qos_policy: QoS policy name that can help manage performance for the view.
                kafka_vip_pools: Comma-separated VIP pool names or ids. Required when KAFKA is enabled.
                name: Optional view name.
                is_kafka_unencrypted_conn_allowed: Optional boolean to allow plaintext Kafka on port 9092 (lab DataEngine broker).
                kafka_unencrypted_auth_mechanism: Optional auth mechanism for unencrypted Kafka (e.g. "NONE").
                kafka_is_authorization_required: Optional boolean to disable/enable Kafka authorization checks.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                A list of client paths for the new view for the specified protocols. each item in the list will be a dictionary containing protocol and client path.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                paths = _run_write(dry_run, create_view,
                    cluster=cluster,
                    tenant=tenant or 'default',
                    path=path or None,
                    protocols=protocols or None,
                    bucket=bucket or None,
                    bucket_owner=bucket_owner or None,
                    share=share or None,
                    policy=policy or None,
                    hard_quota=hard_quota or None,
                    qos_policy=qos_policy or None,
                    kafka_vip_pools=kafka_vip_pools or None,
                    name=name or None,
                    is_kafka_unencrypted_conn_allowed=is_kafka_unencrypted_conn_allowed,
                    kafka_unencrypted_auth_mechanism=kafka_unencrypted_auth_mechanism or None,
                    kafka_is_authorization_required=kafka_is_authorization_required,
                )
                return _make_result(paths)
            except Exception as e:
                logging.error(f"Error creating view: {e}")
                raise
        
        @mcp.tool(name="create_view_from_template_vast", description="Create a new VAST view from a predefined template")
        async def create_view_from_template_mcp(
            template: str = '',
            count: int = 1,
            dry_run: bool = False,
        ):
            """
            Create a view in a VAST cluster based on a predefined template. Templates are defined in the view templates file.

            Args:
                template: Template name defined in the view templates file.
                count: Number of views to create from the template. Defaults to 1.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                A list of client paths for the new view for the specified protocols. Each item in the list will be a dictionary containing protocol and client path.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                paths = _run_write(dry_run, create_view_from_template,
                    template=template or None,
                    count=count or 1
                )
                return _make_result(paths)
            except Exception as e:
                logging.error(f"Error creating view from template: {e}")
                raise
        
        @mcp.tool(name="create_snapshot_vast", description="Create a snapshot for a VAST view")
        async def create_snapshot_mcp(
            cluster: str,
            tenant: str = 'default',
            path: str = '',
            snapshot_name: str = '',
            expiry_time: str = '',
            indestructible: bool = False,
            create_with_timestamp: bool = False,
            dry_run: bool = False,
        ):
            """
            Create a snapshot for a view in a VAST cluster.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name that owns the view. Defaults to 'default' if not provided.
                path: View path to snapshot (e.g., /nfs/myshare). Required.
                snapshot_name: Name for the snapshot. Required.
                expiry_time: Expiry time (e.g., 2d, 3w, 1d6h, 30m). Optional.
                indestructible: Whether to make the snapshot indestructible. Defaults to False.
                create_with_timestamp: Whether to append a timestamp to the snapshot name. Defaults to False.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                Snapshot creation details including cluster, tenant, path, snapshot name, and expiry information.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_snapshot,
                    cluster=cluster,
                    tenant=tenant or 'default',
                    path=path or None,
                    snapshot_name=snapshot_name or None,
                    expiry_time=expiry_time or None,
                    indestructible=indestructible or False,
                    create_with_timestamp=create_with_timestamp or False
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating snapshot: {e}")
                raise
        
        @mcp.tool(name="create_clone_vast", description="Create a clone from a snapshot")
        async def create_clone_mcp(
            cluster: str,
            source_tenant: str = 'default',
            source_path: str = '',
            source_snapshot: str = '',
            destination_tenant: str = '',
            destination_path: str = '',
            refresh: bool = False,
            dry_run: bool = False,
        ):
            """
            Create a clone from a snapshot in a VAST cluster.

            Args:
                cluster: Cluster address or name. Required.
                source_tenant: Source tenant name. Defaults to 'default' if not provided.
                source_path: Source view path to clone from. Required.
                source_snapshot: Source snapshot name (use * suffix for newest with prefix, when doing this you don't need to look for snapshots before cloning, if you use just * it will give you the newest snapshot). Required.
                destination_tenant: Destination tenant name (defaults to source tenant).
                destination_path: Destination path for the clone. Required.
                refresh: Whether to destroy existing clone before creating new one. Defaults to False, if there is a view configured at the destination path it will remain and will be linked to the new clone after creation.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                When empty list is returned, clone was created successfully but no view exists at the destination path.
                When a list with one item is returned, the item will be a dictionary containing access paths for the view linked to the clone per protocol.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_clone,
                    cluster=cluster,
                    source_tenant=source_tenant or 'default',
                    source_path=source_path or None,
                    source_snapshot=source_snapshot or None,
                    destination_tenant=destination_tenant or None,
                    destination_path=destination_path or None,
                    refresh=refresh or False
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating clone: {e}")
                raise
        
        @mcp.tool(name="create_quota_vast", description="Create or update quota for a specific path and tenant")
        async def create_quota_mcp(
            cluster: str,
            tenant: str = 'default',
            path: str = '',
            hard_limit: Optional[str] = None,
            soft_limit: Optional[str] = None,
            files_hard_limit: Optional[int] = None,
            files_soft_limit: Optional[int] = None,
            grace_period: Optional[int] = None,
            dry_run: bool = False,
        ):
            """
            Use this tool to create or update quota for a specific path and tenant on a VAST cluster. This operation requires read-write mode.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name. Defaults to 'default' if not provided.
                path: View path to set quota for. Required.
                hard_limit (str): Hard quota limit (e.g., '10GB', '1TB'). If not specified, quota is unlimited.
                soft_limit (str): Soft quota limit (e.g., '8GB', '800GB'). If not specified, quota is unlimited.
                files_hard_limit (int): Hard limit for number of files. If not specified, unlimited.
                files_soft_limit (int): Soft limit for number of files. If not specified, unlimited.
                grace_period (int): Grace period in seconds for soft limit. If not specified, uses default.

                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                A dictionary containing the created/updated quota information including Cluster, Tenant, Path, Name, Hard Limit, Soft Limit, Files Hard Limit, Files Soft Limit, and Grace Period.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_quota,
                    cluster=cluster,
                    tenant=tenant or 'default',
                    path=path or None,
                    hard_limit=hard_limit,
                    soft_limit=soft_limit,
                    files_hard_limit=files_hard_limit,
                    files_soft_limit=files_soft_limit,
                    grace_period=grace_period
                )

                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating/updating quota: {e}")
                raise
        
        @mcp.tool(name="create_support_bundle_vast", description="Create a support bundle on a VAST cluster for diagnostics and troubleshooting")
        async def create_support_bundle_mcp(
            cluster: str,
            prefix: str,
            start_time: str = '',
            end_time: str = '',
            duration: str = '',
            preset: str = 'standard',
            aggregated: bool = False,
            text: bool = False,
            obfuscated: bool = False,
            cnodes_only: bool = False,
            dnodes_only: bool = False,
            send_now: bool = False,
            cnode_ids: str = '',
            dnode_ids: str = '',
            cnode_filter: str = '',
            dnode_filter: str = '',
            luna_args: str = '',
            dry_run: bool = False,
        ):
            """
            Create a support bundle on a VAST cluster. Requires read-write mode.

            The tool supports both default and custom bundles with flexible time specification
            and automatic node ID resolution from name patterns.

            TIME SPECIFICATION - four modes (pick one):
              1. duration ONLY (e.g., "5m") — interpreted as "last 5 minutes": end_time=now, start_time=now-duration.
                 This is the simplest option for "last N minutes" requests. No start_time or end_time needed.
              2. start_time + duration — end_time is calculated as start_time + duration.
              3. end_time + duration — start_time is calculated as end_time - duration.
              4. start_time + end_time — both provided explicitly.
            IMPORTANT: When the user says "last 5 minutes" or "for the last 10m", just pass duration="5m" or duration="10m".
            Do NOT try to calculate start_time yourself — the tool handles it automatically.

            Args:
                cluster: Cluster address or name. Required. Use list_clusters_vast() to discover available clusters.
                prefix: Bundle name/prefix (e.g., "case12345", "investigation"). Required.
                start_time: Absolute UTC timestamp in "YYYY-MM-DD HH:MM:SS" format. Optional.
                    CRITICAL: Do NOT pass relative or natural language terms like "yesterday", "today",
                    "last week", "now", "2 hours ago". You MUST resolve these to an absolute timestamp
                    yourself before calling this tool. For example, if today is 2026-03-09 and the user
                    says "yesterday at midnight", you must pass "2026-03-08 00:00:00".
                    Leave empty for "last N minutes" requests — just provide duration instead.
                end_time: Absolute UTC timestamp in "YYYY-MM-DD HH:MM:SS" format. Optional.
                    Same rule as start_time: NEVER pass relative terms. Always resolve to absolute timestamp.
                duration: Duration string (e.g., "5m", "10m", "1h", "30m"). Supports: s/m/h/d/w.
                    Can be used ALONE for "last N minutes" — the tool calculates start and end times automatically.
                    Can also be combined with start_time or end_time to calculate the other.
                preset: Bundle preset type. Defaults to "standard". Valid values:
                    standard, default, debug, micro, mini, management, performance,
                    traces_and_metrics, nfsv3, nfsv4, smb, s3, estore, raid, hardware,
                    permission_issues, rca, dr, inspect_metadata.
                    When the user says "traces and metrics", use "traces_and_metrics".
                    When the user says "support bundle" without specifying a type, use "standard".
                aggregated: Whether to aggregate bundle data. Defaults to False.
                text: Whether to include text output. Defaults to False.
                obfuscated: Whether to encrypt private data in the bundle. Defaults to False.
                    Set to True when the user asks to "hide private data" or "encrypt" or "obfuscate".
                cnodes_only: Include only cnode data in the bundle. Defaults to False.
                    Set to True when the user says "for all cnodes" without mentioning dnodes, or "cnodes only".
                dnodes_only: Include only dnode data in the bundle. Defaults to False.
                    Set to True when the user says "for all dnodes" without mentioning cnodes, or "dnodes only".
                send_now: Upload bundle to VAST support immediately after creation. Defaults to False.
                    Set to True when the user says "upload to support" or "send to support".
                cnode_ids: Comma-separated cnode IDs to include (e.g., "1,2,3"). Use when specific IDs are known.
                dnode_ids: Comma-separated dnode IDs to include (e.g., "1,2"). Use when specific IDs are known.
                cnode_filter: Name prefix or wildcard pattern to resolve cnode IDs automatically (e.g., "cnode-128*").
                    The tool will query the cnodes endpoint and match display_name against this pattern.
                    Use when the user specifies cnodes by name rather than ID.
                dnode_filter: Name prefix or wildcard pattern to resolve dnode IDs automatically (e.g., "dnode-5*").
                    The tool will query the dnodes endpoint and match display_name against this pattern.
                    Use when the user specifies dnodes by name rather than ID.
                luna_args: Luna arguments string (e.g., "perf_overview"). Optional, used for custom RCA bundles.

                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                A dictionary containing bundle creation details: Cluster, ID, Name, State, Preset,
                Start Time, End Time, Bundle File, Bundle URL, Send Now, Obfuscated, CNodes Only,
                DNodes Only, CNode IDs, DNode IDs, Luna Args, Position in Queue.

            Examples:
                - "last 5 min" (relative time, duration only): cluster="mycluster", prefix="quick", duration="5m"
                - "last 10 min mini bundle uploaded to support": cluster="mycluster", prefix="mini_debug", duration="10m", preset="mini", send_now=True
                - Absolute start + duration: cluster="mycluster", prefix="case123", start_time="2026-03-08 10:00:00", duration="5m"
                - Absolute start + end: cluster="mycluster", prefix="case123", start_time="2026-03-08 10:00:00", end_time="2026-03-08 10:05:00"
                - RCA bundle with luna args: cluster="mycluster", prefix="inv1", duration="5m", preset="rca", luna_args="perf_overview", send_now=True
                - Bundle for specific cnodes by name: cluster="mycluster", prefix="debug1", duration="10m", cnode_filter="cnode-128*"
                - Obfuscated bundle uploaded to support: cluster="mycluster", prefix="yoyo", start_time="2025-01-05 00:00:00", duration="10m", preset="traces_and_metrics", cnodes_only=True, obfuscated=True, send_now=True
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_support_bundle,
                    cluster=cluster,
                    prefix=prefix,
                    start_time=start_time or None,
                    end_time=end_time or None,
                    duration=duration or None,
                    preset=preset or 'standard',
                    aggregated=aggregated,
                    text=text,
                    obfuscated=obfuscated,
                    cnodes_only=cnodes_only,
                    dnodes_only=dnodes_only,
                    send_now=send_now,
                    cnode_ids=cnode_ids or None,
                    dnode_ids=dnode_ids or None,
                    cnode_filter=cnode_filter or None,
                    dnode_filter=dnode_filter or None,
                    luna_args=luna_args or None,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating support bundle: {e}")
                raise

        @mcp.tool(name="create_tenant_vast", description="Create a VAST tenant with optional client IP ranges, AD tenant login, tenant admins group, and DataEngine RBAC")
        async def create_tenant_mcp(
            cluster: str,
            name: str,
            client_ip_ranges: str = '',
            local_provider: str = '',
            application_users_group_name: str = '',
            ad_provider_id: int = 0,
            login_name_primary_provider: str = '',
            tenant_admins_group_name: str = '',
            data_engine_role_enabled: Optional[bool] = None,
            data_engine_s3_policy_enabled: Optional[bool] = None,
            dry_run: bool = False,
        ):
            """
            Create a tenant on a VAST cluster.

            Args:
                cluster: Cluster address or name. Required.
                name: Tenant name. Required.
                client_ip_ranges: Optional comma-separated IP or start-end ranges
                    (e.g. "10.0.0.1,10.0.0.10-10.0.0.20").
                local_provider: Optional local provider name or id (e.g. "1" or "default").
                application_users_group_name: Optional non-cluster-admin app group name granted DataEngine access.
                ad_provider_id: Optional Active Directory provider numeric id to attach (e.g. 1).
                login_name_primary_provider: Optional primary login provider (e.g. "AD", "LOCAL", "NONE").
                tenant_admins_group_name: Optional AD/LDAP group name for tenant admins (e.g. "octo").
                data_engine_role_enabled: Optional bool to auto-create tenant-aware VMS Role data-engine-<tenant>.
                data_engine_s3_policy_enabled: Optional bool to auto-create reserved Identity Policy data-engine-<tenant>.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_tenant,
                    cluster=cluster,
                    name=name,
                    client_ip_ranges=client_ip_ranges or None,
                    local_provider=local_provider or None,
                    application_users_group_name=application_users_group_name or None,
                    ad_provider_id=ad_provider_id or None,
                    login_name_primary_provider=login_name_primary_provider or None,
                    tenant_admins_group_name=tenant_admins_group_name or None,
                    data_engine_role_enabled=data_engine_role_enabled,
                    data_engine_s3_policy_enabled=data_engine_s3_policy_enabled,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating tenant: {e}")
                raise

        @mcp.tool(name="modify_tenant_vast", description="Modify an existing VAST tenant's AD tenant login, tenant admins group, DataEngine RBAC, or client IP ranges")
        async def modify_tenant_mcp(
            cluster: str,
            name: str,
            client_ip_ranges: str = '',
            local_provider: str = '',
            application_users_group_name: str = '',
            ad_provider_id: int = 0,
            login_name_primary_provider: str = '',
            tenant_admins_group_name: str = '',
            data_engine_role_enabled: Optional[bool] = None,
            data_engine_s3_policy_enabled: Optional[bool] = None,
            dry_run: bool = False,
        ):
            """
            Modify an existing tenant on a VAST cluster (PATCH /tenants/{id}).

            Args:
                cluster: Cluster address or name. Required.
                name: Tenant name or numeric id. Required.
                client_ip_ranges: Optional comma-separated IP or start-end ranges.
                local_provider: Optional local provider name or id.
                application_users_group_name: Optional non-cluster-admin app group name granted DataEngine access.
                ad_provider_id: Optional Active Directory provider numeric id to attach (e.g. 1).
                login_name_primary_provider: Optional primary login provider (e.g. "AD", "LOCAL", "NONE").
                tenant_admins_group_name: Optional AD/LDAP group name for tenant admins (e.g. "octo").
                data_engine_role_enabled: Optional bool to auto-create tenant-aware VMS Role data-engine-<tenant>.
                data_engine_s3_policy_enabled: Optional bool to auto-create reserved Identity Policy data-engine-<tenant>.
                dry_run: When true, send nothing: return the requests this would send.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, modify_tenant,
                    cluster=cluster,
                    name=name,
                    client_ip_ranges=client_ip_ranges or None,
                    local_provider=local_provider or None,
                    application_users_group_name=application_users_group_name or None,
                    ad_provider_id=ad_provider_id or None,
                    login_name_primary_provider=login_name_primary_provider or None,
                    tenant_admins_group_name=tenant_admins_group_name or None,
                    data_engine_role_enabled=data_engine_role_enabled,
                    data_engine_s3_policy_enabled=data_engine_s3_policy_enabled,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error modifying tenant: {e}")
                raise

        @mcp.tool(name="create_vippool_vast", description="Create a VAST VIP pool (supports tenantless pools)")
        async def create_vippool_mcp(
            cluster: str,
            name: str,
            ip_ranges: str,
            tenant: str = '',
            role: str = 'PROTOCOLS',
            subnet_cidr: int = 16,
            vlan: int = 0,
            gw_ip: str = '',
            port_membership: str = 'ALL',
            cnode_ids: str = '',
            enabled: bool = True,
            domain_name: str = '',
            dry_run: bool = False,
        ):
            """
            Create a VIP pool. Always sends tenant_id explicitly.

            Args:
                cluster: Cluster address or name. Required.
                name: VIP pool name. Required.
                ip_ranges: Comma-separated IP or start-end ranges. Required.
                tenant: Tenant name, or empty/none/null for a tenantless shared pool.
                    Omitting tenant_id on VMS silently binds to default — this tool always
                    sends an explicit tenant_id (including null for tenantless).
                role: Pool role. Defaults to PROTOCOLS.
                subnet_cidr: Subnet CIDR prefix length. Defaults to 16.
                vlan: VLAN id. Defaults to 0.
                gw_ip: Gateway IP. Defaults to empty.
                port_membership: Port membership. Defaults to ALL.
                cnode_ids: Optional comma-separated cnode names or ids.
                enabled: Whether the pool is enabled. Defaults to True.
                domain_name: Optional DNS name for the VIP pool (only when cluster DNS is configured).
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_vippool,
                    cluster=cluster,
                    name=name,
                    ip_ranges=ip_ranges,
                    tenant=tenant or None,
                    role=role or 'PROTOCOLS',
                    subnet_cidr=subnet_cidr,
                    vlan=vlan,
                    gw_ip=gw_ip or '',
                    port_membership=port_membership or 'ALL',
                    cnode_ids=cnode_ids or None,
                    enabled=enabled,
                    domain_name=domain_name or '',
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating vippool: {e}")
                raise

        @mcp.tool(name="create_user_vast", description="Create a local VAST user")
        async def create_user_mcp(
            cluster: str,
            name: str,
            uid: int,
            local_provider: str = '1',
            gids: str = '',
            leading_gid: Optional[int] = None,
            allow_create_bucket: Optional[bool] = None,
            allow_delete_bucket: Optional[bool] = None,
            dry_run: bool = False,
        ):
            """
            Create a local user. Users have no tenant field; scope comes from the local provider.

            Args:
                cluster: Cluster address or name. Required.
                name: User name. Required.
                uid: Numeric user id. Required.
                local_provider: Local provider name or id. Defaults to 1.
                gids: Optional comma-separated numeric group IDs (e.g. "854321").
                leading_gid: Optional primary/leading group GID.
                allow_create_bucket: Optional boolean to allow S3 bucket creation.
                allow_delete_bucket: Optional boolean to allow S3 bucket deletion.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_user,
                    cluster=cluster,
                    name=name,
                    uid=uid,
                    local_provider=local_provider or '1',
                    gids=gids or None,
                    leading_gid=leading_gid,
                    allow_create_bucket=allow_create_bucket,
                    allow_delete_bucket=allow_delete_bucket,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating user: {e}")
                raise

        @mcp.tool(name="create_viewpolicy_vast", description="Create a VAST view policy")
        async def create_viewpolicy_mcp(
            cluster: str,
            name: str,
            tenant: str,
            flavor: str = 'S3_NATIVE',
            auth_source: str = 'PROVIDERS',
            access_flavor: str = 'ALL',
            path_length: str = 'LCD',
            allowed_characters: str = 'LCD',
            nfs_read_write: str = '*',
            s3_read_write: str = '*',
            s3_visibility_groups: str = '',
            dry_run: bool = False,
        ):
            """
            Create a view policy for a tenant.

            Args:
                cluster: Cluster address or name. Required.
                name: View policy name. Required.
                tenant: Tenant name. Required.
                flavor: Policy flavor. Defaults to S3_NATIVE.
                auth_source: Auth source. Defaults to PROVIDERS.
                access_flavor: Access flavor. Defaults to ALL.
                path_length: Path length mode. Defaults to LCD.
                allowed_characters: Allowed characters mode. Defaults to LCD.
                nfs_read_write: Comma-separated NFS RW hosts. Defaults to *.
                s3_read_write: Comma-separated S3 RW principals. Defaults to *.
                s3_visibility_groups: Optional comma-separated group names granted S3 bucket-listing visibility.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_viewpolicy,
                    cluster=cluster,
                    name=name,
                    tenant=tenant,
                    flavor=flavor or 'S3_NATIVE',
                    auth_source=auth_source or 'PROVIDERS',
                    access_flavor=access_flavor or 'ALL',
                    path_length=path_length or 'LCD',
                    allowed_characters=allowed_characters or 'LCD',
                    nfs_read_write=nfs_read_write or '*',
                    s3_read_write=s3_read_write or '*',
                    s3_visibility_groups=s3_visibility_groups or None,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating view policy: {e}")
                raise

        @mcp.tool(name="create_s3_key_vast", description="Create a local S3 access key for a VAST user")
        async def create_s3_key_mcp(
            cluster: str,
            user: str,
            tenant: str = '',
            provider: str = '',
            dry_run: bool = False,
        ):
            """
            Create a local S3 access key for a user.

            Locates the user with query_users (tenant-scoped), rejects creation when the user
            already has 2 local S3 keys, then POSTs to users/{id}/access_keys/.

            Args:
                cluster: Cluster address or name. Required.
                user: User name / login name. Required.
                tenant: Tenant name. Optional; defaults to 'default' (noted in the output).
                provider: Local provider name or id. Optional; when omitted, uses the local
                    provider assigned to the tenant.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                Access key, secret key, and user/tenant/provider details.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_s3_key,
                    cluster=cluster,
                    user=user,
                    tenant=tenant or None,
                    provider=provider or None,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating S3 key: {e}")
                raise

        @mcp.tool(name="create_group_vast", description="Create a local VAST group")
        async def create_group_mcp(
            cluster: str,
            name: str,
            gid: int,
            tenant: str = '',
            local_provider: str = '',
            dry_run: bool = False,
        ):
            """
            Create a local group.

            Args:
                cluster: Cluster address or name. Required.
                name: Group name. Required.
                gid: Numeric group id. Required.
                tenant: Tenant name. Optional; the group goes to the tenant's local provider.
                local_provider: Local provider name or id. Optional; overrides tenant. Without
                    either, provider 1 is used (as create_user_vast does).
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, create_group,
                    cluster=cluster,
                    name=name,
                    gid=gid,
                    tenant=tenant or None,
                    local_provider=local_provider or None,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error creating group: {e}")
                raise

        @mcp.tool(name="create_topic_vast", description="Create an Event Broker (Kafka) topic in a tenant's broker bucket")
        async def create_topic_mcp(
            cluster: str,
            tenant: str,
            database_name: str,
            name: str,
            topic_partitions: int = 3,
            retention_ms: int = 21600000,
            dry_run: bool = False,
        ):
            """
            Create an Event Broker topic (e.g. default or dead-letter topic before enabling DataEngine).

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name. Required.
                database_name: Broker S3 bucket / database name. Required.
                name: Unique topic name. Required.
                topic_partitions: Partition count (recommended: number of CNodes, default 3).
                retention_ms: Message retention in milliseconds (default 21600000 = 6 hours).
                dry_run: When true, send nothing: return the requests this would send.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .dataengine_functions import create_topic
            return _make_result(_run_write(dry_run, create_topic,
                cluster=cluster,
                tenant=tenant,
                database_name=database_name,
                name=name,
                topic_partitions=topic_partitions,
                retention_ms=retention_ms,
            ))

        @mcp.tool(name="delete_topic_vast", description="Delete an Event Broker (Kafka) topic from a tenant's broker bucket")
        async def delete_topic_mcp(
            cluster: str,
            tenant: str,
            database_name: str,
            name: str,
            dry_run: bool = False,
        ):
            """
            Delete an Event Broker (Kafka) topic from a tenant's broker bucket. Requires --read-write.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name. Required.
                database_name: Broker S3 bucket / database name. Required.
                name: Topic name to delete. Required.
                dry_run: When true, send nothing: return the requests this would send.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .dataengine_functions import delete_topic
            return _make_result(_run_write(dry_run, delete_topic,
                cluster=cluster,
                tenant=tenant,
                database_name=database_name,
                name=name,
            ))

        @mcp.tool(name="delete_schema_vast", description="Delete a VastDB schema from a tenant's database / broker bucket")
        async def delete_schema_mcp(
            cluster: str,
            tenant: str,
            database_name: str,
            name: str,
            dry_run: bool = False,
        ):
            """
            Delete a VastDB schema from a tenant's database / broker bucket (e.g. before deleting a broker view). Requires --read-write.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name. Required.
                database_name: Broker S3 bucket / database name. Required.
                name: Schema name to delete. Required.
                dry_run: When true, send nothing: return the requests this would send.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .dataengine_functions import delete_schema
            return _make_result(_run_write(dry_run, delete_schema,
                cluster=cluster,
                tenant=tenant,
                database_name=database_name,
                name=name,
            ))

        @mcp.tool(name="delete_tenant_vast", description="Delete a VAST tenant by name or id (refuses default tenant)")
        async def delete_tenant_mcp(
            cluster: str,
            name: str,
            force: bool = False,
            dry_run: bool = False,
        ):
            """
            Delete a VAST tenant by name or numeric id. Refuses to delete the default tenant. Requires --read-write.

            Args:
                cluster: Cluster address or name. Required.
                name: Tenant name or numeric id to delete. Required.
                force: When true, pass force=true to VMS to remove remaining child dependencies.
                dry_run: When true, send nothing: return the requests this would send.
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .create_functions import delete_tenant
            return _make_result(_run_write(dry_run, delete_tenant,
                cluster=cluster,
                name=name,
                force=force,
            ))

        @mcp.tool(name="enable_dataengine_vast", description="Enable DataEngine on a VAST tenant (asynchronous; check with dataengine_status_vast)")
        async def enable_dataengine_mcp(
            cluster: str,
            tenant: str,
            broker_bucket: str,
            default_topic: str,
            dead_letter_topic: str,
            vip_pools: str = '',
            dry_run: bool = False,
        ):
            """
            Start DataEngine provisioning on a tenant. Prerequisites (lab procedure): a Kafka-enabled
            broker view (bucket) in the tenant, and its default and dead-letter topics.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name. Required.
                broker_bucket: Bucket of the tenant's internal Kafka broker view. Required.
                default_topic: Default topic name in that broker. Required.
                dead_letter_topic: Dead-letter topic name in that broker. Required.
                vip_pools: Optional comma-separated VIP pool names or ids for DataEngine.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            Returns:
                The provisioning status object (usually in_progress at first).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            try:
                result = _run_write(dry_run, enable_dataengine,
                    cluster=cluster,
                    tenant=tenant,
                    broker_bucket=broker_bucket,
                    default_topic=default_topic,
                    dead_letter_topic=dead_letter_topic,
                    vip_pools=vip_pools or None,
                )
                return _make_result(result)
            except Exception as e:
                logging.error(f"Error enabling DataEngine: {e}")
                raise

        @mcp.tool(name="create_dataengine_mtls_vast", description="Store mTLS client credentials DataEngine uses to reach a Kubernetes cluster's API")
        async def create_dataengine_mtls_mcp(
            cluster: str,
            tenant: str,
            name: str,
            ca_b64: str,
            client_cert_b64: str,
            client_key_b64: str,
            dry_run: bool = False,
        ):
            """
            Create DataEngine mTLS credentials. The certificate and key values never appear in logs
            or results.

            Args:
                cluster: Cluster address or name. Required.
                tenant: Tenant name. Required.
                name: Credentials name. Required.
                ca_b64: Base64 of the Kubernetes API CA certificate (PEM). Required.
                client_cert_b64: Base64 of the client certificate (PEM). Required.
                client_key_b64: Base64 of the client private key (PEM). Required.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .dataengine_functions import create_dataengine_mtls
            return _make_result(_run_write(dry_run, create_dataengine_mtls,
                cluster=cluster, tenant=tenant, name=name, ca_b64=ca_b64,
                client_cert_b64=client_cert_b64, client_key_b64=client_key_b64,
            ))

        @mcp.tool(name="register_kubernetes_cluster_vast", description="Register a Kubernetes cluster DataEngine runs functions on")
        async def register_kubernetes_cluster_mcp(
            cluster: str,
            tenant: str,
            name: str,
            kube_api_url: str,
            mtls_name: str,
            namespaces: str = '',
            dry_run: bool = False,
        ):
            """
            Register a Kubernetes cluster for DataEngine in a tenant.

            Args:
                cluster: VAST cluster address or name. Required.
                tenant: Tenant name. Required.
                name: Name for the Kubernetes cluster in DataEngine. Required.
                kube_api_url: Kubernetes API URL including the port, e.g. https://10.0.0.1:6443. Required.
                mtls_name: Name of the DataEngine mTLS credentials to connect with. Required.
                namespaces: Comma-separated namespaces DataEngine may use; 'default' is always added
                    (VMS requires it).
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .dataengine_functions import register_kubernetes_cluster
            return _make_result(_run_write(dry_run, register_kubernetes_cluster,
                cluster=cluster, tenant=tenant, name=name, kube_api_url=kube_api_url,
                mtls_name=mtls_name, namespaces=namespaces or None,
            ))

        @mcp.tool(name="register_container_registry_vast", description="Register a container registry DataEngine pulls function images from")
        async def register_container_registry_mcp(
            cluster: str,
            tenant: str,
            name: str,
            url: str,
            kubernetes_cluster: str,
            namespace: str = 'default',
            dry_run: bool = False,
        ):
            """
            Register a container registry for DataEngine, served by a registered Kubernetes cluster.

            Args:
                cluster: VAST cluster address or name. Required.
                tenant: Tenant name. Required.
                name: Registry name in DataEngine. Required.
                url: Registry address, e.g. harbor.example.com. Required.
                kubernetes_cluster: Name of the registered Kubernetes cluster that pulls from it. Required.
                namespace: Namespace on that cluster. Defaults to default.
                dry_run: When true, send nothing: return the requests this would send (secrets masked).
            """
            if not read_write:
                raise ValueError(readonly_error_msg)
            from .dataengine_functions import register_container_registry
            return _make_result(_run_write(dry_run, register_container_registry,
                cluster=cluster, tenant=tenant, name=name, url=url,
                kubernetes_cluster=kubernetes_cluster, namespace=namespace or 'default',
            ))

        def _register_dataengine_delete(kind: str, label: str) -> None:
            async def delete_dataengine_mcp(cluster: str, tenant: str, name: str, dry_run: bool = False):
                if not read_write:
                    raise ValueError(readonly_error_msg)
                from .dataengine_functions import delete_dataengine
                return _make_result(_run_write(dry_run, delete_dataengine, kind,
                                               cluster=cluster, tenant=tenant, name=name))
            delete_dataengine_mcp.__doc__ = (
                f"Delete DataEngine {label} of a tenant by name. Requires --read-write.\n\n"
                "Args:\n    cluster: Cluster address or name. Required.\n    tenant: Tenant name. Required.\n"
                f"    name: Name of the {label}. Required.\n"
                "    dry_run: When true, send nothing: return the requests this would send."
            )
            mcp.tool(name=f"delete_dataengine_{kind}_vast",
                     description=f"Delete DataEngine {label} of a tenant by name")(delete_dataengine_mcp)

        _register_dataengine_delete('kubernetes_clusters', 'Kubernetes cluster registration')
        _register_dataengine_delete('container_registries', 'container registry registration')
        _register_dataengine_delete('mtls', 'mTLS credentials')

        logging.info(
            "Registered create tools: create_view_vast, create_view_from_template_vast, "
            "create_snapshot_vast, create_clone_vast, create_quota_vast, "
            "create_support_bundle_vast, create_tenant_vast, create_vippool_vast, "
            "create_user_vast, create_viewpolicy_vast, create_s3_key_vast, "
            "create_group_vast, enable_dataengine_vast, create_dataengine_mtls_vast, "
            "register_kubernetes_cluster_vast, register_container_registry_vast, "
            "delete_dataengine_{kubernetes_clusters,container_registries,mtls}_vast"
        )
    elif CREATE_FUNCTIONS_AVAILABLE:
        logging.info("Skipping create tools (readonly mode; pass --read-write to expose them)")
    else:
        logging.warning("Create tools unavailable (create_functions import failed)")

    # Register YAML-driven delete tools from delete_cmds (read-write only).
    if DELETE_FUNCTIONS_AVAILABLE and read_write:
        delete_readonly_error_msg = (
            "This operation is not available in readonly mode. The MCP server must be started "
            "with the --read-write flag to enable delete operations. Please restart the MCP server "
            "using: vast-admin-mcp mcp --read-write"
        )
        default_template_path = get_default_template_path()
        if os.path.exists(TEMPLATE_MODIFICATIONS_FILE) or default_template_path:
            try:
                delete_parser = TemplateParser(
                    TEMPLATE_MODIFICATIONS_FILE,
                    default_template_path=default_template_path,
                )
                for command_name in delete_parser.get_all_delete_commands():
                    try:
                        template = delete_parser.get_delete_template(command_name)
                        if not template:
                            continue
                        if not template.get('create_mcp_tool', True):
                            continue

                        description = delete_parser.get_delete_description(command_name) or (
                            f"Delete {command_name} from a VAST cluster"
                        )
                        args_config = delete_parser.get_delete_arguments(command_name)
                        sanitized_command_name = command_name.replace('-', '_').replace(' ', '_')
                        tool_name = f"delete_{sanitized_command_name}_vast"

                        param_defs = []
                        param_names = []
                        arg_name_mapping = {}
                        for arg in args_config:
                            arg_name = arg.get('name')
                            if not arg_name:
                                continue
                            python_param_name = arg_name.replace(' ', '_')
                            arg_name_mapping[python_param_name] = arg_name
                            param_names.append(python_param_name)
                            arg_type = arg.get('type', 'str')
                            arg_mandatory = arg.get('mandatory', False)
                            if arg_type == 'list' and arg.get('argument_list', False):
                                arg_type_for_sig = 'str'
                            else:
                                arg_type_for_sig = arg_type

                            if arg_mandatory:
                                if arg_type_for_sig == 'int':
                                    param_defs.append(f"{python_param_name}: int")
                                elif arg_type_for_sig == 'bool':
                                    param_defs.append(f"{python_param_name}: bool")
                                else:
                                    param_defs.append(f"{python_param_name}: str")
                            else:
                                if arg_type_for_sig == 'int':
                                    param_defs.append(f"{python_param_name}: int = 0")
                                elif arg_type_for_sig == 'bool':
                                    param_defs.append(f"{python_param_name}: bool = False")
                                else:
                                    param_defs.append(f"{python_param_name}: str = ''")

                        kwargs_build = ['    kwargs = {}']
                        for arg in args_config:
                            arg_name = arg.get('name')
                            if not arg_name:
                                continue
                            python_param_name = arg_name.replace(' ', '_')
                            arg_type = arg.get('type', 'str')
                            if arg_type == 'bool':
                                kwargs_build.append(f"    kwargs['{arg_name}'] = {python_param_name}")
                            elif arg_type == 'int':
                                kwargs_build.append(
                                    f"    if {python_param_name} is not None:\n"
                                    f"        kwargs['{arg_name}'] = {python_param_name}"
                                )
                            else:
                                kwargs_build.append(
                                    f"    if {python_param_name} is not None and str({python_param_name}).strip() != '':\n"
                                    f"        kwargs['{arg_name}'] = {python_param_name}"
                                )

                        escaped_docstring = description.replace('\\', '\\\\').replace('{', '{{').replace('}', '}}')
                        param_defs.append("dry_run: bool = False")
                        func_params = ', '.join(param_defs)
                        func_code = f"""async def {tool_name}_func({func_params}):
    \"\"\"{escaped_docstring}\"\"\"
    if not read_write:
        raise ValueError(delete_readonly_error_msg)
{chr(10).join(kwargs_build)}
    try:
        result = _run_write(dry_run, delete_dynamic, '{command_name}', **kwargs)
        return _make_result(result)
    except Exception as e:
        import logging
        logging.error(f"Error deleting {command_name}: {{e}}")
        raise
"""
                        exec_namespace = {
                            'List': List,
                            'Dict': Dict,
                            'logging': logging,
                            '_make_result': _make_result,
                            'read_write': read_write,
                            'delete_readonly_error_msg': delete_readonly_error_msg,
                            'delete_dynamic': delete_dynamic,
                            '_run_write': _run_write,
                        }
                        exec(func_code, exec_namespace)
                        tool_func = exec_namespace[f'{tool_name}_func']
                        mcp.tool(name=tool_name, description=description)(tool_func)
                        logging.info(f"Registered dynamic delete tool: {tool_name}")
                    except Exception as e:
                        logging.warning(
                            f"Could not register delete tool for '{command_name}': {e}"
                        )
                        import traceback
                        logging.debug(f"Traceback for delete {command_name}: {traceback.format_exc()}")
            except Exception as e:
                logging.warning(f"Could not load delete_cmds for MCP registration: {e}")
    elif DELETE_FUNCTIONS_AVAILABLE:
        logging.info("Skipping delete tools (readonly mode; pass --read-write to expose them)")

    # Run the server with appropriate transport
    if transport == "stdio":
        mcp.run(transport="stdio")
    else:
        run_kwargs = {
            "transport": transport,
            "host": host,
            "port": port,
            "path": path
        }
        
        # Add middleware for bearer token auth
        if http_middleware:
            run_kwargs["middleware"] = http_middleware
        
        # Add SSL configuration via uvicorn_config if provided
        if ssl_certfile and ssl_keyfile:
            if os.path.exists(ssl_certfile) and os.path.exists(ssl_keyfile):
                run_kwargs["uvicorn_config"] = {
                    "ssl_certfile": ssl_certfile,
                    "ssl_keyfile": ssl_keyfile
                }
                logging.info(f"SSL enabled with cert: {ssl_certfile}")
            else:
                logging.warning(f"SSL certificate or key file not found, running without SSL")
        
        logging.info(f"MCP server listening on {host}:{port}{path}")
        mcp.run(**run_kwargs)
    
    logging.info("MCP server started successfully.")

