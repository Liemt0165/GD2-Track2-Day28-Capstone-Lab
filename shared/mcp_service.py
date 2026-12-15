import inspect
from functools import wraps

from jwt import InvalidTokenError
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import Counter

from shared.jwt import verify_bearer
from shared.permissions import TOOL_ROLES
from shared.service_http import operational_routes

CALLS = Counter(
    "day28_mcp_tool_calls_total", "MCP tool invocations", ("tool", "outcome"),
)
DENIED = Counter(
    "day28_mcp_tool_denied_total", "MCP tool denials", ("tool", "role"),
)


def mcp_server(name: str) -> FastMCP:
    return FastMCP(
        name, stateless_http=True, json_response=True,
        transport_security=TransportSecuritySettings(
            allowed_hosts=[f"{name}:*", "127.0.0.1:*", "localhost:*"],
        ),
    )


def mcp_app(server: FastMCP):
    app = server.streamable_http_app()
    app.routes.extend(operational_routes())
    return app


def requires_tool_role(func):
    signature = inspect.signature(func)
    tool = func.__name__
    allowed_roles = TOOL_ROLES[tool]

    @wraps(func)
    async def invoke(*args, **kwargs):
        context: Context = signature.bind(*args, **kwargs).arguments["ctx"]
        request = context.request_context.request
        try:
            authorization = request.headers.get("authorization", "") if request else ""
            claims = verify_bearer(authorization)
        except InvalidTokenError:
            CALLS.labels(tool, "denied").inc()
            DENIED.labels(tool, "unauthenticated").inc()
            raise ToolError("401 Unauthorized") from None

        role = claims["role"]
        if role not in allowed_roles:
            CALLS.labels(tool, "denied").inc()
            DENIED.labels(tool, role).inc()
            raise ToolError("403 Forbidden")

        request.state.tool_role = role
        try:
            result = await func(*args, **kwargs)
        except Exception:
            CALLS.labels(tool, "error").inc()
            raise
        CALLS.labels(tool, "ok").inc()
        return result

    return invoke
