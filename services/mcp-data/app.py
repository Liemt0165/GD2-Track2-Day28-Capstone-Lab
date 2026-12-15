import os
from typing import Annotated, Literal

import httpx
import psycopg
from mcp.server.fastmcp import Context
from mcp.server.fastmcp.exceptions import ToolError
from pydantic import Field

from shared.mcp_service import mcp_app, mcp_server, requires_tool_role
from shared.postgres import connect

server = mcp_server("mcp-data")
Limit = Annotated[int, Field(ge=1, le=200)]
AccountId = Annotated[str, Field(pattern=r"^C-[0-9]+$")]
Segment = Literal["sme", "mid", "enterprise"]

DATASETS = {
    "crm.accounts": {
        "description": "Vietnamese customer accounts and current credit limits in VND.",
        "tools": ["read_crm"], "columns": ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"],
    },
    "erp.orders": {
        "description": "Source ERP orders and status, analyst/admin only.",
        "tools": ["read_erp"], "columns": ["id", "account_id", "amount_vnd", "status", "updated_at"],
    },
    "erp.credit_requests": {
        "description": "Source ERP credit requests, analyst/admin only.",
        "tools": ["read_erp"], "columns": ["id", "account_id", "requested_vnd", "reason", "status", "updated_at"],
    },
    "gold.account_facts": {
        "description": "Published customer-level order and credit aggregates.",
        "tools": ["query_gold"], "parameters": {"view": "account_facts", "account_id": "C-<number>"},
    },
    "gold.region_summary": {
        "description": "Published region-level aggregates.",
        "tools": ["query_gold"], "parameters": {"view": "region_summary"},
    },
    "lineage": {
        "description": "Recent OpenLineage events for pipeline steps.",
        "tools": ["get_lineage"],
    },
}


async def _rows(query, params):
    try:
        async with await connect() as connection:
            cursor = await connection.execute(query, params)
            return await cursor.fetchall()
    except psycopg.Error:
        raise ToolError("CRM/ERP database unavailable") from None


async def _pipeline(path, params=None):
    try:
        async with httpx.AsyncClient(
            base_url=os.environ.get("PIPELINE_URL", "http://pipeline:8000"),
            headers={"Authorization": "Bearer " + os.environ["PIPELINE_TOKEN"]},
            timeout=15,
        ) as client:
            response = await client.get(path, params=params)
            if response.status_code == 404:
                raise ToolError("The requested record or published dataset was not found")
            response.raise_for_status()
            return response.json()
    except (httpx.HTTPError, ValueError):
        raise ToolError("Pipeline API unavailable") from None


@server.tool()
@requires_tool_role
async def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Describe available datasets, tool names and fields. Pass an exact dataset name to narrow the result. All roles."""
    if name is None:
        return {"datasets": DATASETS}
    if name not in DATASETS:
        raise ToolError("Unknown dataset")
    return {"name": name, **DATASETS[name]}


@server.tool()
@requires_tool_role
async def read_crm(
    ctx: Context, account_id: AccountId | None = None,
    region: Annotated[str, Field(min_length=1, max_length=100)] | None = None,
    segment: Segment | None = None, limit: Limit = 20,
) -> dict:
    """Read current CRM customer details and credit limits in VND, with optional account, region and segment filters. Viewer, analyst or admin."""
    rows = await _rows(
        """
        SELECT id, display_name, region, segment, status, credit_vnd, updated_at
        FROM crm.accounts
        WHERE (%s::text IS NULL OR id = %s)
          AND (%s::text IS NULL OR region = %s)
          AND (%s::text IS NULL OR segment = %s)
        ORDER BY id LIMIT %s
        """,
        (account_id, account_id, region, region, segment, segment, limit),
    )
    return {"rows": rows}


@server.tool()
@requires_tool_role
async def read_erp(
    ctx: Context, account_id: AccountId | None = None,
    kind: Literal["orders", "credit_requests"] = "orders",
    status: Literal["draft", "confirmed", "paid", "submitted", "approved", "rejected"] | None = None,
    limit: Limit = 20,
) -> dict:
    """Read real ERP orders or credit requests, optionally filtered by account ID and status. Analyst/admin only."""
    if kind == "orders":
        fields = "id, account_id, amount_vnd, status, updated_at"
        statuses = {"draft", "confirmed", "paid"}
    else:
        fields = "id, account_id, requested_vnd, reason, status, updated_at"
        statuses = {"submitted", "approved", "rejected"}
    if status is not None and status not in statuses:
        raise ToolError("Status is not valid for the selected dataset")
    rows = await _rows(
        f"""
        SELECT {fields} FROM erp.{kind}
        WHERE (%s::text IS NULL OR account_id = %s)
          AND (%s::text IS NULL OR status = %s)
        ORDER BY updated_at DESC, id LIMIT %s
        """,
        (account_id, account_id, status, status, limit),
    )
    return {"kind": kind, "rows": rows}


@server.tool()
@requires_tool_role
async def query_gold(
    ctx: Context, view: Literal["account_facts", "region_summary"] = "account_facts",
    account_id: AccountId | None = None,
) -> dict:
    """Read published Gold with its gold_version. Use account_facts for a specific account and region_summary for all regions. Viewer, analyst or admin."""
    if view == "account_facts":
        if account_id is None:
            raise ToolError("account_id is required for account_facts")
        result = await _pipeline(f"/facts/{account_id}")
    else:
        if account_id is not None:
            raise ToolError("account_id applies only to account_facts")
        result = await _pipeline("/gold/region_summary")
    if not isinstance(result, dict) or result.get("gold_version") is None:
        raise ToolError("Pipeline response is missing gold_version")
    return result


@server.tool()
@requires_tool_role
async def get_lineage(ctx: Context, limit: Limit = 20) -> dict:
    """Read up to limit recent pipeline lineage events to explain the origin of Gold results. Viewer, analyst or admin."""
    result = await _pipeline("/lineage/events", params={"limit": limit})
    return result if isinstance(result, dict) else {"events": result}


app = mcp_app(server)
