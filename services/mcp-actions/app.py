from hashlib import sha256
from typing import Annotated

import psycopg
from mcp.server.fastmcp import Context
from mcp.server.fastmcp.exceptions import ToolError
from pydantic import Field
from typing_extensions import TypedDict

from shared.mcp_service import mcp_app, mcp_server, requires_tool_role
from shared.postgres import connect

server = mcp_server("mcp-actions")


class CreditRequest(TypedDict):
    request_id: str
    status: str
    created: bool
    idempotent_replay: bool


@server.tool()
@requires_tool_role
async def create_credit_request(
    ctx: Context,
    account_id: Annotated[str, Field(pattern=r"^C-[0-9]+$")],
    requested_vnd: Annotated[int, Field(strict=True, gt=0, le=5_000_000_000)],
    reason: Annotated[str, Field(min_length=1)],
    idempotency_key: Annotated[str, Field(min_length=8, max_length=80)],
) -> CreditRequest:
    """Submit a credit increase request after human approval. Use the same idempotency key to retry the same account, amount and reason. Analyst/admin only."""
    reason = reason.strip()
    if not reason or not idempotency_key.strip():
        raise ToolError("A nonempty reason and idempotency key are required")

    digest = sha256(idempotency_key.encode()).digest()
    request_id = f"R-{int.from_bytes(digest[:16], 'big')}"
    try:
        async with await connect() as connection:
            cursor = await connection.execute(
                """
                INSERT INTO erp.credit_requests
                    (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%s, %s, %s, %s, 'submitted', %s, CURRENT_TIMESTAMP)
                ON CONFLICT DO NOTHING
                RETURNING id, status
                """,
                (request_id, account_id, requested_vnd, reason, idempotency_key),
            )
            row = await cursor.fetchone()
            created = row is not None
            if not created:
                cursor = await connection.execute(
                    """
                    SELECT id, status, account_id, requested_vnd, reason
                    FROM erp.credit_requests WHERE idempotency_key = %s
                    """,
                    (idempotency_key,),
                )
                row = await cursor.fetchone()
                # A retry may contend on both the derived primary key and the
                # idempotency key. Read by idempotency key to rule out an ID collision.
                if row is None:
                    raise ToolError("Derived request ID conflicts with an existing request")
                if (row["account_id"], row["requested_vnd"], row["reason"]) != (
                    account_id, requested_vnd, reason
                ):
                    raise ToolError("Idempotency key conflicts with an existing request")
    except psycopg.errors.ForeignKeyViolation:
        raise ToolError("Account does not exist") from None
    except psycopg.Error:
        raise ToolError("ERP database could not submit the request") from None

    return {
        "request_id": row["id"], "status": row["status"],
        "created": created, "idempotent_replay": not created,
    }


app = mcp_app(server)
