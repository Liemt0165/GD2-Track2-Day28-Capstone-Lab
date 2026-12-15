import os
from typing import Annotated, Literal

import httpx
from mcp.server.fastmcp import Context
from mcp.server.fastmcp.exceptions import ToolError
from pydantic import Field
from typing_extensions import TypedDict

from shared.mcp_service import mcp_app, mcp_server, requires_tool_role
from shared.permissions import DOCUMENT_ROLES

server = mcp_server("mcp-knowledge")
Category = Literal["credit", "order", "data", "ops", "privacy", "agent", "vendor"]


class Document(TypedDict):
    doc_id: str
    title: str
    category: Category
    min_role: Literal["viewer", "analyst", "admin"]
    content: str


class SearchHit(Document):
    score: float


class SearchResult(TypedDict):
    documents: list[SearchHit]


def _document_filter(ctx, **matches):
    role = ctx.request_context.request.state.tool_role
    conditions = [{"key": "min_role", "match": {"any": DOCUMENT_ROLES[role]}}]
    conditions.extend(
        {"key": key, "match": {"value": value}} for key, value in matches.items() if value is not None
    )
    return {"must": conditions}


def _document(payload):
    doc_id = payload.get("doc_id") or payload["id"]
    return {
        "doc_id": doc_id,
        "title": payload["title"],
        "category": payload["category"],
        "min_role": payload["min_role"],
        "content": payload["content"],
    }


async def _embedding(client, query):
    try:
        url = os.environ.get("LITELLM_URL", "http://litellm:4000")
        response = await client.post(
            f"{url}/v1/embeddings",
            headers={"Authorization": "Bearer " + os.environ["LITELLM_API_KEY"]},
            json={"model": "embed", "input": [query]},
        )
        response.raise_for_status()
        vector = response.json()["data"][0]["embedding"]
        if len(vector) != 384:
            raise ToolError("Expected a 384-dimensional embedding")
        return vector
    except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError):
        raise ToolError("Embedding API unavailable or returned invalid data") from None


async def _qdrant(client, operation, body):
    try:
        url = os.environ.get("QDRANT_URL", "http://qdrant:6333")
        response = await client.post(
            f"{url}/collections/docs/points/{operation}",
            headers={"api-key": os.environ["QDRANT_API_KEY"]},
            json={"with_payload": True, "with_vector": False, **body},
        )
        response.raise_for_status()
        return response.json()["result"]["points"]
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        raise ToolError("Document index unavailable or returned invalid data") from None


@server.tool()
@requires_tool_role
async def search_documents(
    ctx: Context,
    query: Annotated[str, Field(min_length=1, max_length=4000)],
    top_k: Annotated[int, Field(ge=1, le=20)] = 4,
    category: Category | None = None,
) -> SearchResult:
    """Search internal policy documents by meaning and optional category. Cite doc_id in answers. All roles, within their document access tier."""
    query = query.strip()
    if not query:
        raise ToolError("Query must not be blank")
    async with httpx.AsyncClient(timeout=20) as client:
        embedding = await _embedding(client, query)
        points = await _qdrant(client, "query", {
            "query": embedding, "limit": top_k, "filter": _document_filter(ctx, category=category),
        })
    return {"documents": [
        {**_document(point["payload"]), "score": point["score"]} for point in points
    ]}


@server.tool()
@requires_tool_role
async def get_document(
    ctx: Context, doc_id: Annotated[str, Field(pattern=r"^DOC-[A-Z0-9]+-[0-9]+$")],
) -> Document:
    """Read a specific policy by its exact doc_id. All roles, within their document access tier."""
    async with httpx.AsyncClient(timeout=10) as client:
        points = await _qdrant(client, "scroll", {
            "limit": 1, "filter": _document_filter(ctx, doc_id=doc_id),
        })
    if not points:
        raise ToolError("Document not found")
    return _document(points[0]["payload"])


app = mcp_app(server)
