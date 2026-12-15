import hmac

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route


async def health(request: Request) -> Response:
    return JSONResponse({"status": "ok"})


async def metrics(request: Request) -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


def operational_routes():
    return [Route("/health", health), Route("/metrics", metrics)]


class RequireServiceToken:
    def __init__(self, app, token, path):
        self.app = app
        self.token = token.encode()
        self.path = path

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"] == self.path:
            request = Request(scope)
            parts = request.headers.get("authorization", "").split()
            valid = (
                self.token and len(parts) == 2 and parts[0].lower() == "bearer"
                and hmac.compare_digest(parts[1].encode(), self.token)
            )
            if not valid:
                response = JSONResponse(
                    {"error": "Bearer token required"}, status_code=401,
                    headers={"WWW-Authenticate": "Bearer"},
                )
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)
