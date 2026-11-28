# Middleware ASGI: X-Request-Id e registro de cada requisição.

from starlette.datastructures import (
    Headers,
    MutableHeaders,
)

from starlette.types import (
    ASGIApp,
    Message,
    Receive,
    Scope,
    Send,
)

from shared.observability.context import (
    REQUEST_ID_HEADER,
    request_context,
    resolve_request_id,
)


class RequestContextMiddleware:
    """Manage request-scoped identifiers for HTTP requests."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:

        if scope["type"] != "http":
            await self.app(
                scope,
                receive,
                send,
            )
            return

        headers = Headers(scope=scope)

        request_id = resolve_request_id(
            headers.get(REQUEST_ID_HEADER)
        )

        state = scope.setdefault("state", {})

        state["request_id"] = request_id

        async def send_with_request_id(
            message: Message,
        ) -> None:

            if message["type"] == "http.response.start":
                response_headers = MutableHeaders(
                    scope=message
                )

                response_headers[
                    REQUEST_ID_HEADER
                ] = request_id

            await send(message)

        with request_context(request_id):
            await self.app(
                scope,
                receive,
                send_with_request_id,
            )