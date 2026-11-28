# Tratamento padronizado de exceções da API.

import logging
from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from shared.api.errors import (
    APIError,
    ErrorCode,
    ErrorDetail,
    ErrorResponse,
    ERROR_MESSAGES,
)

from shared.observability.context import (
    REQUEST_ID_HEADER,
    get_request_context,
    resolve_request_id,
)

# Logger

logger = logging.getLogger(__name__)

# Funções auxiliares

def get_request_id(request: Request) -> str:
    request_id = getattr(
        request.state,
        "request_id",
        None,
    )

    if not request_id:
        context = get_request_context()

        request_id = (
            context.request_id
            or resolve_request_id(
                request.headers.get(
                    REQUEST_ID_HEADER
                )
            )
        )

        request.state.request_id = request_id

    return request_id

def build_error_response(
    request: Request,
    error: APIError,
) -> JSONResponse:
    request_id = get_request_id(request)

    response = error.to_response(request_id)

    return JSONResponse(
        status_code=error.status_code,
        content=response.model_dump(
            mode="json",
            exclude_none=True,
        ),
        headers={
            REQUEST_ID_HEADER: request_id,
        },
    )

# Handlers

async def api_error_handler(
    request: Request,
    exc: APIError,
) -> JSONResponse:
    return build_error_response(request, exc)

async def validation_error_handler(
    request: Request,
    exc: RequestValidationError,
) -> JSONResponse:
    return build_error_response(
        request,
        APIError(ErrorCode.VALIDATION_ERROR),
    )

async def unexpected_error_handler(
    request: Request,
    exc: Exception,
) -> JSONResponse:
    request_id = get_request_id(request)

    logger.error(
        "Unexpected application error",
        extra={
            "request_id": request_id,
            "exception_type": type(exc).__name__,
        },
    )

    return build_error_response(
        request,
        APIError(ErrorCode.INTERNAL_SERVER_ERROR),
    )

async def http_exception_handler(
    request: Request,
    exc: StarletteHTTPException,
) -> JSONResponse:
    status_code = exc.status_code

    if status_code == HTTPStatus.NOT_FOUND:
        response = build_error_response(
            request,
            APIError(ErrorCode.ROUTE_NOT_FOUND),
        )

    elif status_code == HTTPStatus.METHOD_NOT_ALLOWED:
        response = build_error_response(
            request,
            APIError(ErrorCode.METHOD_NOT_ALLOWED),
        )

    elif status_code == HTTPStatus.UNPROCESSABLE_ENTITY:
        response = build_error_response(
            request,
            APIError(ErrorCode.VALIDATION_ERROR),
        )

    elif 400 <= status_code < 500:
        request_id = get_request_id(request)

        error_response = ErrorResponse(
            error=ErrorDetail(
                code=ErrorCode.HTTP_ERROR,
                message=ERROR_MESSAGES[ErrorCode.HTTP_ERROR],
            ),
            request_id=request_id,
        )

        response = JSONResponse(
            status_code=status_code,
            content=error_response.model_dump(
                mode="json",
                exclude_none=True,
            ),
            headers={
                REQUEST_ID_HEADER: request_id,
            },
        )

    else:
        return await unexpected_error_handler(request, exc)

    if exc.headers:
        allowed_headers = {
            "allow",
            "www-authenticate",
            "retry-after",
        }

        for name, value in exc.headers.items():
            if name.lower() in allowed_headers:
                response.headers[name] = value

    return response

# Registro

def register_exception_handlers(app: FastAPI) -> None:
    app.exception_handler(APIError)(
        api_error_handler
    )

    app.exception_handler(RequestValidationError)(
        validation_error_handler
    )

    app.exception_handler(StarletteHTTPException)(
        http_exception_handler
    )

    app.exception_handler(Exception)(
        unexpected_error_handler
    )