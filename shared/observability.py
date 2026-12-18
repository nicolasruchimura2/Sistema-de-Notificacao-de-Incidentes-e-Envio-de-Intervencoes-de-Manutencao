"""
Módulo partilhado de observabilidade e tratamento estruturado de erros.

Fornece a todos os microsserviços:
- Logging estruturado em JSON (com serviço, instância e correlation_id)
- ContextVar para propagação transparente de X-Correlation-ID
- Middleware FastAPI que injeta X-Correlation-ID e X-Instance-Id nas respostas
- Exceções de domínio/serviço e handlers uniformes para erros estruturados
"""

from __future__ import annotations

import contextvars
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

# ContextVar partilhada no ciclo de vida de cada pedido/mensagem assíncrona
correlation_id_ctx: contextvars.ContextVar[str] = contextvars.ContextVar(
    "correlation_id", default=""
)


def get_correlation_id() -> str:
    """Obtém o correlation_id ativo no contexto atual (ou gera um novo)."""
    cid = correlation_id_ctx.get()
    if not cid:
        cid = str(uuid.uuid4())
        correlation_id_ctx.set(cid)
    return cid


class JsonLogFormatter(logging.Formatter):
    """Formata registos de log em JSON estruturado para fácil leitura e agregação."""

    def __init__(self, service_name: str, instance_id: str) -> None:
        super().__init__()
        self.service_name = service_name
        self.instance_id = instance_id

    def format(self, record: logging.LogRecord) -> str:
        log_entry: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service_name,
            "instance_id": self.instance_id,
            "logger": record.name,
            "correlation_id": correlation_id_ctx.get() or None,
            "message": record.getMessage(),
        }
        # Campos extra passados via logger.info("...", extra={"extra_data": {...}})
        extra_data = getattr(record, "extra_data", None)
        if isinstance(extra_data, dict):
            log_entry["data"] = extra_data
        if record.exc_info:
            log_entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_entry, ensure_ascii=False, default=str)


def configure_logging(service_name: str, instance_id: str, level: str = "INFO") -> None:
    """Configura o root logger para emitir logs JSON para stdout."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter(service_name, instance_id))

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    # Reduzir ruído excessivo de bibliotecas de terceiros
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("aiormq").setLevel(logging.WARNING)
    logging.getLogger("aio_pika").setLevel(logging.INFO)


class ServiceError(Exception):
    """Exceção base para erros de negócio ou infraestrutura com formato estruturado."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}
        self.headers = headers or {}


def build_error_payload(
    *,
    code: str,
    message: str,
    service_name: str,
    instance_id: str,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Constrói o corpo JSON padronizado para respostas de erro."""
    payload: dict[str, Any] = {
        "error": {
            "code": code,
            "message": message,
            "correlation_id": get_correlation_id(),
            "service": service_name,
            "instance_id": instance_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    }
    if details:
        payload["error"]["details"] = details
    return payload


class ObservabilityMiddleware(BaseHTTPMiddleware):
    """Propaga X-Correlation-ID e anexa X-Instance-Id e X-Service-Name em todas as respostas."""

    def __init__(self, app: FastAPI, service_name: str, instance_id: str) -> None:
        super().__init__(app)
        self.service_name = service_name
        self.instance_id = instance_id

    async def dispatch(self, request: Request, call_next):
        incoming_cid = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
        token = correlation_id_ctx.set(incoming_cid)
        try:
            response = await call_next(request)
            response.headers["X-Correlation-ID"] = incoming_cid
            response.headers["X-Instance-Id"] = self.instance_id
            response.headers["X-Service-Name"] = self.service_name
            return response
        finally:
            correlation_id_ctx.reset(token)


def register_observability(app: FastAPI, service_name: str, instance_id: str) -> None:
    """Regista middleware e handlers de erro estruturados numa aplicação FastAPI."""
    logger = logging.getLogger(service_name)
    app.add_middleware(
        ObservabilityMiddleware,
        service_name=service_name,
        instance_id=instance_id,
    )

    @app.exception_handler(ServiceError)
    async def service_error_handler(_request: Request, exc: ServiceError) -> JSONResponse:
        logger.warning(
            f"ServiceError [{exc.code}]: {exc.message}",
            extra={"extra_data": {"status_code": exc.status_code, "details": exc.details}},
        )
        return JSONResponse(
            status_code=exc.status_code,
            content=build_error_payload(
                code=exc.code,
                message=exc.message,
                service_name=service_name,
                instance_id=instance_id,
                details=exc.details,
            ),
            headers={
                **exc.headers,
                "X-Correlation-ID": get_correlation_id(),
                "X-Instance-Id": instance_id,
                "X-Service-Name": service_name,
            },
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=build_error_payload(
                code="VALIDATION_ERROR",
                message="Request payload or parameters failed validation.",
                service_name=service_name,
                instance_id=instance_id,
                details={"errors": exc.errors()},
            ),
            headers={
                "X-Correlation-ID": get_correlation_id(),
                "X-Instance-Id": instance_id,
                "X-Service-Name": service_name,
            },
        )

    @app.exception_handler(Exception)
    async def unhandled_error_handler(_request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled internal error")
        return JSONResponse(
            status_code=500,
            content=build_error_payload(
                code="INTERNAL_SERVER_ERROR",
                message="An unexpected internal error occurred.",
                service_name=service_name,
                instance_id=instance_id,
                details={"type": type(exc).__name__},
            ),
            headers={
                "X-Correlation-ID": get_correlation_id(),
                "X-Instance-Id": instance_id,
                "X-Service-Name": service_name,
            },
        )
