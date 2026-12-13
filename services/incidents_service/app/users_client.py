"""
Cliente REST resiliente para comunicação Incidents Service -> Users Service.

Mecanismos de tolerância a falhas implementados:
1. Timeouts explícitos de ligação e leitura (httpx.Timeout)
2. Retries com Exponential Backoff + Jitter para falhas transitórias (rede/5xx)
3. Cache local com TTL usada como fallback degradado se o Users Service cair
4. Propagação de X-Correlation-ID para rastreabilidade ponta-a-ponta
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
import uuid
from dataclasses import dataclass

import httpx
from fastapi import status

from app.config import settings
from shared.observability import ServiceError, get_correlation_id

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class UserInfo:
    """Dados essenciais de um utilizador obtidos do Users Service."""

    id: uuid.UUID
    name: str
    email: str
    role: str


@dataclass
class _CacheEntry:
    user: UserInfo
    expires_at: float


class UsersClient:
    """Cliente HTTP assíncrono com retry/backoff e fallback por cache TTL."""

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None
        self._cache: dict[uuid.UUID, _CacheEntry] = {}

    async def start(self) -> None:
        timeout = httpx.Timeout(
            connect=min(1.5, settings.users_client_timeout_seconds),
            read=settings.users_client_timeout_seconds,
            write=settings.users_client_timeout_seconds,
            pool=settings.users_client_timeout_seconds,
        )
        self._client = httpx.AsyncClient(
            base_url=settings.users_service_url.rstrip("/"),
            timeout=timeout,
        )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _put_cache(self, user: UserInfo) -> None:
        self._cache[user.id] = _CacheEntry(
            user=user,
            expires_at=time.monotonic() + settings.users_cache_ttl_seconds,
        )

    def _get_valid_cache(self, user_id: uuid.UUID) -> UserInfo | None:
        entry = self._cache.get(user_id)
        if entry is None:
            return None
        if time.monotonic() <= entry.expires_at:
            return entry.user
        # Entrada expirada: remove da cache
        self._cache.pop(user_id, None)
        return None

    async def get_user(self, user_id: uuid.UUID) -> tuple[UserInfo, bool]:
        """
        Obtém um utilizador pelo UUID.

        Retorna `(UserInfo, from_cache_fallback)`.
        - Em operação normal: consulta o Users Service (consistência forte) e atualiza a cache.
        - Se o Users Service devolver 404: falha imediatamente sem retry (não é erro transitório).
        - Se o Users Service estiver indisponível após retries: usa cache TTL como fallback
          degradado (se existir); caso contrário devolve 503 estruturado.
        """
        if self._client is None:
            await self.start()
        assert self._client is not None

        max_attempts = max(1, settings.users_client_max_retries)
        headers = {
            "X-Correlation-ID": get_correlation_id(),
            "X-Internal-Service-Key": settings.internal_service_key,
        }
        last_error: str = ""

        for attempt in range(1, max_attempts + 1):
            try:
                response = await self._client.get(f"/{user_id}", headers=headers)

                if response.status_code == 200:
                    data = response.json()
                    user = UserInfo(
                        id=uuid.UUID(data["id"]),
                        name=data["name"],
                        email=data["email"],
                        role=data["role"],
                    )
                    self._put_cache(user)
                    return user, False

                if response.status_code == 404:
                    # 404 é definitivo — remove eventual entrada obsoleta e não repete
                    self._cache.pop(user_id, None)
                    raise ServiceError(
                        status_code=status.HTTP_404_NOT_FOUND,
                        code="USER_NOT_FOUND",
                        message=f"O utilizador '{user_id}' não existe no Users Service.",
                        details={"user_id": str(user_id)},
                    )

                # Erros 5xx são tratados como falhas transitórias elegíveis a retry
                last_error = f"HTTP {response.status_code}"
                logger.warning(
                    "Users Service devolveu erro transitório",
                    extra={
                        "extra_data": {
                            "attempt": attempt,
                            "max_attempts": max_attempts,
                            "status_code": response.status_code,
                            "user_id": str(user_id),
                        }
                    },
                )

            except ServiceError:
                raise
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "Falha de rede/timeout ao contactar Users Service",
                    extra={
                        "extra_data": {
                            "attempt": attempt,
                            "max_attempts": max_attempts,
                            "error": last_error,
                            "user_id": str(user_id),
                        }
                    },
                )

            if attempt < max_attempts:
                # Exponential backoff com jitter (0.2s, 0.4s, ...)
                backoff = (0.2 * (2 ** (attempt - 1))) + random.uniform(0.02, 0.1)
                await asyncio.sleep(backoff)

        # Todas as tentativas falharam: tentar fallback degradado via cache TTL
        cached = self._get_valid_cache(user_id)
        if cached is not None:
            logger.warning(
                "MODO DEGRADADO: Users Service indisponível; a usar utilizador em cache TTL.",
                extra={
                    "extra_data": {
                        "user_id": str(user_id),
                        "role": cached.role,
                        "last_error": last_error,
                    }
                },
            )
            return cached, True

        logger.error(
            "Users Service indisponível e utilizador ausente da cache de fallback.",
            extra={"extra_data": {"user_id": str(user_id), "last_error": last_error}},
        )
        raise ServiceError(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            code="USERS_SERVICE_UNAVAILABLE",
            message=(
                "Não foi possível validar o utilizador porque o Users Service está "
                "temporariamente indisponível e não existe entrada válida em cache."
            ),
            details={
                "user_id": str(user_id),
                "attempts": max_attempts,
                "last_error": last_error,
            },
        )


users_client = UsersClient()
