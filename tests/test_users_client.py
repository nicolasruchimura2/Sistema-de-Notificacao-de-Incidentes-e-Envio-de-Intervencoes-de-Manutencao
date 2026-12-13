"""Testes unitários do UsersClient (retries com backoff, 404 imediato e fallback Cache TTL)."""

from __future__ import annotations

import uuid

import httpx
import pytest

from conftest import import_service_module
from shared.observability import ServiceError


@pytest.fixture
def users_client_mod():
    return import_service_module("incidents_service", "app.users_client")


async def test_users_client_success_and_fallback_cache(users_client_mod):
    uid = uuid.uuid4()
    mode = {"down": False}
    call_count = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        call_count["n"] += 1
        if mode["down"]:
            raise httpx.ConnectError("Users Service offline", request=request)
        return httpx.Response(
            200,
            json={
                "id": str(uid),
                "name": "Ana",
                "email": "ana@ua.pt",
                "role": "CAMPUS_USER",
            },
        )

    client = users_client_mod.UsersClient()
    client._client = httpx.AsyncClient(
        base_url="http://users-service:8000",
        transport=httpx.MockTransport(handler),
    )

    try:
        # 1. Consulta normal (live) aquece a cache
        user, from_cache = await client.get_user(uid)
        assert user.id == uid
        assert user.role == "CAMPUS_USER"
        assert from_cache is False

        # 2. Users Service cai -> após retries devolve entrada da cache em modo degradado
        mode["down"] = True
        user_fb, from_cache_fb = await client.get_user(uid)
        assert user_fb.id == uid
        assert from_cache_fb is True
        assert call_count["n"] >= 2

        # 3. Utilizador desconhecido (ausente da cache) -> 503 estruturado
        with pytest.raises(ServiceError) as exc:
            await client.get_user(uuid.uuid4())
        assert exc.value.status_code == 503
        assert exc.value.code == "USERS_SERVICE_UNAVAILABLE"
    finally:
        await client.close()


async def test_users_client_404_does_not_retry(users_client_mod):
    uid = uuid.uuid4()
    attempts = {"n": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        return httpx.Response(404, json={"error": {"code": "USER_NOT_FOUND"}})

    client = users_client_mod.UsersClient()
    client._client = httpx.AsyncClient(
        base_url="http://users-service:8000",
        transport=httpx.MockTransport(handler),
    )
    try:
        with pytest.raises(ServiceError) as exc:
            await client.get_user(uid)
        assert exc.value.status_code == 404
        assert attempts["n"] == 1
    finally:
        await client.close()


async def test_users_client_recovers_after_transient_503(users_client_mod):
    uid = uuid.uuid4()
    attempts = {"n": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] == 1:
            return httpx.Response(503, json={"error": "temporary"})
        return httpx.Response(
            200,
            json={
                "id": str(uid),
                "name": "Carlos",
                "email": "carlos@ua.pt",
                "role": "TECHNICIAN",
            },
        )

    client = users_client_mod.UsersClient()
    client._client = httpx.AsyncClient(
        base_url="http://users-service:8000",
        transport=httpx.MockTransport(handler),
    )
    try:
        user, from_cache = await client.get_user(uid)
        assert user.role == "TECHNICIAN"
        assert from_cache is False
        assert attempts["n"] == 2
    finally:
        await client.close()
