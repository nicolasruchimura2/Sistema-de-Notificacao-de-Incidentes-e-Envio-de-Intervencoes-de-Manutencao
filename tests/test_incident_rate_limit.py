"""Testes unitários do rate limit por utilizador na criação de incidentes (anti-spam)."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest

from conftest import import_service_module
from shared.observability import ServiceError


@pytest.fixture
def routes_mod():
    return import_service_module("incidents_service", "app.routes")


class _FakeResult:
    def __init__(self, row):
        self._row = row

    def one(self):
        return self._row


class _FakeSession:
    """Devolve sempre a mesma linha (count, oldest) e regista os statements executados."""

    def __init__(self, count: int, oldest: datetime | None):
        self._row = (count, oldest)
        self.statements: list = []

    async def execute(self, stmt):
        self.statements.append(stmt)
        return _FakeResult(self._row)


def test_retry_after_rounds_up_and_has_minimum(routes_mod):
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    oldest = now - timedelta(seconds=100.2)
    assert routes_mod._retry_after_seconds(oldest, now, 600) == 500
    assert routes_mod._retry_after_seconds(now - timedelta(seconds=600), now, 600) == 1


async def test_below_limit_takes_lock_then_allows(routes_mod, monkeypatch):
    monkeypatch.setattr(routes_mod.settings, "incident_create_limit", 20)
    db = _FakeSession(count=19, oldest=datetime.now(timezone.utc))

    await routes_mod._enforce_create_rate_limit(db, uuid.uuid4())

    assert len(db.statements) == 2
    assert "pg_advisory_xact_lock" in str(db.statements[0])


async def test_at_limit_returns_429_with_retry_after(routes_mod, monkeypatch):
    monkeypatch.setattr(routes_mod.settings, "incident_create_limit", 20)
    monkeypatch.setattr(routes_mod.settings, "incident_create_window_seconds", 600)
    oldest = datetime.now(timezone.utc) - timedelta(seconds=60)
    db = _FakeSession(count=20, oldest=oldest)

    with pytest.raises(ServiceError) as exc:
        await routes_mod._enforce_create_rate_limit(db, uuid.uuid4())

    err = exc.value
    assert err.status_code == 429
    assert err.code == "RATE_LIMIT_EXCEEDED"
    assert err.details["limit"] == 20
    assert 530 <= err.details["retry_after_seconds"] <= 540
    assert err.headers["Retry-After"] == str(err.details["retry_after_seconds"])


async def test_limit_zero_disables_check(routes_mod, monkeypatch):
    monkeypatch.setattr(routes_mod.settings, "incident_create_limit", 0)
    db = _FakeSession(count=999, oldest=datetime.now(timezone.utc))

    await routes_mod._enforce_create_rate_limit(db, uuid.uuid4())

    assert db.statements == []


async def test_user_id_is_bound_parameter_not_sql_text(routes_mod, monkeypatch):
    from sqlalchemy.dialects import postgresql

    monkeypatch.setattr(routes_mod.settings, "incident_create_limit", 20)
    user_id = uuid.uuid4()
    db = _FakeSession(count=0, oldest=None)

    await routes_mod._enforce_create_rate_limit(db, user_id)

    for stmt in db.statements:
        compiled = stmt.compile(dialect=postgresql.dialect())
        assert str(user_id) not in str(compiled)
