"""Testes unitários dos helpers de Optimistic Concurrency Control (If-Match / expected_version)."""

from __future__ import annotations

import pytest

from conftest import import_service_module
from shared.observability import ServiceError


@pytest.fixture
def routes_mod():
    return import_service_module("incidents_service", "app.routes")


@pytest.mark.parametrize(
    ("raw_header", "expected"),
    [
        ('"1"', 1),
        ("2", 2),
        ('W/"7"', 7),
        (" '12' ", 12),
        (None, None),
    ],
)
def test_parse_if_match_valid(routes_mod, raw_header, expected):
    assert routes_mod._parse_if_match(raw_header) == expected


@pytest.mark.parametrize("bad_header", ['"0"', "-3", '"abc"', "W/invalid"])
def test_parse_if_match_invalid(routes_mod, bad_header):
    with pytest.raises(ServiceError) as exc:
        routes_mod._parse_if_match(bad_header)
    assert exc.value.status_code == 400
    assert exc.value.code == "INVALID_IF_MATCH_HEADER"


def test_resolve_expected_version_sources(routes_mod):
    assert routes_mod._resolve_expected_version(3, None) == 3
    assert routes_mod._resolve_expected_version(None, '"4"') == 4
    assert routes_mod._resolve_expected_version(5, '"5"') == 5


def test_resolve_expected_version_conflicts_and_missing(routes_mod):
    with pytest.raises(ServiceError) as exc:
        routes_mod._resolve_expected_version(2, '"3"')
    assert exc.value.status_code == 400
    assert exc.value.code == "CONFLICTING_VERSION_PARAMETERS"

    with pytest.raises(ServiceError) as exc:
        routes_mod._resolve_expected_version(None, None)
    assert exc.value.status_code == 400
    assert exc.value.code == "MISSING_EXPECTED_VERSION"
