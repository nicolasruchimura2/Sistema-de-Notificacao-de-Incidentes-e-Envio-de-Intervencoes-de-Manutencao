"""Testes unitários de controlo de privilégios no registo (POST /api/users) com RS256."""

from __future__ import annotations

import uuid

import pytest
from fastapi.security import HTTPAuthorizationCredentials

from conftest import import_service_module
from shared.auth import create_access_token, generate_rsa_key_material
from shared.observability import ServiceError


@pytest.fixture(scope="module")
def rsa_keys():
    return generate_rsa_key_material()


@pytest.fixture
def users_mods():
    schemas = import_service_module("users_service", "app.schemas")
    routes = import_service_module("users_service", "app.routes")
    return schemas, routes


def _creds_for(role: str, rsa_keys) -> HTTPAuthorizationCredentials:
    token = create_access_token(
        user_id=uuid.uuid4(),
        role=role,
        email=f"{role.lower()}@estga.pt",
        private_key_pem=rsa_keys.private_key_pem,
        kid=rsa_keys.kid,
    )
    return HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)


def test_public_registration_allows_campus_user_only(users_mods, rsa_keys):
    schemas, routes = users_mods
    routes.validate_registration_authorization(
        schemas.UserRole.CAMPUS_USER, None, public_key=rsa_keys.public_key_pem
    )

    for privileged in (schemas.UserRole.TECHNICIAN, schemas.UserRole.ADMIN):
        with pytest.raises(ServiceError) as exc:
            routes.validate_registration_authorization(
                privileged, None, public_key=rsa_keys.public_key_pem
            )
        assert exc.value.status_code == 403
        assert exc.value.code == "ADMIN_REQUIRED_FOR_PRIVILEGED_ROLE"


def test_non_admin_cannot_create_privileged_roles(users_mods, rsa_keys):
    schemas, routes = users_mods
    campus_creds = _creds_for("CAMPUS_USER", rsa_keys)
    tech_creds = _creds_for("TECHNICIAN", rsa_keys)

    with pytest.raises(ServiceError) as exc1:
        routes.validate_registration_authorization(
            schemas.UserRole.TECHNICIAN,
            campus_creds,
            public_key=rsa_keys.public_key_pem,
        )
    assert exc1.value.status_code == 403

    with pytest.raises(ServiceError) as exc2:
        routes.validate_registration_authorization(
            schemas.UserRole.ADMIN,
            tech_creds,
            public_key=rsa_keys.public_key_pem,
        )
    assert exc2.value.status_code == 403


def test_admin_can_create_all_roles(users_mods, rsa_keys):
    schemas, routes = users_mods
    admin_creds = _creds_for("ADMIN", rsa_keys)
    for role in (
        schemas.UserRole.CAMPUS_USER,
        schemas.UserRole.TECHNICIAN,
        schemas.UserRole.ADMIN,
    ):
        routes.validate_registration_authorization(
            role, admin_creds, public_key=rsa_keys.public_key_pem
        )


def test_internal_service_key_validation(users_mods):
    _, routes = users_mods
    assert routes.is_valid_internal_service_key("secret-123", "secret-123") is True
    assert routes.is_valid_internal_service_key("wrong", "secret-123") is False
    assert routes.is_valid_internal_service_key(None, "secret-123") is False
    assert routes.is_valid_internal_service_key("", "secret-123") is False
