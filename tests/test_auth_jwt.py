"""Testes unitários para PBKDF2, JWT assimétrico RS256 e JWKSVerifier (shared/auth.py)."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import jwt
import pytest

from shared.auth import (
    JWKSVerifier,
    create_access_token,
    decode_access_token,
    generate_rsa_key_material,
    hash_password,
    verify_password,
)
from shared.observability import ServiceError


@pytest.fixture(scope="module")
def rsa_keys():
    return generate_rsa_key_material()


def test_password_hashing_and_verification():
    hashed = hash_password("Campus2026!")
    assert hashed.startswith("pbkdf2_sha256$")
    assert verify_password("Campus2026!", hashed) is True
    assert verify_password("Errada123!", hashed) is False
    assert verify_password("Campus2026!", "formato-invalido") is False


def test_password_salts_are_unique():
    h1 = hash_password("MesmaPassword1!")
    h2 = hash_password("MesmaPassword1!")
    assert h1 != h2
    assert verify_password("MesmaPassword1!", h1) is True
    assert verify_password("MesmaPassword1!", h2) is True


def test_jwt_rs256_create_and_decode_roundtrip(rsa_keys):
    uid = uuid.uuid4()
    token = create_access_token(
        user_id=uid,
        role="TECHNICIAN",
        email="carlos@ua.pt",
        private_key_pem=rsa_keys.private_key_pem,
        kid=rsa_keys.kid,
        expires_minutes=30,
    )
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "RS256"
    assert header["kid"] == rsa_keys.kid

    actor = decode_access_token(token, public_key=rsa_keys.public_key_pem)
    assert actor.user_id == uid
    assert actor.role == "TECHNICIAN"
    assert actor.email == "carlos@ua.pt"


def test_jwt_rs256_rejects_wrong_public_key(rsa_keys):
    other_keys = generate_rsa_key_material()
    token = create_access_token(
        user_id=uuid.uuid4(),
        role="ADMIN",
        email="admin@ua.pt",
        private_key_pem=rsa_keys.private_key_pem,
        kid=rsa_keys.kid,
    )
    with pytest.raises(ServiceError) as exc_info:
        decode_access_token(token, public_key=other_keys.public_key_pem)
    assert exc_info.value.status_code == 401
    assert exc_info.value.code == "INVALID_TOKEN"


def test_jwt_rs256_rejects_expired_token(rsa_keys):
    now = datetime.now(timezone.utc)
    expired_payload = {
        "sub": str(uuid.uuid4()),
        "role": "CAMPUS_USER",
        "email": "exp@ua.pt",
        "iss": "campus-users-service",
        "iat": int((now - timedelta(hours=2)).timestamp()),
        "exp": int((now - timedelta(hours=1)).timestamp()),
    }
    token = jwt.encode(
        expired_payload,
        rsa_keys.private_key_pem,
        algorithm="RS256",
        headers={"kid": rsa_keys.kid},
    )
    with pytest.raises(ServiceError) as exc_info:
        decode_access_token(token, public_key=rsa_keys.public_key_pem)
    assert exc_info.value.status_code == 401
    assert exc_info.value.code == "TOKEN_EXPIRED"


async def test_jwks_verifier_offline_and_rejects_hs256(rsa_keys):
    verifier = JWKSVerifier("http://offline.invalid/.well-known/jwks.json")
    loaded = verifier.load_keys_from_jwks_dict({"keys": [rsa_keys.jwk]})
    assert loaded == 1
    assert rsa_keys.jwk["kty"] == "RSA"
    assert rsa_keys.jwk["alg"] == "RS256"

    uid = uuid.uuid4()
    token = create_access_token(
        user_id=uid,
        role="ADMIN",
        email="amina@estga.pt",
        private_key_pem=rsa_keys.private_key_pem,
        kid=rsa_keys.kid,
    )
    actor = await verifier.verify_token(token)
    assert actor.user_id == uid
    assert actor.role == "ADMIN"

    # Ataque de algorithm confusion (HS256) deve ser rejeitado imediatamente
    forged_hs256 = jwt.encode(
        {
            "sub": str(uid),
            "role": "ADMIN",
            "email": "amina@estga.pt",
            "iss": "campus-users-service",
            "iat": int(datetime.now(timezone.utc).timestamp()),
            "exp": int((datetime.now(timezone.utc) + timedelta(hours=1)).timestamp()),
        },
        "some-symmetric-secret-32-bytes-long",
        algorithm="HS256",
        headers={"kid": rsa_keys.kid},
    )
    with pytest.raises(ServiceError) as exc_info:
        await verifier.verify_token(forged_hs256)
    assert exc_info.value.status_code == 401
    assert exc_info.value.code == "INVALID_TOKEN"
