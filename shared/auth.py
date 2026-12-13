"""
Módulo partilhado de autenticação assimétrica (PBKDF2-HMAC-SHA256 + JWT RS256 / JWKS).

Arquitetura de segurança:
- Apenas o `users-service` detém a chave privada RSA-2048 (persistida em volume isolado).
- O `users-service` expõe a chave pública em formato padrão RFC 7517 (`/.well-known/jwks.json`).
- `incidents-service` e `notifications-service` obtêm a chave pública via JWKS com cache
  em memória, validando tokens RS256 de forma autónoma mesmo durante falhas do `users-service`.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import secrets
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import status
from jwt.algorithms import RSAAlgorithm

from shared.observability import ServiceError

logger = logging.getLogger(__name__)

PBKDF2_ITERATIONS = 100_000
JWT_ALGORITHM = "RS256"
JWT_ISSUER = "campus-users-service"


@dataclass(frozen=True)
class AuthenticatedActor:
    """Identidade criptograficamente verificada extraída de um JWT RS256 válido."""

    user_id: uuid.UUID
    role: str
    email: str


@dataclass(frozen=True)
class RSAKeyMaterial:
    """Par de chaves RSA-2048 + metadados JWKS (RFC 7517) usados pelo emissor."""

    private_key_pem: str
    public_key_pem: str
    kid: str
    jwk: dict[str, Any]


def hash_password(plain_password: str) -> str:
    """Gera hash seguro PBKDF2-HMAC-SHA256 no formato `pbkdf2_sha256$<iter>$<salt>$<hash>`."""
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac(
        "sha256",
        plain_password.encode("utf-8"),
        salt.encode("utf-8"),
        PBKDF2_ITERATIONS,
    )
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt}${dk.hex()}"


def verify_password(plain_password: str, stored_hash: str) -> bool:
    """Valida a password em tempo constante contra o hash armazenado."""
    try:
        scheme, iter_str, salt, expected_hex = stored_hash.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        iterations = int(iter_str)
    except ValueError:
        return False

    dk = hashlib.pbkdf2_hmac(
        "sha256",
        plain_password.encode("utf-8"),
        salt.encode("utf-8"),
        iterations,
    )
    return hmac.compare_digest(dk.hex(), expected_hex)


def build_rsa_key_material(private_key_pem: str) -> RSAKeyMaterial:
    """Constrói `RSAKeyMaterial` (chave pública PEM, `kid` determinístico e JWK) a partir da PEM privada."""
    private_key = serialization.load_pem_private_key(
        private_key_pem.encode("utf-8"), password=None
    )
    public_key = private_key.public_key()
    public_pem = public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("utf-8")

    # Thumbprint curto da chave pública para identificar a chave no header `kid` do JWT
    kid = hashlib.sha256(public_pem.encode("utf-8")).hexdigest()[:16]
    jwk_dict = json.loads(RSAAlgorithm.to_jwk(public_key))
    jwk_dict["use"] = "sig"
    jwk_dict["alg"] = JWT_ALGORITHM
    jwk_dict["kid"] = kid

    return RSAKeyMaterial(
        private_key_pem=private_key_pem,
        public_key_pem=public_pem,
        kid=kid,
        jwk=jwk_dict,
    )


def generate_rsa_key_material() -> RSAKeyMaterial:
    """Gera um novo par de chaves RSA-2048 em memória."""
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")
    return build_rsa_key_material(private_pem)


def load_or_create_rsa_key_material(
    *,
    key_path: str | None = None,
    pem_override: str | None = None,
) -> RSAKeyMaterial:
    """
    Carrega a chave privada RSA de `pem_override` ou `key_path`.

    Se `key_path` ainda não existir, gera uma chave RSA-2048 e persiste-a com
    permissões restritas (`0600`) no volume exclusivo do `users-service`.
    """
    if pem_override and pem_override.strip():
        return build_rsa_key_material(pem_override.replace("\\n", "\n"))

    if key_path:
        path = Path(key_path)
        if path.exists():
            return build_rsa_key_material(path.read_text(encoding="utf-8"))
        material = generate_rsa_key_material()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(material.private_key_pem, encoding="utf-8")
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        logger.info(
            "Nova chave privada RSA-2048 gerada e persistida para assinatura JWT RS256",
            extra={"extra_data": {"kid": material.kid, "path": str(path)}},
        )
        return material

    return generate_rsa_key_material()


def create_access_token(
    *,
    user_id: uuid.UUID,
    role: str,
    email: str,
    private_key_pem: str,
    kid: str,
    expires_minutes: int = 60,
    issuer: str = JWT_ISSUER,
) -> str:
    """Emite um JWT RS256 assinado com a chave privada RSA do `users-service`."""
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(user_id),
        "role": role,
        "email": email,
        "iss": issuer,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=expires_minutes)).timestamp()),
    }
    return jwt.encode(
        payload,
        private_key_pem,
        algorithm=JWT_ALGORITHM,
        headers={"kid": kid},
    )


def decode_access_token(
    token: str,
    *,
    public_key: Any,
    issuer: str = JWT_ISSUER,
) -> AuthenticatedActor:
    """Valida assinatura RS256, expiração e claims usando apenas a chave pública."""
    try:
        payload = jwt.decode(
            token,
            public_key,
            algorithms=[JWT_ALGORITHM],
            issuer=issuer,
            options={"require": ["sub", "role", "email", "exp", "iat"]},
        )
        return AuthenticatedActor(
            user_id=uuid.UUID(payload["sub"]),
            role=str(payload["role"]),
            email=str(payload["email"]),
        )
    except jwt.ExpiredSignatureError as exc:
        raise ServiceError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="TOKEN_EXPIRED",
            message="O token JWT expirou. Efetue novo login em POST /api/users/login.",
        ) from exc
    except (jwt.InvalidTokenError, ValueError, KeyError) as exc:
        raise ServiceError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_TOKEN",
            message="Token JWT RS256 inválido ou adulterado.",
        ) from exc


class JWKSVerifier:
    """
    Validador de tokens RS256 baseado em JWKS (`/.well-known/jwks.json`) com cache local.

    - Obtém apenas chaves públicas do `users-service`.
    - Mantém cache em memória por `kid`, permitindo validar tokens mesmo quando o
      `users-service` está temporariamente indisponível.
    """

    def __init__(self, jwks_url: str, issuer: str = JWT_ISSUER) -> None:
        self.jwks_url = jwks_url
        self.issuer = issuer
        self._keys_by_kid: dict[str, Any] = {}
        self._lock = asyncio.Lock()

    def load_keys_from_jwks_dict(self, jwks_payload: dict[str, Any]) -> int:
        loaded: dict[str, Any] = {}
        for jwk_entry in jwks_payload.get("keys", []):
            kid = jwk_entry.get("kid")
            if kid and jwk_entry.get("kty") == "RSA":
                loaded[kid] = RSAAlgorithm.from_jwk(json.dumps(jwk_entry))
        if loaded:
            self._keys_by_kid.update(loaded)
        return len(loaded)

    async def refresh(self) -> bool:
        """Atualiza o conjunto de chaves públicas a partir do endpoint JWKS."""
        async with self._lock:
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    resp = await client.get(self.jwks_url)
                    if resp.status_code == 200:
                        count = self.load_keys_from_jwks_dict(resp.json())
                        if count > 0:
                            logger.info(
                                "Chaves públicas JWKS carregadas com sucesso",
                                extra={
                                    "extra_data": {
                                        "jwks_url": self.jwks_url,
                                        "kids": list(self._keys_by_kid.keys()),
                                    }
                                },
                            )
                            return True
            except Exception as exc:
                logger.warning(
                    "Não foi possível atualizar JWKS a partir do Users Service",
                    extra={"extra_data": {"jwks_url": self.jwks_url, "error": str(exc)}},
                )
            return False

    async def warm_up(self, attempts: int = 5) -> None:
        """Tenta pré-carregar o JWKS no arranque do serviço para suportar validação offline."""
        for attempt in range(1, attempts + 1):
            if await self.refresh():
                return
            if attempt < attempts:
                await asyncio.sleep(0.6 * attempt)

    async def verify_token(self, token: str) -> AuthenticatedActor:
        """Valida o JWT RS256 consultando a cache JWKS (e fazendo refresh se `kid` for novo)."""
        try:
            header = jwt.get_unverified_header(token)
        except jwt.InvalidTokenError as exc:
            raise ServiceError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="INVALID_TOKEN",
                message="Cabeçalho do token JWT inválido.",
            ) from exc

        if header.get("alg") != JWT_ALGORITHM:
            raise ServiceError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="INVALID_TOKEN",
                message=f"Algoritmo JWT não suportado (esperado {JWT_ALGORITHM}).",
            )

        kid = header.get("kid")
        public_key = self._keys_by_kid.get(kid) if kid else None

        if public_key is None:
            await self.refresh()
            public_key = self._keys_by_kid.get(kid) if kid else None

        if public_key is None:
            if not self._keys_by_kid:
                raise ServiceError(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    code="JWKS_UNAVAILABLE",
                    message="Não foi possível obter a chave pública JWKS para validar o token.",
                )
            raise ServiceError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="INVALID_TOKEN",
                message="Chave de assinatura (`kid`) do token JWT desconhecida.",
            )

        return decode_access_token(token, public_key=public_key, issuer=self.issuer)
