"""Gestor da chave assimétrica RSA-2048 exclusiva do Users Service."""

from __future__ import annotations

from app.config import settings
from shared.auth import RSAKeyMaterial, load_or_create_rsa_key_material

_key_material: RSAKeyMaterial | None = None


def init_keys() -> RSAKeyMaterial:
    """Inicializa (carrega ou gera) o par de chaves RSA-2048 do Users Service."""
    global _key_material
    _key_material = load_or_create_rsa_key_material(
        key_path=settings.jwt_private_key_path,
        pem_override=settings.jwt_private_key_pem,
    )
    return _key_material


def get_key_material() -> RSAKeyMaterial:
    """Devolve o par de chaves RSA ativo (inicializando em memória se necessário)."""
    if _key_material is None:
        return init_keys()
    return _key_material
