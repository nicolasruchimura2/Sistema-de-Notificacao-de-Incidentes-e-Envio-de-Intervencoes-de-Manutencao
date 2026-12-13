"""Rotas REST do Users Service (registo, login RS256, JWKS, consulta ADMIN e health probes)."""

import hmac
import logging
import uuid

from fastapi import APIRouter, Depends, Header, Query, status
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import check_db_health, get_db
from app.keys import get_key_material
from app.models import User
from app.schemas import (
    LoginRequest,
    TokenResponse,
    UserCreate,
    UserListResponse,
    UserResponse,
    UserRole,
)
from shared.auth import (
    AuthenticatedActor,
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
)
from shared.observability import ServiceError

logger = logging.getLogger(__name__)
router = APIRouter()
optional_bearer = HTTPBearer(auto_error=False)


def get_authenticated_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(optional_bearer),
) -> AuthenticatedActor:
    """Exige um token Bearer JWT RS256 válido."""
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise ServiceError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_AUTH_TOKEN",
            message=(
                "Autenticação obrigatória. Envie o header 'Authorization: Bearer <token>' "
                "obtido em POST /api/users/login."
            ),
        )
    km = get_key_material()
    return decode_access_token(credentials.credentials, public_key=km.public_key_pem)


def validate_registration_authorization(
    target_role: UserRole,
    credentials: HTTPAuthorizationCredentials | None,
    *,
    public_key: str,
) -> None:
    """
    Impede escalada de privilégios no registo de utilizadores:
    - `CAMPUS_USER` pode ser registado publicamente (auto-registo).
    - `TECHNICIAN` e `ADMIN` exigem um token Bearer JWT RS256 válido de um `ADMIN`.
    """
    if target_role == UserRole.CAMPUS_USER:
        return

    if credentials is None or credentials.scheme.lower() != "bearer":
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="ADMIN_REQUIRED_FOR_PRIVILEGED_ROLE",
            message=(
                f"Não é permitido auto-registo com o papel '{target_role.value}'. "
                "Apenas um administrador autenticado pode criar contas TECHNICIAN ou ADMIN."
            ),
            details={"requested_role": target_role.value},
        )

    actor = decode_access_token(credentials.credentials, public_key=public_key)
    if actor.role != UserRole.ADMIN.value:
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="ADMIN_REQUIRED_FOR_PRIVILEGED_ROLE",
            message=(
                f"O papel '{actor.role}' não tem permissão para criar utilizadores "
                f"com papel '{target_role.value}'."
            ),
            details={"actor_role": actor.role, "requested_role": target_role.value},
        )


def is_valid_internal_service_key(provided_key: str | None, expected_key: str) -> bool:
    """Compara a chave serviço-a-serviço em tempo constante."""
    if not provided_key or not expected_key:
        return False
    return hmac.compare_digest(provided_key, expected_key)


@router.get(
    "/.well-known/jwks.json",
    tags=["Auth"],
    summary="Chave pública JWKS (RFC 7517) para validação RS256 pelos restantes serviços",
)
async def get_jwks():
    """Expõe apenas a chave pública RSA-2048 em formato JWK (nunca expõe a chave privada)."""
    km = get_key_material()
    return {"keys": [km.jwk]}


@router.get("/health/live", tags=["Health"], summary="Liveness probe")
async def liveness_check():
    """Confirma que o processo FastAPI está vivo e a responder."""
    return {
        "status": "alive",
        "service": settings.service_name,
        "instance_id": settings.instance_id,
    }


@router.get("/health/ready", tags=["Health"], summary="Readiness probe")
@router.get("/health", tags=["Health"], summary="Verificação de integridade (alias de /health/ready)")
async def readiness_check():
    """Retorna 200 apenas se a base de dados `users-db` estiver acessível; 503 caso contrário."""
    db_ok = await check_db_health()
    payload = {
        "status": "healthy" if db_ok else "unhealthy",
        "service": settings.service_name,
        "instance_id": settings.instance_id,
        "checks": {"database": "up" if db_ok else "down"},
    }
    return JSONResponse(
        status_code=status.HTTP_200_OK if db_ok else status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload,
    )


@router.post(
    "/login",
    response_model=TokenResponse,
    tags=["Auth"],
    summary="Autenticar utilizador e emitir token JWT RS256",
)
async def login(
    payload: LoginRequest,
    db: AsyncSession = Depends(get_db),
) -> TokenResponse:
    """Valida email e password e devolve um token Bearer JWT assinado com chave privada RSA (RS256)."""
    result = await db.execute(
        select(User).where(User.email == payload.email.lower())
    )
    user = result.scalar_one_or_none()
    if user is None or not verify_password(payload.password, user.password_hash):
        raise ServiceError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_CREDENTIALS",
            message="Email ou password inválidos.",
        )

    km = get_key_material()
    token = create_access_token(
        user_id=user.id,
        role=user.role,
        email=user.email,
        private_key_pem=km.private_key_pem,
        kid=km.kid,
        expires_minutes=settings.jwt_expires_minutes,
    )
    logger.info(
        "Utilizador autenticado com sucesso (RS256)",
        extra={"extra_data": {"user_id": str(user.id), "role": user.role, "kid": km.kid}},
    )
    return TokenResponse(
        access_token=token,
        expires_in=settings.jwt_expires_minutes * 60,
        user=UserResponse.model_validate(user),
    )


@router.get(
    "/me",
    response_model=UserResponse,
    tags=["Users"],
    summary="Consultar o perfil do utilizador autenticado",
)
async def get_me(
    actor: AuthenticatedActor = Depends(get_authenticated_actor),
    db: AsyncSession = Depends(get_db),
) -> UserResponse:
    """Devolve o perfil do próprio utilizador autenticado via JWT."""
    result = await db.execute(select(User).where(User.id == actor.user_id))
    user = result.scalar_one_or_none()
    if user is None:
        raise ServiceError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="USER_NOT_FOUND",
            message="Utilizador autenticado não encontrado.",
        )
    return UserResponse.model_validate(user)


@router.post(
    "/",
    response_model=UserResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Users"],
    summary="Criar utilizador do campus",
)
async def create_user(
    payload: UserCreate,
    credentials: HTTPAuthorizationCredentials | None = Depends(optional_bearer),
    db: AsyncSession = Depends(get_db),
) -> UserResponse:
    """
    Regista um novo utilizador com password cifrada.

    - Registo público: permite apenas `CAMPUS_USER`.
    - Papéis privilegiados (`TECHNICIAN`, `ADMIN`): exigem JWT RS256 válido de um `ADMIN`.
    """
    km = get_key_material()
    validate_registration_authorization(
        payload.role, credentials, public_key=km.public_key_pem
    )

    user = User(
        name=payload.name.strip(),
        email=payload.email.lower(),
        password_hash=hash_password(payload.password),
        role=payload.role.value,
        department=payload.department.strip() if payload.department else None,
    )
    db.add(user)
    try:
        await db.commit()
        await db.refresh(user)
    except IntegrityError as exc:
        await db.rollback()
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="USER_EMAIL_ALREADY_EXISTS",
            message=f"Já existe um utilizador registado com o email '{payload.email.lower()}'.",
            details={"email": payload.email.lower()},
        ) from exc

    logger.info(
        "Utilizador criado",
        extra={"extra_data": {"user_id": str(user.id), "role": user.role}},
    )
    return UserResponse.model_validate(user)


@router.get(
    "/",
    response_model=UserListResponse,
    tags=["Users"],
    summary="Listar utilizadores registados (exclusivo ADMIN)",
)
async def list_users(
    role: UserRole | None = Query(default=None, description="Filtrar por papel lógico"),
    limit: int = Query(default=50, ge=1, le=200, description="Máximo de registos por página"),
    offset: int = Query(default=0, ge=0, description="Deslocamento para paginação"),
    actor: AuthenticatedActor = Depends(get_authenticated_actor),
    db: AsyncSession = Depends(get_db),
) -> UserListResponse:
    """
    Lista utilizadores registados (exclusivo para `ADMIN`).

    Outros papéis devem utilizar `GET /api/users/me` para consultar o próprio perfil.
    """
    if actor.role != UserRole.ADMIN.value:
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="ADMIN_REQUIRED",
            message="A listagem de utilizadores do campus é reservada a administradores (ADMIN).",
            details={"actor_role": actor.role},
        )

    filters = []
    if role is not None:
        filters.append(User.role == role.value)

    count_stmt = select(func.count(User.id)).where(*filters)
    stmt = (
        select(User)
        .where(*filters)
        .order_by(User.created_at.desc())
        .offset(offset)
        .limit(limit)
    )

    total = int((await db.execute(count_stmt)).scalar() or 0)
    result = await db.execute(stmt)
    users = result.scalars().all()
    return UserListResponse(
        total=total,
        limit=limit,
        offset=offset,
        items=[UserResponse.model_validate(u) for u in users],
    )


@router.get(
    "/{user_id}",
    response_model=UserResponse,
    tags=["Users"],
    summary="Consultar detalhes de um utilizador",
)
async def get_user(
    user_id: uuid.UUID,
    credentials: HTTPAuthorizationCredentials | None = Depends(optional_bearer),
    x_internal_service_key: str | None = Header(
        default=None, alias="X-Internal-Service-Key", include_in_schema=False
    ),
    db: AsyncSession = Depends(get_db),
) -> UserResponse:
    """
    Devolve os detalhes de um utilizador específico.

    Autorização:
    - Comunicação interna serviço-a-serviço (`Incidents -> Users`) via `X-Internal-Service-Key`.
    - Ou utilizador autenticado via JWT (`ADMIN` pode consultar qualquer utilizador;
      outros papéis apenas podem consultar o próprio UUID).
    """
    if not is_valid_internal_service_key(
        x_internal_service_key, settings.internal_service_key
    ):
        actor = get_authenticated_actor(credentials)
        if actor.role != UserRole.ADMIN.value and actor.user_id != user_id:
            raise ServiceError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_USER_ACCESS",
                message="Apenas administradores podem consultar perfis de outros utilizadores.",
                details={"requested_user_id": str(user_id)},
            )

    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if user is None:
        raise ServiceError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="USER_NOT_FOUND",
            message=f"Utilizador '{user_id}' não encontrado.",
            details={"user_id": str(user_id)},
        )
    return UserResponse.model_validate(user)
