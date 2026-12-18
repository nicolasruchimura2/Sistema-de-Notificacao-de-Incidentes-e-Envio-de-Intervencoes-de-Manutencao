"""Rotas REST do Incidents Service (JWT, ciclo de vida, OCC, paginação e Outbox)."""

from __future__ import annotations

import logging
import math
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Response, status
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import check_db_health, get_db
from app.models import Incident, OutboxEvent
from app.outbox_relay import outbox_relay
from app.schemas import (
    IncidentAssignRequest,
    IncidentCategory,
    IncidentCloseRequest,
    IncidentCreate,
    IncidentListResponse,
    IncidentPriority,
    IncidentResponse,
    IncidentStatus,
    IncidentStatusUpdateRequest,
)
from app.state_machine import (
    ALL_ROLES,
    MAINTENANCE_ROLES,
    ensure_role,
    validate_can_assign,
    validate_can_close,
    validate_status_transition,
)
from app.users_client import UserInfo, users_client
from shared.auth import AuthenticatedActor, JWKSVerifier
from shared.observability import ServiceError, get_correlation_id

logger = logging.getLogger(__name__)
router = APIRouter()
bearer_scheme = HTTPBearer(auto_error=False)
jwks_verifier = JWKSVerifier(settings.jwks_url)


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> AuthenticatedActor:
    """
    Valida o token Bearer JWT RS256 utilizando apenas a chave pública JWKS do Users Service.
    """
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise ServiceError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_AUTH_TOKEN",
            message=(
                "Autenticação obrigatória. Envie o header 'Authorization: Bearer <token>' "
                "obtido em POST /api/users/login."
            ),
        )
    return await jwks_verifier.verify_token(credentials.credentials)


def _parse_if_match(if_match: str | None) -> int | None:
    """Extrai a versão inteira do header HTTP If-Match (ex.: '\"1\"', 'W/\"1\"' ou '1')."""
    if not if_match:
        return None
    cleaned = if_match.strip()
    if cleaned.startswith("W/"):
        cleaned = cleaned[2:].strip()
    cleaned = cleaned.strip('"').strip("'")
    try:
        version = int(cleaned)
        if version < 1:
            raise ValueError
        return version
    except ValueError as exc:
        raise ServiceError(
            status_code=status.HTTP_400_BAD_REQUEST,
            code="INVALID_IF_MATCH_HEADER",
            message=f"Header If-Match inválido: '{if_match}'. Esperado número inteiro >= 1 (ex.: '\"1\"').",
        ) from exc


def _resolve_expected_version(
    body_version: int | None, if_match: str | None
) -> int:
    """Resolve e valida a versão esperada para Optimistic Concurrency Control (OCC)."""
    header_version = _parse_if_match(if_match)
    if body_version is not None and header_version is not None:
        if body_version != header_version:
            raise ServiceError(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="CONFLICTING_VERSION_PARAMETERS",
                message=(
                    f"Conflito entre expected_version ({body_version}) e header "
                    f"If-Match ({header_version})."
                ),
            )
        return body_version
    resolved = body_version if body_version is not None else header_version
    if resolved is None:
        raise ServiceError(
            status_code=status.HTTP_400_BAD_REQUEST,
            code="MISSING_EXPECTED_VERSION",
            message=(
                "É obrigatório indicar a versão esperada do incidente via campo "
                "'expected_version' no body ou header HTTP 'If-Match' (controlo de concorrência otimista)."
            ),
        )
    return resolved


def _build_event_envelope(
    *,
    event_id: uuid.UUID,
    event_type: str,
    incident: Incident,
    actor: UserInfo,
    previous_status: str | None,
) -> dict[str, Any]:
    """Constrói o envelope JSON canónico publicado no RabbitMQ."""
    return {
        "event_id": str(event_id),
        "event_type": event_type,
        "schema_version": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "correlation_id": get_correlation_id(),
        "producer_instance": settings.instance_id,
        "data": {
            "incident_id": str(incident.id),
            "incident_version": incident.version,
            "title": incident.title,
            "category": incident.category,
            "location": incident.location,
            "priority": incident.priority,
            "previous_status": previous_status,
            "status": incident.status,
            "reporter_id": str(incident.reporter_id),
            "assigned_technician_id": (
                str(incident.assigned_technician_id)
                if incident.assigned_technician_id
                else None
            ),
            "actor_id": str(actor.id),
            "actor_role": actor.role,
            "resolution_notes": incident.resolution_notes,
        },
    }


def _enqueue_outbox_event(
    db: AsyncSession,
    *,
    event_type: str,
    incident: Incident,
    actor: UserInfo,
    previous_status: str | None,
) -> None:
    """Insere um evento na tabela `outbox_events` dentro da transação atual da BD."""
    event_id = uuid.uuid4()
    envelope = _build_event_envelope(
        event_id=event_id,
        event_type=event_type,
        incident=incident,
        actor=actor,
        previous_status=previous_status,
    )
    db.add(
        OutboxEvent(
            event_id=event_id,
            aggregate_id=incident.id,
            event_type=event_type,
            routing_key=event_type,
            payload=envelope,
            status="PENDING",
        )
    )


async def _load_incident_or_404(
    db: AsyncSession, incident_id: uuid.UUID
) -> Incident:
    result = await db.execute(select(Incident).where(Incident.id == incident_id))
    incident = result.scalar_one_or_none()
    if incident is None:
        raise ServiceError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="INCIDENT_NOT_FOUND",
            message=f"Incidente '{incident_id}' não encontrado.",
            details={"incident_id": str(incident_id)},
        )
    return incident


# Namespace do advisory lock por utilizador (distinto dos locks de arranque 1001/2001/3001)
_CREATE_RATE_LIMIT_LOCK_NAMESPACE = 4001


def _retry_after_seconds(
    oldest_in_window: datetime, now: datetime, window_seconds: int
) -> int:
    """Segundos até o incidente mais antigo da janela sair dela (mínimo 1)."""
    remaining = (
        oldest_in_window + timedelta(seconds=window_seconds) - now
    ).total_seconds()
    return max(1, math.ceil(remaining))


async def _enforce_create_rate_limit(db: AsyncSession, reporter_id: uuid.UUID) -> None:
    """
    Limita quantos incidentes um utilizador pode criar numa janela deslizante.

    Cada incidente gera notificações, por isso o limite trava o spam na origem.
    A contagem vem da tabela `incidents`, partilhada pelas 2 réplicas. O advisory
    lock por utilizador (libertado no COMMIT/ROLLBACK) serializa pedidos paralelos
    do mesmo utilizador, para que não leiam todos a mesma contagem e passem o limite.
    """
    limit = settings.incident_create_limit
    if limit <= 0:
        return
    window = settings.incident_create_window_seconds

    await db.execute(
        select(
            func.pg_advisory_xact_lock(
                _CREATE_RATE_LIMIT_LOCK_NAMESPACE, func.hashtext(str(reporter_id))
            )
        )
    )
    now = datetime.now(timezone.utc)
    count, oldest = (
        await db.execute(
            select(func.count(Incident.id), func.min(Incident.created_at)).where(
                Incident.reporter_id == reporter_id,
                Incident.created_at > now - timedelta(seconds=window),
            )
        )
    ).one()
    if count < limit:
        return

    retry_after = _retry_after_seconds(oldest, now, window)
    window_text = f"{window // 60} minutos" if window % 60 == 0 else f"{window} segundos"
    raise ServiceError(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        code="RATE_LIMIT_EXCEEDED",
        message=(
            f"Limite de {limit} incidentes por {window_text} atingido. "
            f"Tente novamente dentro de {retry_after} segundos."
        ),
        details={
            "limit": limit,
            "window_seconds": window,
            "retry_after_seconds": retry_after,
        },
        headers={"Retry-After": str(retry_after)},
    )


@router.get("/health/live", tags=["Health"], summary="Liveness probe")
async def liveness_check():
    """Confirma que o processo FastAPI está vivo (não depende de sistemas externos)."""
    return {
        "status": "alive",
        "service": settings.service_name,
        "instance_id": settings.instance_id,
    }


@router.get("/health/ready", tags=["Health"], summary="Readiness probe")
@router.get("/health", tags=["Health"], summary="Verificação de integridade (alias de /health/ready)")
async def readiness_check():
    """
    Expõe o estado da BD, da ligação ao RabbitMQ e o lag do Transactional Outbox.

    Nota arquitetural: devolve 503 se `incidents-db` falhar; se apenas o RabbitMQ
    estiver offline, devolve 200 com `status="degraded"` porque o padrão Transactional
    Outbox permite continuar a aceitar e persistir incidentes sem perda de eventos.
    """
    db_ok = await check_db_health()
    pending = await outbox_relay.pending_count() if db_ok else -1
    overall = (
        "healthy"
        if (db_ok and outbox_relay.broker_connected)
        else ("degraded" if db_ok else "unhealthy")
    )
    payload = {
        "status": overall,
        "service": settings.service_name,
        "instance_id": settings.instance_id,
        "checks": {
            "database": "up" if db_ok else "down",
            "rabbitmq_relay": "up" if outbox_relay.broker_connected else "down",
            "outbox_pending_events": pending,
            "outbox_pruned_total": outbox_relay.pruned_total,
        },
    }
    return JSONResponse(
        status_code=status.HTTP_200_OK if db_ok else status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload,
    )


@router.post(
    "/",
    response_model=IncidentResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Incidents"],
    summary="Criar um novo registo de incidente",
)
async def create_incident(
    payload: IncidentCreate,
    response: Response,
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> IncidentResponse:
    """
    Cria um incidente autenticado via JWT, revalida o utilizador no Users Service
    (com fallback degradado por cache TTL) e regista `incident.created` no Outbox.
    """
    actor, from_cache = await users_client.get_user(auth_actor.user_id)
    ensure_role(actor.role, ALL_ROLES, "create_incident")
    await _enforce_create_rate_limit(db, actor.id)

    now = datetime.now(timezone.utc)
    incident = Incident(
        id=uuid.uuid4(),
        title=payload.title.strip(),
        category=payload.category.value,
        location=payload.location.strip(),
        description=payload.description.strip(),
        priority=payload.priority.value,
        status=IncidentStatus.OPEN.value,
        reporter_id=actor.id,
        version=1,
        created_at=now,
        updated_at=now,
    )

    db.add(incident)
    _enqueue_outbox_event(
        db,
        event_type="incident.created",
        incident=incident,
        actor=actor,
        previous_status=None,
    )
    await db.commit()
    await db.refresh(incident)

    response.headers["ETag"] = f'"{incident.version}"'
    if from_cache:
        response.headers["X-Degraded-Mode"] = "true"

    logger.info(
        "Incidente criado",
        extra={
            "extra_data": {
                "incident_id": str(incident.id),
                "actor_id": str(actor.id),
                "actor_role": actor.role,
                "degraded_mode": from_cache,
            }
        },
    )
    return IncidentResponse.model_validate(incident)


@router.get(
    "/",
    response_model=IncidentListResponse,
    tags=["Incidents"],
    summary="Listar incidentes existentes (autenticado e filtrado por papel)",
)
async def list_incidents(
    incident_status: IncidentStatus | None = Query(
        default=None, alias="status", description="Filtrar por estado"
    ),
    priority: IncidentPriority | None = Query(default=None, description="Filtrar por prioridade"),
    category: IncidentCategory | None = Query(default=None, description="Filtrar por categoria"),
    assigned_technician_id: uuid.UUID | None = Query(
        default=None, description="Filtrar por técnico atribuído"
    ),
    reporter_id: uuid.UUID | None = Query(
        default=None, description="Filtrar por utilizador que reportou"
    ),
    limit: int = Query(default=50, ge=1, le=200, description="Máximo de registos por página"),
    offset: int = Query(default=0, ge=0, description="Deslocamento para paginação"),
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> IncidentListResponse:
    """
    Lista incidentes paginados com controlo de visibilidade por papel no servidor:
    - `CAMPUS_USER`: vê apenas os incidentes que reportou.
    - `TECHNICIAN` e `ADMIN`: veem todos os incidentes do campus.
    """
    filters = []
    if auth_actor.role == "CAMPUS_USER":
        filters.append(Incident.reporter_id == auth_actor.user_id)
    elif reporter_id is not None:
        filters.append(Incident.reporter_id == reporter_id)

    if incident_status is not None:
        filters.append(Incident.status == incident_status.value)
    if priority is not None:
        filters.append(Incident.priority == priority.value)
    if category is not None:
        filters.append(Incident.category == category.value)
    if assigned_technician_id is not None:
        filters.append(Incident.assigned_technician_id == assigned_technician_id)

    count_stmt = select(func.count(Incident.id)).where(*filters)
    stmt = (
        select(Incident)
        .where(*filters)
        .order_by(Incident.created_at.desc())
        .offset(offset)
        .limit(limit)
    )

    total = int((await db.execute(count_stmt)).scalar() or 0)
    result = await db.execute(stmt)
    items = result.scalars().all()
    return IncidentListResponse(
        total=total,
        limit=limit,
        offset=offset,
        items=[IncidentResponse.model_validate(i) for i in items],
    )


@router.get(
    "/{incident_id}",
    response_model=IncidentResponse,
    tags=["Incidents"],
    summary="Consultar detalhes de um incidente específico",
)
async def get_incident(
    incident_id: uuid.UUID,
    response: Response,
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> IncidentResponse:
    """Retorna os detalhes do incidente (com proteção de acesso para CAMPUS_USER) e header ETag."""
    incident = await _load_incident_or_404(db, incident_id)
    if auth_actor.role == "CAMPUS_USER" and incident.reporter_id != auth_actor.user_id:
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN_INCIDENT_ACCESS",
            message="Um utilizador do campus só pode consultar os incidentes que reportou.",
            details={"incident_id": str(incident_id)},
        )
    response.headers["ETag"] = f'"{incident.version}"'
    return IncidentResponse.model_validate(incident)


@router.post(
    "/{incident_id}/assign",
    response_model=IncidentResponse,
    tags=["Incidents"],
    summary="Atribuir incidente a um técnico de manutenção",
)
async def assign_incident(
    incident_id: uuid.UUID,
    payload: IncidentAssignRequest,
    response: Response,
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    if_match: str | None = Header(
        default=None, alias="If-Match", description='Versão esperada (ex.: "1")'
    ),
    db: AsyncSession = Depends(get_db),
) -> IncidentResponse:
    """Atribui um incidente a um técnico, aplicando OCC (`version`) e emitindo `incident.assigned`."""
    expected_version = _resolve_expected_version(payload.expected_version, if_match)

    actor, actor_cached = await users_client.get_user(auth_actor.user_id)
    ensure_role(actor.role, MAINTENANCE_ROLES, "assign_incident")

    technician, tech_cached = await users_client.get_user(payload.technician_id)
    if technician.role != "TECHNICIAN":
        raise ServiceError(
            status_code=422,
            code="TARGET_USER_NOT_TECHNICIAN",
            message=(
                f"O utilizador '{technician.id}' tem papel '{technician.role}', "
                "mas apenas utilizadores com papel 'TECHNICIAN' podem receber atribuições."
            ),
            details={"technician_id": str(technician.id), "role": technician.role},
        )

    current = await _load_incident_or_404(db, incident_id)
    validate_can_assign(IncidentStatus(current.status))

    previous_status = current.status
    now = datetime.now(timezone.utc)
    new_status = IncidentStatus.ASSIGNED.value

    update_stmt = (
        update(Incident)
        .where(Incident.id == incident_id, Incident.version == expected_version)
        .values(
            assigned_technician_id=technician.id,
            status=new_status,
            version=Incident.version + 1,
            updated_at=now,
        )
        .returning(Incident.version)
    )
    res = await db.execute(update_stmt)
    if res.scalar_one_or_none() is None:
        await db.rollback()
        latest = await _load_incident_or_404(db, incident_id)
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="VERSION_CONFLICT",
            message=(
                f"Conflito de concorrência no incidente '{incident_id}'. "
                f"Versão esperada: {expected_version}; versão atual: {latest.version}."
            ),
            details={
                "incident_id": str(incident_id),
                "expected_version": expected_version,
                "current_version": latest.version,
            },
        )

    await db.refresh(current)
    _enqueue_outbox_event(
        db,
        event_type="incident.assigned",
        incident=current,
        actor=actor,
        previous_status=previous_status,
    )
    await db.commit()

    response.headers["ETag"] = f'"{current.version}"'
    if actor_cached or tech_cached:
        response.headers["X-Degraded-Mode"] = "true"

    logger.info(
        "Incidente atribuído a técnico",
        extra={
            "extra_data": {
                "incident_id": str(current.id),
                "technician_id": str(technician.id),
                "new_version": current.version,
                "actor_id": str(actor.id),
                "actor_role": actor.role,
            }
        },
    )
    return IncidentResponse.model_validate(current)


@router.patch(
    "/{incident_id}/status",
    response_model=IncidentResponse,
    tags=["Incidents"],
    summary="Atualizar estado de um incidente",
)
async def update_incident_status(
    incident_id: uuid.UUID,
    payload: IncidentStatusUpdateRequest,
    response: Response,
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    if_match: str | None = Header(
        default=None, alias="If-Match", description='Versão esperada (ex.: "2")'
    ),
    db: AsyncSession = Depends(get_db),
) -> IncidentResponse:
    """Atualiza o estado do incidente validando a máquina de estados e OCC."""
    expected_version = _resolve_expected_version(payload.expected_version, if_match)

    actor, from_cache = await users_client.get_user(auth_actor.user_id)
    ensure_role(actor.role, MAINTENANCE_ROLES, "update_incident_status")

    current = await _load_incident_or_404(db, incident_id)
    validate_status_transition(IncidentStatus(current.status), payload.status)

    previous_status = current.status
    now = datetime.now(timezone.utc)
    values_to_update: dict[str, Any] = {
        "status": payload.status.value,
        "version": Incident.version + 1,
        "updated_at": now,
    }
    if payload.notes is not None:
        values_to_update["resolution_notes"] = payload.notes.strip()

    update_stmt = (
        update(Incident)
        .where(Incident.id == incident_id, Incident.version == expected_version)
        .values(**values_to_update)
        .returning(Incident.version)
    )
    res = await db.execute(update_stmt)
    if res.scalar_one_or_none() is None:
        await db.rollback()
        latest = await _load_incident_or_404(db, incident_id)
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="VERSION_CONFLICT",
            message=(
                f"Conflito de concorrência no incidente '{incident_id}'. "
                f"Versão esperada: {expected_version}; versão atual: {latest.version}."
            ),
            details={
                "incident_id": str(incident_id),
                "expected_version": expected_version,
                "current_version": latest.version,
            },
        )

    await db.refresh(current)
    _enqueue_outbox_event(
        db,
        event_type="incident.status_updated",
        incident=current,
        actor=actor,
        previous_status=previous_status,
    )
    await db.commit()

    response.headers["ETag"] = f'"{current.version}"'
    if from_cache:
        response.headers["X-Degraded-Mode"] = "true"

    logger.info(
        "Estado do incidente atualizado",
        extra={
            "extra_data": {
                "incident_id": str(current.id),
                "previous_status": previous_status,
                "new_status": current.status,
                "new_version": current.version,
            }
        },
    )
    return IncidentResponse.model_validate(current)


@router.post(
    "/{incident_id}/close",
    response_model=IncidentResponse,
    tags=["Incidents"],
    summary="Encerrar um incidente",
)
async def close_incident(
    incident_id: uuid.UUID,
    payload: IncidentCloseRequest,
    response: Response,
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    if_match: str | None = Header(
        default=None, alias="If-Match", description='Versão esperada (ex.: "3")'
    ),
    db: AsyncSession = Depends(get_db),
) -> IncidentResponse:
    """Encerra definitivamente o incidente (estado terminal CLOSED) e emite `incident.closed`."""
    expected_version = _resolve_expected_version(payload.expected_version, if_match)

    actor, from_cache = await users_client.get_user(auth_actor.user_id)
    ensure_role(actor.role, MAINTENANCE_ROLES, "close_incident")

    current = await _load_incident_or_404(db, incident_id)
    validate_can_close(IncidentStatus(current.status), actor.role)

    previous_status = current.status
    now = datetime.now(timezone.utc)
    values_to_update: dict[str, Any] = {
        "status": IncidentStatus.CLOSED.value,
        "version": Incident.version + 1,
        "updated_at": now,
        "closed_at": now,
    }
    if payload.resolution_notes is not None:
        values_to_update["resolution_notes"] = payload.resolution_notes.strip()

    update_stmt = (
        update(Incident)
        .where(Incident.id == incident_id, Incident.version == expected_version)
        .values(**values_to_update)
        .returning(Incident.version)
    )
    res = await db.execute(update_stmt)
    if res.scalar_one_or_none() is None:
        await db.rollback()
        latest = await _load_incident_or_404(db, incident_id)
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="VERSION_CONFLICT",
            message=(
                f"Conflito de concorrência no incidente '{incident_id}'. "
                f"Versão esperada: {expected_version}; versão atual: {latest.version}."
            ),
            details={
                "incident_id": str(incident_id),
                "expected_version": expected_version,
                "current_version": latest.version,
            },
        )

    await db.refresh(current)
    _enqueue_outbox_event(
        db,
        event_type="incident.closed",
        incident=current,
        actor=actor,
        previous_status=previous_status,
    )
    await db.commit()

    response.headers["ETag"] = f'"{current.version}"'
    if from_cache:
        response.headers["X-Degraded-Mode"] = "true"

    logger.info(
        "Incidente encerrado",
        extra={
            "extra_data": {
                "incident_id": str(current.id),
                "previous_status": previous_status,
                "new_version": current.version,
                "actor_role": actor.role,
            }
        },
    )
    return IncidentResponse.model_validate(current)
