"""Rotas REST do Notifications Service (consulta autenticada, estatísticas e health probes)."""

import uuid

from fastapi import APIRouter, Depends, Query, status
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.consumer import notification_consumer
from app.database import check_db_health, get_db
from app.models import Notification
from app.schemas import (
    NotificationListResponse,
    NotificationResponse,
    NotificationStatsResponse,
)
from shared.auth import AuthenticatedActor, JWKSVerifier
from shared.observability import ServiceError

router = APIRouter()
bearer_scheme = HTTPBearer(auto_error=False)
jwks_verifier = JWKSVerifier(settings.jwks_url)


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> AuthenticatedActor:
    """Valida o token Bearer JWT RS256 usando a chave pública JWKS."""
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise ServiceError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_AUTH_TOKEN",
            message=(
                "Autenticação obrigatória para consultar notificações. "
                "Envie 'Authorization: Bearer <token>'."
            ),
        )
    return await jwks_verifier.verify_token(credentials.credentials)


@router.get("/health/live", tags=["Health"], summary="Liveness probe")
async def liveness_check():
    """Confirma que o processo FastAPI está vivo (não reinicia se o broker cair)."""
    return {
        "status": "alive",
        "service": settings.service_name,
        "instance_id": settings.instance_id,
    }


@router.get("/health/ready", tags=["Health"], summary="Readiness probe")
@router.get("/health", tags=["Health"], summary="Verificação de integridade (alias de /health/ready)")
async def readiness_check():
    """
    Readiness honesto: devolve 200 apenas quando `notifications-db` E o consumidor
    RabbitMQ estão ativos. Se qualquer dependência crítica cair, devolve 503.
    """
    db_ok = await check_db_health()
    consumer_ok = notification_consumer.is_connected
    ready = db_ok and consumer_ok
    payload = {
        "status": "healthy" if ready else "unhealthy",
        "service": settings.service_name,
        "instance_id": settings.instance_id,
        "checks": {
            "database": "up" if db_ok else "down",
            "rabbitmq_consumer": "up" if consumer_ok else "down",
        },
    }
    return JSONResponse(
        status_code=status.HTTP_200_OK if ready else status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload,
    )


@router.get(
    "/stats",
    response_model=NotificationStatsResponse,
    tags=["Notifications"],
    summary="Estatísticas de notificações por instância e tipo de evento (ADMIN / TECHNICIAN)",
)
async def get_stats(
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> NotificationStatsResponse:
    """Mostra a distribuição de eventos processados entre réplicas (Competing Consumers)."""
    if auth_actor.role not in {"ADMIN", "TECHNICIAN"}:
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN_ROLE",
            message="As estatísticas globais de notificações são reservadas a ADMIN e TECHNICIAN.",
            details={"actor_role": auth_actor.role},
        )

    total_res = await db.execute(select(func.count(Notification.id)))
    total = int(total_res.scalar() or 0)

    inst_res = await db.execute(
        select(Notification.processed_by_instance, func.count(Notification.id)).group_by(
            Notification.processed_by_instance
        )
    )
    by_instance = {row[0]: int(row[1]) for row in inst_res.all()}

    type_res = await db.execute(
        select(Notification.event_type, func.count(Notification.id)).group_by(
            Notification.event_type
        )
    )
    by_event_type = {row[0]: int(row[1]) for row in type_res.all()}

    return NotificationStatsResponse(
        total_notifications=total,
        by_instance=by_instance,
        by_event_type=by_event_type,
        this_instance_runtime={
            "instance_id": settings.instance_id,
            "consumer_connected": notification_consumer.is_connected,
            "processed_since_start": notification_consumer.processed_count,
            "duplicates_ignored": notification_consumer.duplicates_ignored,
            "retried_count": notification_consumer.retried_count,
            "dlq_routed_count": notification_consumer.dlq_routed_count,
        },
    )


@router.get(
    "/",
    response_model=NotificationListResponse,
    tags=["Notifications"],
    summary="Consultar histórico de notificações (autenticado e filtrado por papel)",
)
async def list_notifications(
    incident_id: uuid.UUID | None = Query(
        default=None, description="Filtrar histórico por incidente específico"
    ),
    event_type: str | None = Query(
        default=None, description="Filtrar por tipo de evento (ex.: incident.created)"
    ),
    processed_by_instance: str | None = Query(
        default=None, description="Filtrar pela réplica que processou o evento"
    ),
    limit: int = Query(default=100, ge=1, le=500, description="Máximo de registos por página"),
    offset: int = Query(default=0, ge=0, description="Deslocamento para paginação"),
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> NotificationListResponse:
    """
    Lista o histórico persistido de notificações com paginação real (`total`, `limit`, `offset`).

    - `CAMPUS_USER`: vê apenas notificações dos seus próprios incidentes (aplicado em SQL).
    - `TECHNICIAN` e `ADMIN`: veem todo o histórico do campus.
    """
    filters = []
    if auth_actor.role == "CAMPUS_USER":
        uid_str = str(auth_actor.user_id)
        filters.append(
            or_(
                Notification.recipient_id == auth_actor.user_id,
                Notification.payload["data"]["reporter_id"].astext == uid_str,
            )
        )
    if incident_id is not None:
        filters.append(Notification.incident_id == incident_id)
    if event_type is not None:
        filters.append(Notification.event_type == event_type)
    if processed_by_instance is not None:
        filters.append(Notification.processed_by_instance == processed_by_instance)

    count_stmt = select(func.count(Notification.id)).where(*filters)
    stmt = select(Notification).where(*filters)

    if incident_id is not None:
        stmt = stmt.order_by(
            Notification.incident_version.asc(), Notification.occurred_at.asc()
        )
    else:
        stmt = stmt.order_by(Notification.processed_at.desc())

    total = int((await db.execute(count_stmt)).scalar() or 0)
    result = await db.execute(stmt.offset(offset).limit(limit))
    items = result.scalars().all()
    return NotificationListResponse(
        total=total,
        limit=limit,
        offset=offset,
        items=[NotificationResponse.model_validate(n) for n in items],
    )


@router.get(
    "/{notification_id}",
    response_model=NotificationResponse,
    tags=["Notifications"],
    summary="Consultar detalhes de uma notificação específica",
)
async def get_notification(
    notification_id: uuid.UUID,
    auth_actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> NotificationResponse:
    """Devolve o registo completo de uma notificação, respeitando o isolamento de CAMPUS_USER."""
    result = await db.execute(
        select(Notification).where(Notification.id == notification_id)
    )
    notif = result.scalar_one_or_none()
    if notif is None:
        raise ServiceError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="NOTIFICATION_NOT_FOUND",
            message=f"Notificação '{notification_id}' não encontrada.",
            details={"notification_id": str(notification_id)},
        )

    if auth_actor.role == "CAMPUS_USER":
        reporter_id = (notif.payload or {}).get("data", {}).get("reporter_id")
        if notif.recipient_id != auth_actor.user_id and reporter_id != str(
            auth_actor.user_id
        ):
            raise ServiceError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_NOTIFICATION_ACCESS",
                message="Não tem permissão para consultar esta notificação.",
                details={"notification_id": str(notification_id)},
            )

    return NotificationResponse.model_validate(notif)
