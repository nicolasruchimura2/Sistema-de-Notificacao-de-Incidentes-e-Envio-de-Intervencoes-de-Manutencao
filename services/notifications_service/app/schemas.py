"""Esquemas Pydantic para eventos recebidos e respostas REST do Notifications Service."""

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict


class IncidentEventData(BaseModel):
    """Carga útil de domínio dentro do envelope do evento."""

    incident_id: uuid.UUID
    incident_version: int
    title: str
    category: str
    location: str
    priority: str
    previous_status: str | None = None
    status: str
    reporter_id: uuid.UUID
    assigned_technician_id: uuid.UUID | None = None
    actor_id: uuid.UUID
    actor_role: str
    resolution_notes: str | None = None


class IncidentEventEnvelope(BaseModel):
    """Contrato canónico de evento publicado pelo Incidents Service."""

    event_id: uuid.UUID
    event_type: str
    schema_version: int = 1
    occurred_at: datetime
    correlation_id: str | None = None
    producer_instance: str
    data: IncidentEventData


class NotificationResponse(BaseModel):
    """Representação pública de uma notificação armazenada."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_id: uuid.UUID
    incident_id: uuid.UUID
    incident_version: int
    event_type: str
    recipient_id: uuid.UUID | None
    recipient_role: str | None
    channel: str
    message: str
    payload: dict[str, Any]
    correlation_id: str | None
    processed_by_instance: str
    occurred_at: datetime
    processed_at: datetime


class NotificationListResponse(BaseModel):
    """Envelope paginado de listagem do histórico de notificações."""

    total: int
    limit: int
    offset: int
    items: list[NotificationResponse]


class NotificationStatsResponse(BaseModel):
    """Estatísticas agregadas para demonstrar escalabilidade e consumo concorrente."""

    total_notifications: int
    by_instance: dict[str, int]
    by_event_type: dict[str, int]
    this_instance_runtime: dict[str, int | str | bool]
