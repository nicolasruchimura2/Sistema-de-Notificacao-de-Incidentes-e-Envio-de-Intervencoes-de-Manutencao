"""Esquemas Pydantic (contratos REST) do Incidents Service."""

import uuid
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class IncidentCategory(str, Enum):
    EQUIPMENT = "EQUIPMENT"
    ROOM_UNAVAILABLE = "ROOM_UNAVAILABLE"
    CLEANING = "CLEANING"
    ELECTRICAL = "ELECTRICAL"
    NETWORK = "NETWORK"
    ACCESS = "ACCESS"
    OTHER = "OTHER"


class IncidentPriority(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class IncidentStatus(str, Enum):
    OPEN = "OPEN"
    ASSIGNED = "ASSIGNED"
    IN_PROGRESS = "IN_PROGRESS"
    RESOLVED = "RESOLVED"
    CLOSED = "CLOSED"


class IncidentCreate(BaseModel):
    """Payload para registo de um novo incidente no campus."""

    title: str = Field(
        ...,
        min_length=3,
        max_length=160,
        examples=["Projetor sem imagem na Sala B104"],
    )
    category: IncidentCategory = Field(..., examples=[IncidentCategory.EQUIPMENT])
    location: str = Field(
        ...,
        min_length=2,
        max_length=160,
        examples=["Edifício B - Sala 104"],
    )
    description: str = Field(
        ...,
        min_length=5,
        max_length=2000,
        examples=["O projetor liga mas não deteta sinal HDMI."],
    )
    priority: IncidentPriority = Field(
        default=IncidentPriority.MEDIUM, examples=[IncidentPriority.HIGH]
    )


class IncidentAssignRequest(BaseModel):
    """Payload para atribuição de um incidente a um técnico de manutenção."""

    technician_id: uuid.UUID = Field(
        ..., description="UUID de um utilizador com papel TECHNICIAN"
    )
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="Versão esperada para OCC (opcional se enviado via header If-Match)",
    )


class IncidentStatusUpdateRequest(BaseModel):
    """Payload para atualização do estado de um incidente."""

    status: IncidentStatus = Field(
        ...,
        description="Novo estado (IN_PROGRESS, RESOLVED ou ASSIGNED)",
        examples=[IncidentStatus.IN_PROGRESS],
    )
    notes: str | None = Field(
        default=None,
        max_length=2000,
        description="Notas técnicas opcionais sobre a intervenção",
    )
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="Versão esperada para OCC (opcional se enviado via header If-Match)",
    )


class IncidentCloseRequest(BaseModel):
    """Payload para encerramento definitivo de um incidente."""

    resolution_notes: str | None = Field(
        default=None,
        max_length=2000,
        examples=["Cabo HDMI substituído e equipamento testado com sucesso."],
    )
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="Versão esperada para OCC (opcional se enviado via header If-Match)",
    )


class IncidentResponse(BaseModel):
    """Representação completa de um incidente."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    title: str
    category: IncidentCategory
    location: str
    description: str
    priority: IncidentPriority
    status: IncidentStatus
    reporter_id: uuid.UUID
    assigned_technician_id: uuid.UUID | None
    resolution_notes: str | None
    version: int
    created_at: datetime
    updated_at: datetime
    closed_at: datetime | None


class IncidentListResponse(BaseModel):
    """Envelope paginado de listagem de incidentes."""

    total: int
    limit: int
    offset: int
    items: list[IncidentResponse]
