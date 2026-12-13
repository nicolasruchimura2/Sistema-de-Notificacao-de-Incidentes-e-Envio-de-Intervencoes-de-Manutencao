"""
Regras de negócio puras: Máquina de Estados e Autorização por Papéis Lógicos.

Isolar estas regras num módulo dedicado torna-as fáceis de testar, auditar
e explicar durante a avaliação.
"""

from fastapi import status

from app.schemas import IncidentStatus
from shared.observability import ServiceError

# Papéis autorizados a gerir intervenções de manutenção
MAINTENANCE_ROLES = {"TECHNICIAN", "ADMIN"}
ALL_ROLES = {"CAMPUS_USER", "TECHNICIAN", "ADMIN"}

# Transições válidas para PATCH /status (assign e close têm endpoints dedicados)
ALLOWED_STATUS_TRANSITIONS: dict[IncidentStatus, set[IncidentStatus]] = {
    IncidentStatus.OPEN: set(),  # De OPEN deve passar por /assign (ou /close por ADMIN)
    IncidentStatus.ASSIGNED: {
        IncidentStatus.IN_PROGRESS,
        IncidentStatus.RESOLVED,
    },
    IncidentStatus.IN_PROGRESS: {
        IncidentStatus.RESOLVED,
        IncidentStatus.ASSIGNED,
    },
    IncidentStatus.RESOLVED: {
        IncidentStatus.IN_PROGRESS,
    },
    IncidentStatus.CLOSED: set(),  # Estado terminal
}


def ensure_role(actor_role: str, allowed_roles: set[str], action_name: str) -> None:
    """Garante que o papel lógico do ator tem permissão para a operação solicitada."""
    if actor_role not in allowed_roles:
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN_ROLE",
            message=(
                f"O papel '{actor_role}' não tem permissão para '{action_name}'. "
                f"Papéis permitidos: {sorted(allowed_roles)}."
            ),
            details={
                "actor_role": actor_role,
                "allowed_roles": sorted(allowed_roles),
                "action": action_name,
            },
        )


def validate_status_transition(
    current: IncidentStatus, target: IncidentStatus
) -> None:
    """Valida se a transição de estado é permitida pela máquina de estados."""
    if current == IncidentStatus.CLOSED:
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="INCIDENT_ALREADY_CLOSED",
            message="O incidente já se encontra encerrado (CLOSED) e não pode ser modificado.",
            details={"current_status": current.value, "target_status": target.value},
        )
    if target == IncidentStatus.CLOSED:
        raise ServiceError(
            status_code=422,
            code="USE_CLOSE_ENDPOINT",
            message="Para encerrar um incidente utilize o endpoint dedicado POST /{incident_id}/close.",
            details={"current_status": current.value, "target_status": target.value},
        )
    allowed = ALLOWED_STATUS_TRANSITIONS.get(current, set())
    if target not in allowed:
        raise ServiceError(
            status_code=422,
            code="INVALID_STATUS_TRANSITION",
            message=(
                f"Transição de estado inválida de '{current.value}' para '{target.value}'. "
                f"Transições permitidas: {[s.value for s in sorted(allowed, key=lambda x: x.value)]}."
            ),
            details={
                "current_status": current.value,
                "target_status": target.value,
                "allowed_targets": [s.value for s in sorted(allowed, key=lambda x: x.value)],
            },
        )


def validate_can_assign(current: IncidentStatus) -> None:
    """Valida se um incidente pode ser (re)atribuído a um técnico."""
    if current == IncidentStatus.CLOSED:
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="INCIDENT_ALREADY_CLOSED",
            message="Não é possível atribuir um incidente já encerrado.",
            details={"current_status": current.value},
        )


def validate_can_close(current: IncidentStatus, actor_role: str) -> None:
    """Valida se um incidente pode ser encerrado pelo ator atual."""
    if current == IncidentStatus.CLOSED:
        raise ServiceError(
            status_code=status.HTTP_409_CONFLICT,
            code="INCIDENT_ALREADY_CLOSED",
            message="O incidente já se encontra encerrado.",
            details={"current_status": current.value},
        )
    if current == IncidentStatus.OPEN and actor_role != "ADMIN":
        raise ServiceError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="ADMIN_REQUIRED_TO_CLOSE_OPEN_INCIDENT",
            message="Apenas um ADMIN pode encerrar diretamente um incidente ainda em estado OPEN.",
            details={"current_status": current.value, "actor_role": actor_role},
        )
