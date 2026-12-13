"""Testes unitários da máquina de estados e regras de papéis do Incidents Service."""

from __future__ import annotations

import pytest

from conftest import import_service_module
from shared.observability import ServiceError


@pytest.fixture
def incident_domain():
    schemas = import_service_module("incidents_service", "app.schemas")
    sm = import_service_module("incidents_service", "app.state_machine")
    return schemas, sm


def test_ensure_role_allows_and_blocks(incident_domain):
    _, sm = incident_domain
    sm.ensure_role("ADMIN", sm.MAINTENANCE_ROLES, "assign_incident")
    sm.ensure_role("TECHNICIAN", sm.MAINTENANCE_ROLES, "assign_incident")

    with pytest.raises(ServiceError) as exc:
        sm.ensure_role("CAMPUS_USER", sm.MAINTENANCE_ROLES, "assign_incident")
    assert exc.value.status_code == 403
    assert exc.value.code == "FORBIDDEN_ROLE"


def test_valid_status_transitions(incident_domain):
    schemas, sm = incident_domain
    st = schemas.IncidentStatus

    sm.validate_status_transition(st.ASSIGNED, st.IN_PROGRESS)
    sm.validate_status_transition(st.ASSIGNED, st.RESOLVED)
    sm.validate_status_transition(st.IN_PROGRESS, st.RESOLVED)
    sm.validate_status_transition(st.IN_PROGRESS, st.ASSIGNED)
    sm.validate_status_transition(st.RESOLVED, st.IN_PROGRESS)


def test_invalid_status_transitions(incident_domain):
    schemas, sm = incident_domain
    st = schemas.IncidentStatus

    # De OPEN tem de passar por /assign primeiro
    with pytest.raises(ServiceError) as exc:
        sm.validate_status_transition(st.OPEN, st.IN_PROGRESS)
    assert exc.value.status_code == 422
    assert exc.value.code == "INVALID_STATUS_TRANSITION"

    # Fechar deve usar /close
    with pytest.raises(ServiceError) as exc:
        sm.validate_status_transition(st.RESOLVED, st.CLOSED)
    assert exc.value.status_code == 422
    assert exc.value.code == "USE_CLOSE_ENDPOINT"

    # Estado CLOSED é terminal
    with pytest.raises(ServiceError) as exc:
        sm.validate_status_transition(st.CLOSED, st.IN_PROGRESS)
    assert exc.value.status_code == 409
    assert exc.value.code == "INCIDENT_ALREADY_CLOSED"


def test_close_rules_by_role_and_state(incident_domain):
    schemas, sm = incident_domain
    st = schemas.IncidentStatus

    # ADMIN pode encerrar diretamente um incidente OPEN
    sm.validate_can_close(st.OPEN, "ADMIN")
    # TECHNICIAN não pode encerrar diretamente um incidente OPEN
    with pytest.raises(ServiceError) as exc:
        sm.validate_can_close(st.OPEN, "TECHNICIAN")
    assert exc.value.status_code == 403
    assert exc.value.code == "ADMIN_REQUIRED_TO_CLOSE_OPEN_INCIDENT"

    # TECHNICIAN pode encerrar a partir de ASSIGNED / IN_PROGRESS / RESOLVED
    sm.validate_can_close(st.ASSIGNED, "TECHNICIAN")
    sm.validate_can_close(st.IN_PROGRESS, "TECHNICIAN")
    sm.validate_can_close(st.RESOLVED, "TECHNICIAN")

    # Já encerrado -> 409
    with pytest.raises(ServiceError) as exc:
        sm.validate_can_close(st.CLOSED, "ADMIN")
    assert exc.value.status_code == 409


def test_assign_blocked_when_closed(incident_domain):
    schemas, sm = incident_domain
    st = schemas.IncidentStatus

    sm.validate_can_assign(st.OPEN)
    sm.validate_can_assign(st.ASSIGNED)
    with pytest.raises(ServiceError) as exc:
        sm.validate_can_assign(st.CLOSED)
    assert exc.value.status_code == 409
