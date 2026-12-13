"""Testes unitários de contrato de eventos e formatação no Notifications Service."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from conftest import import_service_module


@pytest.fixture
def notif_mods():
    schemas = import_service_module("notifications_service", "app.schemas")
    consumer = import_service_module("notifications_service", "app.consumer")
    return schemas, consumer


def _sample_payload(event_type: str, **overrides):
    reporter_id = str(uuid.uuid4())
    tech_id = str(uuid.uuid4())
    data = {
        "incident_id": str(uuid.uuid4()),
        "incident_version": 2,
        "title": "Projetor avariado",
        "category": "EQUIPMENT",
        "location": "Sala B104",
        "priority": "HIGH",
        "previous_status": "OPEN",
        "status": "ASSIGNED",
        "reporter_id": reporter_id,
        "assigned_technician_id": tech_id,
        "actor_id": str(uuid.uuid4()),
        "actor_role": "ADMIN",
        "resolution_notes": None,
    }
    data.update(overrides)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "correlation_id": "corr-123",
        "producer_instance": "incidents-service-1",
        "data": data,
    }


def test_valid_envelope_and_formatting_for_all_event_types(notif_mods):
    schemas, consumer = notif_mods

    # incident.created -> destinatário é o reporter (CAMPUS_USER)
    env_created = schemas.IncidentEventEnvelope.model_validate(
        _sample_payload("incident.created", status="OPEN", previous_status=None)
    )
    rec_id, rec_role, msg = consumer._format_notification(env_created)
    assert rec_id == env_created.data.reporter_id
    assert rec_role == "CAMPUS_USER"
    assert "Novo incidente registado" in msg

    # incident.assigned -> destinatário é o técnico (TECHNICIAN)
    env_assigned = schemas.IncidentEventEnvelope.model_validate(
        _sample_payload("incident.assigned")
    )
    rec_id, rec_role, msg = consumer._format_notification(env_assigned)
    assert rec_id == env_assigned.data.assigned_technician_id
    assert rec_role == "TECHNICIAN"
    assert "atribuído ao técnico" in msg

    # incident.status_updated -> destinatário é o reporter
    env_upd = schemas.IncidentEventEnvelope.model_validate(
        _sample_payload(
            "incident.status_updated",
            previous_status="ASSIGNED",
            status="IN_PROGRESS",
        )
    )
    _, _, msg = consumer._format_notification(env_upd)
    assert "ASSIGNED" in msg and "IN_PROGRESS" in msg

    # incident.closed -> inclui resolution_notes
    env_closed = schemas.IncidentEventEnvelope.model_validate(
        _sample_payload(
            "incident.closed",
            status="CLOSED",
            resolution_notes="Substituído cabo HDMI.",
        )
    )
    _, _, msg = consumer._format_notification(env_closed)
    assert "ENCERRADO" in msg and "Substituído cabo HDMI." in msg


def test_poison_pill_fails_validation(notif_mods):
    schemas, _ = notif_mods
    with pytest.raises(ValidationError):
        schemas.IncidentEventEnvelope.model_validate({"poison_pill": True})
