"""
Demonstração 1 — Fluxo End-to-End (Requisitos Funcionais 1 a 11 + Auth JWT).

Valida:
- Probes /health/live e /health/ready de todos os serviços
- Criação, login JWT e listagem paginada de utilizadores nos 3 papéis lógicos
- Proteção 401 Unauthorized sem token ou com token inválido
- Criação, consulta, atribuição, atualização de estado e encerramento de incidentes
- Controlo de papéis (403 Forbidden para CAMPUS_USER em operações de manutenção)
- Máquina de estados (bloqueio de mutações após CLOSED)
- Emissão assíncrona de eventos e histórico persistido no Notifications Service
"""

from __future__ import annotations

import sys
import uuid

from _common import api_request, banner, register_and_login, wait_for_notifications


def main() -> None:
    suffix = uuid.uuid4().hex[:6]
    banner("DEMO 1: FLUXO END-TO-END, AUTH JWT & REGRAS DE DOMÍNIO")

    # 1. Healthchecks (liveness e readiness)
    for path in (
        "/health",
        "/api/users/health/live",
        "/api/users/health/ready",
        "/api/incidents/health/live",
        "/api/incidents/health/ready",
        "/api/notifications/health/live",
        "/api/notifications/health/ready",
    ):
        code, headers, data = api_request("GET", path)
        assert code == 200, f"Healthcheck falhou em {path}: {code} {data}"
        print(f"[OK] GET {path} -> {code} (instance={headers.get('x-instance-id', 'gateway')})")

    # 1b. Validar exposição da chave pública JWKS (RFC 7517 / RS256)
    code, _, jwks = api_request("GET", "/api/users/.well-known/jwks.json")
    assert code == 200 and jwks.get("keys") and jwks["keys"][0]["alg"] == "RS256", (
        f"JWKS inválido: {code} {jwks}"
    )
    print(f"[OK] JWKS RS256 ativo: kid={jwks['keys'][0]['kid']} (kty={jwks['keys'][0]['kty']})")

    # 2. Provar bloqueio de escalada de privilégios no registo público (403 Forbidden)
    code, _, err = api_request(
        "POST",
        "/api/users",
        body={
            "name": "Intruso Admin",
            "email": f"intruso.{suffix}@ua.pt",
            "password": "HackPassword123!",
            "role": "ADMIN",
        },
    )
    assert code == 403, f"Esperado 403 em auto-registo ADMIN, obtido {code}: {err}"
    print(f"[OK] Proteção anti-escalada validada: auto-registo ADMIN bloqueado com 403 ({err['error']['code']})")

    # 3. Criar utilizadores dos 3 papéis e autenticar via JWT (papéis privilegiados via admin bootstrap)
    campus_user, campus_token = register_and_login(
        name="Ana Estudante",
        email=f"ana.{suffix}@ua.pt",
        password="CampusUser2026!",
        role="CAMPUS_USER",
        department="ESTGA",
    )
    other_user, other_campus_token = register_and_login(
        name="Outro Estudante",
        email=f"outro.{suffix}@ua.pt",
        password="CampusUser2026!",
        role="CAMPUS_USER",
        department="ESTGA",
    )
    technician, tech_token = register_and_login(
        name="Carlos Técnico",
        email=f"carlos.{suffix}@ua.pt",
        password="TechUser2026!",
        role="TECHNICIAN",
        department="Manutenção",
    )
    admin, admin_token = register_and_login(
        name="Marta Operadora",
        email=f"marta.{suffix}@ua.pt",
        password="AdminUser2026!",
        role="ADMIN",
        department="Operações Campus",
    )
    print(f"[OK] Utilizadores criados e autenticados via JWT (CAMPUS_USER, TECHNICIAN, ADMIN)")

    # 4. Validar 401 Unauthorized sem token em GETs e POSTs protegidos
    for protected_get in ("/api/users", "/api/incidents", "/api/notifications"):
        code, _, err = api_request("GET", protected_get)
        assert code == 401, f"Esperado 401 em GET {protected_get} sem token, obtido {code}: {err}"
    print("[OK] Proteção de leitura validada: GET /users, /incidents e /notifications exigem JWT (401)")

    code, _, err = api_request(
        "POST",
        "/api/incidents",
        body={
            "title": "Tentativa sem autenticação",
            "category": "OTHER",
            "location": "Hall",
            "description": "Deve falhar com 401 Unauthorized.",
            "priority": "LOW",
        },
    )
    assert code == 401, f"Esperado 401 sem token, obtido {code}: {err}"
    print(f"[OK] Autenticação JWT validada: POST sem token rejeitado com 401 ({err['error']['code']})")

    # 5. Listar utilizadores paginados filtrando técnicos (como ADMIN) + privacidade de CAMPUS_USER
    code, _, data = api_request(
        "GET", "/api/users?role=TECHNICIAN&limit=10&offset=0", token=admin_token
    )
    assert code == 200 and data["total"] >= 1 and data["limit"] == 10
    print(f"[OK] Listagem paginada de técnicos (ADMIN): total={data['total']}, limit={data['limit']}")

    code, _, err_cu = api_request("GET", "/api/users", token=campus_token)
    assert code == 403 and err_cu["error"]["code"] == "ADMIN_REQUIRED"
    code, _, err_tech = api_request("GET", "/api/users", token=tech_token)
    assert code == 403 and err_tech["error"]["code"] == "ADMIN_REQUIRED"
    code, _, me = api_request("GET", "/api/users/me", token=campus_token)
    assert code == 200 and me["id"] == campus_user["id"]
    print("[OK] GET /api/users restrito estritamente a ADMIN (403 para CAMPUS_USER/TECHNICIAN; /me=200)")

    # 5. CAMPUS_USER cria incidente autenticado com JWT
    code, headers, incident = api_request(
        "POST",
        "/api/incidents",
        token=campus_token,
        body={
            "title": "Projetor sem sinal HDMI na Sala B104",
            "category": "EQUIPMENT",
            "location": "Edifício B - Sala 104",
            "description": "O projetor liga mas apresenta ecrã azul sem deteção HDMI.",
            "priority": "HIGH",
        },
    )
    assert code == 201, f"Falha ao criar incidente: {code} {incident}"
    inc_id = incident["id"]
    print(
        f"[OK] Incidente criado: id={inc_id}, status={incident['status']}, "
        f"version={incident['version']}, ETag={headers.get('etag')}, "
        f"handled_by={headers.get('x-instance-id')}"
    )

    # 6. Validar isolamento de leitura: outro CAMPUS_USER não pode abrir incidente alheio (403)
    code, _, err = api_request(
        "GET", f"/api/incidents/{inc_id}", token=other_campus_token
    )
    assert code == 403, f"Esperado 403 para outro CAMPUS_USER em GET incidente, obtido {code}: {err}"
    print(f"[OK] Isolamento de incidentes validado: outro CAMPUS_USER recebeu 403 ({err['error']['code']})")

    # 7. Validar autorização por papel: CAMPUS_USER tenta atribuir -> 403
    code, _, err = api_request(
        "POST",
        f"/api/incidents/{inc_id}/assign",
        token=campus_token,
        headers={"If-Match": '"1"'},
        body={"technician_id": technician["id"]},
    )
    assert code == 403, f"Esperado 403 para CAMPUS_USER, obtido {code}: {err}"
    print(f"[OK] Autorização validada: CAMPUS_USER recebeu 403 ({err['error']['code']})")

    # 7. ADMIN atribui ao TECHNICIAN (usando header If-Match)
    code, _, incident = api_request(
        "POST",
        f"/api/incidents/{inc_id}/assign",
        token=admin_token,
        headers={"If-Match": '"1"'},
        body={"technician_id": technician["id"]},
    )
    assert code == 200 and incident["status"] == "ASSIGNED" and incident["version"] == 2
    print(
        f"[OK] Incidente atribuído: status={incident['status']}, "
        f"version={incident['version']}, technician={incident['assigned_technician_id']}"
    )

    # 8. TECHNICIAN muda estado para IN_PROGRESS (usando expected_version no body)
    code, _, incident = api_request(
        "PATCH",
        f"/api/incidents/{inc_id}/status",
        token=tech_token,
        body={
            "status": "IN_PROGRESS",
            "notes": "A inspecionar cabo HDMI e porta de entrada.",
            "expected_version": 2,
        },
    )
    assert code == 200 and incident["status"] == "IN_PROGRESS" and incident["version"] == 3
    print(f"[OK] Estado atualizado: status={incident['status']}, version={incident['version']}")

    # 9. TECHNICIAN muda estado para RESOLVED
    code, _, incident = api_request(
        "PATCH",
        f"/api/incidents/{inc_id}/status",
        token=tech_token,
        body={
            "status": "RESOLVED",
            "notes": "Cabo HDMI substituído; projeção funcional.",
            "expected_version": 3,
        },
    )
    assert code == 200 and incident["status"] == "RESOLVED" and incident["version"] == 4
    print(f"[OK] Estado atualizado: status={incident['status']}, version={incident['version']}")

    # 10. TECHNICIAN encerra o incidente
    code, _, incident = api_request(
        "POST",
        f"/api/incidents/{inc_id}/close",
        token=tech_token,
        headers={"If-Match": '"4"'},
        body={"resolution_notes": "Validado com docente da sala. Encerrado."},
    )
    assert code == 200 and incident["status"] == "CLOSED" and incident["version"] == 5
    print(f"[OK] Incidente encerrado: status={incident['status']}, version={incident['version']}")

    # 11. Máquina de estados: tentar modificar incidente CLOSED -> 409
    code, _, err = api_request(
        "PATCH",
        f"/api/incidents/{inc_id}/status",
        token=admin_token,
        body={"status": "IN_PROGRESS", "expected_version": 5},
    )
    assert code == 409, f"Esperado 409 em incidente CLOSED, obtido {code}: {err}"
    print(f"[OK] Máquina de estados validada: mutação após CLOSED rejeitada ({err['error']['code']})")

    # 12. Verificar histórico assíncrono no Notifications Service (5 eventos esperados)
    notifications = wait_for_notifications(
        inc_id, expected_count=5, token=campus_token, timeout_seconds=15.0
    )
    assert (
        len(notifications) == 5
    ), f"Esperadas 5 notificações, encontradas {len(notifications)}"
    # Outro CAMPUS_USER não deve ver notificações do incidente da Ana
    code, _, other_notifs = api_request(
        "GET", f"/api/notifications?incident_id={inc_id}", token=other_campus_token
    )
    assert code == 200 and other_notifs["total"] == 0, "Outro CAMPUS_USER viu notificações alheias!"
    # CAMPUS_USER não pode aceder a /stats (403)
    code, _, _ = api_request("GET", "/api/notifications/stats", token=campus_token)
    assert code == 403, f"Esperado 403 em /stats para CAMPUS_USER, obtido {code}"
    print("[OK] Isolamento de notificações e /stats validado no servidor")
    print(f"\n[OK] Histórico assíncrono completo ({len(notifications)} eventos processados):")
    for n in notifications:
        print(
            f"   v{n['incident_version']} | {n['event_type']:23s} | "
            f"by={n['processed_by_instance']} | {n['message']}"
        )

    print("\nDEMO 1 CONCLUÍDA COM SUCESSO!")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"\n[FALHA] {exc}", file=sys.stderr)
        sys.exit(1)
