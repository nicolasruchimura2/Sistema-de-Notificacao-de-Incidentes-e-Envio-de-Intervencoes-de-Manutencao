"""
Seed realista do Campus Sentinel (ESTGA / Universidade de Aveiro).

Popula utilizadores dos 3 papéis (usando a administradora bootstrap `amina@estga.pt`
para criar técnicos) e incidentes realistas de infraestruturas do campus em todos os
estados do ciclo de vida (OPEN, ASSIGNED, IN_PROGRESS, RESOLVED, CLOSED).

Credenciais:
  - ADMIN (bootstrap): amina@estga.pt        / Admin1234*
  - TECHNICIAN:        carlos.ferreira@ua.pt / Campus2026!
  - TECHNICIAN:        sofia.oliveira@ua.pt  / Campus2026!
  - CAMPUS_USER:       tiago.costa@ua.pt     / Campus2026!
  - CAMPUS_USER:       ines.ribeiro@ua.pt    / Campus2026!
"""

from __future__ import annotations

import sys
import time

from _common import api_request, banner, login_bootstrap_admin

DEFAULT_PASSWORD = "Campus2026!"


def ensure_user(
    name: str,
    email: str,
    role: str,
    department: str,
    *,
    admin_token: str | None = None,
):
    """Cria o utilizador se não existir (enviando JWT de admin para papéis privilegiados)."""
    code, _, _ = api_request(
        "POST",
        "/api/users",
        token=admin_token if role != "CAMPUS_USER" else None,
        body={
            "name": name,
            "email": email,
            "password": DEFAULT_PASSWORD,
            "role": role,
            "department": department,
        },
    )
    if code not in (201, 409):
        raise AssertionError(f"Erro ao registar {email}: HTTP {code}")

    code, _, auth = api_request(
        "POST",
        "/api/users/login",
        body={"email": email, "password": DEFAULT_PASSWORD},
    )
    assert code == 200, f"Erro no login de {email}: HTTP {code} {auth}"
    return auth["user"], auth["access_token"]


def create_incident(token: str, payload: dict) -> dict:
    code, _, inc = api_request("POST", "/api/incidents", token=token, body=payload)
    assert code == 201, f"Erro ao criar incidente: {code} {inc}"
    return inc


def assign(token: str, inc: dict, tech_id: str) -> dict:
    code, _, updated = api_request(
        "POST",
        f"/api/incidents/{inc['id']}/assign",
        token=token,
        headers={"If-Match": f'"{inc["version"]}"'},
        body={"technician_id": tech_id},
    )
    assert code == 200, f"Erro ao atribuir incidente: {code} {updated}"
    return updated


def change_status(token: str, inc: dict, status: str, notes: str) -> dict:
    code, _, updated = api_request(
        "PATCH",
        f"/api/incidents/{inc['id']}/status",
        token=token,
        headers={"If-Match": f'"{inc["version"]}"'},
        body={"status": status, "notes": notes},
    )
    assert code == 200, f"Erro ao mudar estado: {code} {updated}"
    return updated


def close(token: str, inc: dict, resolution_notes: str) -> dict:
    code, _, updated = api_request(
        "POST",
        f"/api/incidents/{inc['id']}/close",
        token=token,
        headers={"If-Match": f'"{inc["version"]}"'},
        body={"resolution_notes": resolution_notes},
    )
    assert code == 200, f"Erro ao encerrar incidente: {code} {updated}"
    return updated


def wait_ready(timeout: float = 40.0) -> None:
    """Aguarda readiness dos 3 serviços (incluindo bindings RabbitMQ) antes de popular."""
    urls = (
        "/api/users/health/ready",
        "/api/incidents/health/ready",
        "/api/notifications/health/ready",
    )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if all(api_request("GET", u, timeout=3.0)[0] == 200 for u in urls):
                return
        except Exception:
            pass
        time.sleep(1.0)
    raise AssertionError("Serviços não ficaram prontos (/health/ready) dentro do tempo limite.")


def main() -> None:
    banner("SEED REALISTA DO CAMPUS SENTINEL (ESTGA / UA)")
    wait_ready()

    # 1. Login na administradora inicial (bootstrap) + criação dos restantes utilizadores
    admin, admin_tok = login_bootstrap_admin()
    tech_av, tech_av_tok = ensure_user(
        "Carlos Ferreira",
        "carlos.ferreira@ua.pt",
        "TECHNICIAN",
        "Manutenção Elétrica e AV",
        admin_token=admin_tok,
    )
    tech_net, tech_net_tok = ensure_user(
        "Sofia Oliveira",
        "sofia.oliveira@ua.pt",
        "TECHNICIAN",
        "Redes e Sistemas",
        admin_token=admin_tok,
    )
    _, student_tok = ensure_user(
        "Tiago Costa", "tiago.costa@ua.pt", "CAMPUS_USER", "LEIA — Estudante"
    )
    _, prof_tok = ensure_user(
        "Inês Ribeiro", "ines.ribeiro@ua.pt", "CAMPUS_USER", "Docente — ESTGA"
    )
    print(f"[OK] Admin bootstrap autenticado: {admin['email']}")
    print("[OK] 2 técnicos (via Admin JWT) + 2 utilizadores do campus prontos")

    # 2. Incidentes realistas do campus em vários estados do ciclo de vida
    inc1 = create_incident(
        student_tok,
        {
            "title": "Leitor de cartões bloqueado na entrada da Biblioteca",
            "category": "ACCESS",
            "priority": "CRITICAL",
            "location": "Biblioteca — Entrada Principal",
            "description": "O torniquete não reconhece cartões de estudante e mantém a porta bloqueada.",
        },
    )
    print(f"[OK] [OPEN]        {inc1['title']}")

    inc2 = create_incident(
        prof_tok,
        {
            "title": "Quadro elétrico a disparar no Laboratório de Redes",
            "category": "ELECTRICAL",
            "priority": "HIGH",
            "location": "Edifício B — Laboratório B203",
            "description": "O disjuntor da fila de bancadas dispara sempre que são ligadas mais de 6 estações de trabalho.",
        },
    )
    print(f"[OK] [OPEN]        {inc2['title']}")

    inc3 = create_incident(
        prof_tok,
        {
            "title": "Projetor sem sinal HDMI no Auditório Principal",
            "category": "EQUIPMENT",
            "priority": "HIGH",
            "location": "Edifício A — Auditório 1",
            "description": "O projetor liga normalmente, mas não deteta sinal HDMI nem USB-C da mesa de docente.",
        },
    )
    inc3 = assign(admin_tok, inc3, tech_av["id"])
    print(f"[OK] [ASSIGNED]    {inc3['title']}")

    inc4 = create_incident(
        student_tok,
        {
            "title": "Ligação Wi-Fi eduroam indisponível no Piso 2",
            "category": "NETWORK",
            "priority": "HIGH",
            "location": "Edifício C — Piso 2 (Salas C201–C208)",
            "description": "Os pontos de acesso deixaram de atribuir endereço IP na rede eduroam desde as 10h00.",
        },
    )
    inc4 = assign(admin_tok, inc4, tech_net["id"])
    inc4 = change_status(
        tech_net_tok,
        inc4,
        "IN_PROGRESS",
        "A inspecionar switch de distribuição do bastidor C2 e a reiniciar os APs.",
    )
    print(f"[OK] [IN_PROGRESS] {inc4['title']}")

    inc5 = create_incident(
        student_tok,
        {
            "title": "Derrame de líquidos no corredor junto à Cantina",
            "category": "CLEANING",
            "priority": "MEDIUM",
            "location": "Edifício Central — Corredor da Cantina",
            "description": "Piso escorregadio junto às máquinas de venda automática com risco de queda.",
        },
    )
    inc5 = assign(admin_tok, inc5, tech_av["id"])
    inc5 = change_status(
        tech_av_tok,
        inc5,
        "IN_PROGRESS",
        "Equipa de limpeza acionada no local com sinalização de piso molhado.",
    )
    inc5 = change_status(
        tech_av_tok,
        inc5,
        "RESOLVED",
        "Área higienizada, seca e segura para circulação.",
    )
    print(f"[OK] [RESOLVED]    {inc5['title']}")

    inc6 = create_incident(
        prof_tok,
        {
            "title": "Climatização inoperacional na Sala A105",
            "category": "ROOM_UNAVAILABLE",
            "priority": "MEDIUM",
            "location": "Edifício A — Sala A105",
            "description": "Sistema de aquecimento/ar condicionado desligado e sala sem ventilação adequada para aula.",
        },
    )
    inc6 = assign(admin_tok, inc6, tech_av["id"])
    inc6 = change_status(
        tech_av_tok, inc6, "IN_PROGRESS", "Verificação do termóstato e unidade exterior."
    )
    inc6 = change_status(
        tech_av_tok,
        inc6,
        "RESOLVED",
        "Disjuntor da unidade exterior reposto e climatização estabilizada.",
    )
    inc6 = close(
        tech_av_tok,
        inc6,
        "Validado com a docente da sala A105. Intervenção encerrada.",
    )
    print(f"[OK] [CLOSED]      {inc6['title']}")

    time.sleep(2.0)
    code, _, stats = api_request("GET", "/api/notifications/stats", token=admin_tok)
    if code == 200:
        print(
            f"\n[OK] Notificações geradas automaticamente: {stats['total_notifications']} "
            f"(distribuição: {stats['by_instance']})"
        )

    print("\nContas prontas a usar:")
    print("  ADMIN:       amina@estga.pt        (password: Admin1234*)")
    print("  TECHNICIAN:  carlos.ferreira@ua.pt (password: Campus2026!)")
    print("  TECHNICIAN:  sofia.oliveira@ua.pt  (password: Campus2026!)")
    print("  CAMPUS_USER: tiago.costa@ua.pt     (password: Campus2026!)")
    print("  CAMPUS_USER: ines.ribeiro@ua.pt    (password: Campus2026!)")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"\n[FALHA] {exc}", file=sys.stderr)
        sys.exit(1)
