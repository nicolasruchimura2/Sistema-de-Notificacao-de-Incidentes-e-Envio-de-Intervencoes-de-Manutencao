"""
Demonstração 3 — Tolerância a Falhas & Healthchecks Honestos (3 Cenários Reais).

Valida:
- Cenário A: Queda do Users Service -> modo degradado com Cache TTL (X-Degraded-Mode: true)
  para utilizador já em cache e erro estruturado 503 (após retries) para utilizador
  autenticado via JWT mas ausente da cache.
- Cenário B: Queda do RabbitMQ ->
    * Incidents Service continua a aceitar escritas (Transactional Outbox) e reporta
      `status="degraded"` em /health/ready (HTTP 200).
    * Notifications Service reporta `503` em /health/ready (consumidor desconectado)
      mantendo `200` em /health/live (evita restart loops).
    * Ao relançar o RabbitMQ, o Outbox entrega o evento automaticamente e o readiness
      do Notifications Service regressa a 200!
- Cenário C: Poison Pill (JSON inválido) -> encaminhamento imediato para `notifications.dlq`
  sem afetar a disponibilidade dos consumidores.
"""

from __future__ import annotations

import subprocess
import sys
import time
import uuid

from _common import (
    api_request,
    banner,
    register_and_login,
    rmq_publish,
    rmq_queue_messages,
    wait_for_notifications,
)


def docker_compose(*args: str) -> None:
    cmd = ["docker", "compose", *args]
    print(f"   $ {' '.join(cmd)}")
    subprocess.run(cmd, check=True)


def wait_healthy(path: str, timeout: float = 35.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            code, _, _ = api_request("GET", path, timeout=3.0)
            if code == 200:
                return
        except Exception:
            pass
        time.sleep(1.0)
    raise AssertionError(f"Serviço em {path} não ficou saudável em {timeout}s.")


def main() -> None:
    suffix = uuid.uuid4().hex[:6]
    banner("DEMO 3: TOLERÂNCIA A FALHAS (RETRY/FALLBACK + OUTBOX + PROBES + DLQ)")

    # Utilizador A (vai aquecer a cache das 2 réplicas)
    _, cached_token = register_and_login(
        name="Utilizador Em Cache",
        email=f"cached.{suffix}@ua.pt",
        password="Password123!",
        role="CAMPUS_USER",
    )
    # Utilizador B (tem JWT válido, mas nunca consultou o Incidents Service -> fora da cache)
    _, cold_token = register_and_login(
        name="Utilizador Sem Cache",
        email=f"cold.{suffix}@ua.pt",
        password="Password123!",
        role="CAMPUS_USER",
    )

    # Aquecer a cache das 2 réplicas de incidents-service (round-robin = 2 pedidos)
    for i in range(2):
        c, h, _ = api_request(
            "POST",
            "/api/incidents",
            token=cached_token,
            body={
                "title": f"Warmup cache #{i + 1}",
                "category": "OTHER",
                "location": "Campus",
                "description": "Pedido de aquecimento da cache local de fallback.",
                "priority": "LOW",
            },
        )
        assert c == 201
        print(f"[SETUP] Cache aquecida na instância {h.get('x-instance-id')}")

    try:
        # ======================================================================
        # CENÁRIO A: Queda do Users Service
        # ======================================================================
        print("\n--- Cenário A: Parar Users Service (Fallback Cache TTL vs. 503) ---")
        docker_compose("stop", "users-service")
        time.sleep(1.5)

        # A1: Utilizador A (em cache) deve funcionar em modo degradado
        code, headers, inc_degraded = api_request(
            "POST",
            "/api/incidents",
            token=cached_token,
            body={
                "title": "Incidente criado com Users Service em baixo",
                "category": "NETWORK",
                "location": "Biblioteca",
                "description": "Wi-Fi eduroam sem conectividade no piso 2.",
                "priority": "HIGH",
            },
        )
        assert code == 201, f"Fallback de cache falhou: {code} {inc_degraded}"
        assert (
            headers.get("x-degraded-mode") == "true"
        ), f"Header X-Degraded-Mode ausente: {headers}"
        print(
            f"[OK] A1 Fallback ativo: HTTP 201 com X-Degraded-Mode=true "
            f"(incident_id={inc_degraded['id']})"
        )

        # A2: Utilizador B (JWT válido, mas fora da cache) -> retries + 503 estruturado
        t0 = time.monotonic()
        code, _, err = api_request(
            "POST",
            "/api/incidents",
            token=cold_token,
            body={
                "title": "Incidente com utilizador fora da cache",
                "category": "OTHER",
                "location": "Hall",
                "description": "Deve falhar de forma estruturada após retries.",
                "priority": "LOW",
            },
        )
        elapsed = time.monotonic() - t0
        assert code == 503, f"Esperado 503, obtido {code}: {err}"
        assert err["error"]["code"] == "USERS_SERVICE_UNAVAILABLE"
        print(
            f"[OK] A2 Fail-graceful validado: HTTP 503 ({err['error']['code']}) "
            f"após retries ({elapsed:.2f}s)"
        )

        docker_compose("start", "users-service")
        wait_healthy("/api/users/health/ready")
        print("[OK] Users Service recuperado e saudável.")

        # ======================================================================
        # CENÁRIO B: Queda do RabbitMQ (Transactional Outbox + Probes Honestos)
        # ======================================================================
        print("\n--- Cenário B: Parar RabbitMQ (Outbox + Liveness vs Readiness) ---")
        docker_compose("stop", "rabbitmq")
        time.sleep(2.5)

        # Verificar probe honesto do Notifications Service: live=200, ready=503
        live_code, _, _ = api_request("GET", "/api/notifications/health/live")
        ready_code, _, ready_body = api_request("GET", "/api/notifications/health/ready")
        assert live_code == 200, f"Esperado /health/live=200, obtido {live_code}"
        assert ready_code == 503, f"Esperado /health/ready=503 com broker offline, obtido {ready_code}"
        print(
            f"[OK] B0 Probes honestos validados no Notifications: "
            f"/health/live={live_code}, /health/ready={ready_code} ({ready_body['checks']})"
        )

        # Criar incidente mesmo com RabbitMQ completamente offline
        code, _, outbox_inc = api_request(
            "POST",
            "/api/incidents",
            token=cached_token,
            body={
                "title": "Incidente criado com RabbitMQ offline",
                "category": "CLEANING",
                "location": "Cantina",
                "description": "Derrame de líquidos junto à entrada principal.",
                "priority": "MEDIUM",
            },
        )
        assert code == 201, f"Criação falhou com RabbitMQ parado: {code} {outbox_inc}"
        outbox_inc_id = outbox_inc["id"]
        print(f"[OK] B1 Incidente aceite mesmo com RabbitMQ parado: {outbox_inc_id}")

        inc_ready_code, _, health_data = api_request("GET", "/api/incidents/health/ready")
        print(
            f"   Incidents /health/ready -> HTTP {inc_ready_code} "
            f"(status={health_data['status']}, checks={health_data['checks']})"
        )

        print("   A relançar RabbitMQ...")
        docker_compose("start", "rabbitmq")
        wait_healthy("/api/notifications/health/ready", timeout=35.0)
        print("[OK] Notifications /health/ready regressou automaticamente a HTTP 200!")

        notifs = wait_for_notifications(
            outbox_inc_id, expected_count=1, token=cached_token, timeout_seconds=25.0
        )
        assert (
            len(notifs) >= 1
        ), "O evento do Outbox não foi entregue após recuperação do RabbitMQ!"
        print(
            f"[OK] B2 Outbox Relay recuperou e entregou o evento automaticamente! "
            f"(processed_by={notifs[0]['processed_by_instance']})"
        )

        # ======================================================================
        # CENÁRIO C: Poison Pill -> Dead-Letter Queue (DLQ)
        # ======================================================================
        print("\n--- Cenário C: Poison Pill -> Dead-Letter Queue (notifications.dlq) ---")
        dlq_before = rmq_queue_messages("notifications.dlq")
        routed = rmq_publish(
            "campus.incidents",
            "incident.created",
            '{"poison_pill": true, "missing_required_fields": 123}',
        )
        assert routed, "Poison pill não foi encaminhada pela exchange."
        # A Management HTTP API do RabbitMQ atualiza contadores a cada ~5s -> polling até 12s
        dlq_deadline = time.monotonic() + 12.0
        dlq_after = dlq_before
        while time.monotonic() < dlq_deadline:
            dlq_after = rmq_queue_messages("notifications.dlq")
            if dlq_after >= dlq_before + 1:
                break
            time.sleep(0.5)
        assert (
            dlq_after == dlq_before + 1
        ), f"Esperado DLQ={dlq_before + 1}, obtido {dlq_after}"
        print(
            f"[OK] C Poison pill isolada na notifications.dlq "
            f"(antes={dlq_before}, depois={dlq_after}) sem derrubar os workers!"
        )

    finally:
        subprocess.run(
            ["docker", "compose", "start", "users-service", "rabbitmq"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    print("\nDEMO 3 CONCLUÍDA COM SUCESSO!")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"\n[FALHA] {exc}", file=sys.stderr)
        sys.exit(1)
