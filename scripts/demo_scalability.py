"""
Demonstração 4 — Escalabilidade Horizontal (REST Load Balancing + Competing Consumers).

Valida:
1. Camada HTTP/REST: Nginx distribui pedidos entre `incidents-service-1` e `incidents-service-2`
   (comprovado pelo header `X-Instance-Id`).
2. Camada Assíncrona: `notifications-service-1` e `notifications-service-2` consomem
   concorrentemente da mesma fila RabbitMQ (`prefetch_count=1`), comprovado pelo campo
   `processed_by_instance` e pelo endpoint `/api/notifications/stats`.
"""

from __future__ import annotations

import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from _common import api_request, banner, login_bootstrap_admin, register_and_login


def main() -> None:
    suffix = uuid.uuid4().hex[:6]
    total_requests = 16
    banner(f"DEMO 4: ESCALABILIDADE ({total_requests} INCIDENTES EM PARALELO)")

    _, token = register_and_login(
        name="Load Tester",
        email=f"scale.{suffix}@ua.pt",
        password="Password123!",
        role="CAMPUS_USER",
    )

    def create_one(i: int) -> tuple[int, str, str]:
        c, h, d = api_request(
            "POST",
            "/api/incidents",
            token=token,
            body={
                "title": f"Incidente de carga #{i + 1} ({suffix})",
                "category": "ACCESS",
                "location": f"Sala A{100 + i}",
                "description": "Leitor de cartões sem resposta durante teste de escalabilidade.",
                "priority": "MEDIUM",
            },
        )
        return c, h.get("x-instance-id", "unknown"), (d["id"] if c == 201 else "")

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(create_one, range(total_requests)))

    incident_ids = []
    rest_instances: Counter[str] = Counter()
    for c, inst, inc_id in results:
        assert c == 201, f"Falha num pedido de carga: HTTP {c}"
        rest_instances[inst] += 1
        incident_ids.append(inc_id)

    print("[REST Load Balancing — Incidents Service]:")
    for inst, count in sorted(rest_instances.items()):
        print(f"   {inst}: {count} pedidos atendidos")
    assert len(rest_instances) >= 2, (
        f"Esperadas >= 2 instâncias de incidents-service, obtido: {dict(rest_instances)}"
    )

    _, admin_token = login_bootstrap_admin()
    deadline = time.monotonic() + 20.0
    matched: list[dict] = []
    inc_set = set(incident_ids)
    while time.monotonic() < deadline:
        code, _, data = api_request(
            "GET", "/api/notifications?limit=500&offset=0", token=admin_token
        )
        if code == 200:
            matched = [n for n in data["items"] if n["incident_id"] in inc_set]
            if len(matched) >= total_requests:
                break
        time.sleep(0.5)

    assert (
        len(matched) == total_requests
    ), f"Esperadas {total_requests} notificações, recebidas {len(matched)}"

    consumer_instances = Counter(n["processed_by_instance"] for n in matched)
    print("\n[Competing Consumers — Notifications Service (neste lote)]:")
    for inst, count in sorted(consumer_instances.items()):
        print(f"   {inst}: {count} eventos processados")
    assert len(consumer_instances) >= 2, (
        f"Esperadas >= 2 instâncias consumidoras ativas, obtido: {dict(consumer_instances)}"
    )

    code, _, stats = api_request("GET", "/api/notifications/stats", token=admin_token)
    assert code == 200
    print("\n[GET /api/notifications/stats (acumulado global)]:")
    print(f"   total_notifications: {stats['total_notifications']}")
    print(f"   by_instance:         {stats['by_instance']}")
    print(f"   by_event_type:       {stats['by_event_type']}")

    print("\nDEMO 4 CONCLUÍDA COM SUCESSO!")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"\n[FALHA] {exc}", file=sys.stderr)
        sys.exit(1)
