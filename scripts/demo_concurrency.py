"""
Demonstração 2 — Coordenação Distribuída (OCC + Idempotência).

Valida dois mecanismos complementares de coordenação:
1. Optimistic Concurrency Control (OCC): duas atualizações simultâneas sobre a
   mesma versão (v=1) resultam em exatamente 1 sucesso (200) e 1 conflito (409).
2. Idempotência no Notifications Service: reenviar manualmente um evento com o
   mesmo `event_id` para o RabbitMQ não gera notificação duplicada na BD.
"""

from __future__ import annotations

import json
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from _common import (
    api_request,
    banner,
    register_and_login,
    rmq_publish,
    wait_for_notifications,
)


def main() -> None:
    suffix = uuid.uuid4().hex[:6]
    banner("DEMO 2: COORDENAÇÃO — OCC (409 CONFLICT) & IDEMPOTÊNCIA")

    _, reporter_token = register_and_login(
        name="Reporter OCC",
        email=f"rep.occ.{suffix}@ua.pt",
        password="Password123!",
        role="CAMPUS_USER",
    )
    tech_a, _ = register_and_login(
        name="Técnico A",
        email=f"techa.{suffix}@ua.pt",
        password="Password123!",
        role="TECHNICIAN",
    )
    tech_b, _ = register_and_login(
        name="Técnico B",
        email=f"techb.{suffix}@ua.pt",
        password="Password123!",
        role="TECHNICIAN",
    )
    _, admin_token = register_and_login(
        name="Admin OCC",
        email=f"admin.occ.{suffix}@ua.pt",
        password="Password123!",
        role="ADMIN",
    )

    code, _, incident = api_request(
        "POST",
        "/api/incidents",
        token=reporter_token,
        body={
            "title": "Quadro elétrico a disparar no Bloco C",
            "category": "ELECTRICAL",
            "location": "Edifício C - Piso 1",
            "description": "Disjuntor das tomadas dispara quando se ligam computadores.",
            "priority": "CRITICAL",
        },
    )
    assert code == 201
    inc_id = incident["id"]
    print(f"[OK] Incidente criado em v=1: {inc_id}")

    # --- TESTE 1: Duas atribuições concorrentes sobre v=1 ---
    def assign_task(tech_id: str):
        return api_request(
            "POST",
            f"/api/incidents/{inc_id}/assign",
            token=admin_token,
            headers={"If-Match": '"1"'},
            body={"technician_id": tech_id},
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(assign_task, tech_a["id"])
        f2 = pool.submit(assign_task, tech_b["id"])
        results = [f1.result(), f2.result()]

    statuses = sorted(r[0] for r in results)
    for idx, (st, hdrs, body) in enumerate(results, start=1):
        detail = (
            f"v={body['version']} tech={body['assigned_technician_id']}"
            if st == 200
            else f"code={body['error']['code']}"
        )
        print(
            f"   Pedido concorrente #{idx}: HTTP {st} | "
            f"instance={hdrs.get('x-instance-id')} | {detail}"
        )

    assert statuses == [200, 409], f"Esperado [200, 409], obtido {statuses}"
    print("[OK] OCC validado: 1 pedido venceu (200) e o concorrente recebeu 409 Conflict!")

    # --- TESTE 2: Idempotência contra eventos duplicados ---
    notifs = wait_for_notifications(
        inc_id, expected_count=2, token=admin_token, timeout_seconds=12.0
    )
    assert len(notifs) == 2, f"Esperadas 2 notificações (created + assigned), obtidas {len(notifs)}"
    original_event = notifs[0]["payload"]
    dup_event_id = original_event["event_id"]

    print(f"\n[TEST] A reenviar evento duplicado (event_id={dup_event_id}) para o RabbitMQ...")
    routed = rmq_publish(
        "campus.incidents", "incident.created", json.dumps(original_event)
    )
    assert routed, "Mensagem duplicada não foi encaminhada pela exchange."
    time.sleep(2.5)

    code, _, after = api_request(
        "GET", f"/api/notifications?incident_id={inc_id}", token=admin_token
    )
    assert code == 200
    assert (
        after["total"] == 2
    ), f"Idempotência falhou! Total passou de 2 para {after['total']}."
    print(
        f"[OK] Idempotência validada: após reenvio do mesmo event_id, total mantém-se em {after['total']}!"
    )

    print("\nDEMO 2 CONCLUÍDA COM SUCESSO!")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"\n[FALHA] {exc}", file=sys.stderr)
        sys.exit(1)
