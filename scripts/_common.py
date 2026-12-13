"""Utilitários comuns para os scripts de demonstração (apenas biblioteca padrão Python)."""

from __future__ import annotations

import base64
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080").rstrip("/")
RABBITMQ_MGMT_URL = os.environ.get(
    "RABBITMQ_MGMT_URL", "http://localhost:15672"
).rstrip("/")
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "campus")
RABBITMQ_PASS = os.environ.get("RABBITMQ_PASS", "campus_pass")
BOOTSTRAP_ADMIN_EMAIL = os.environ.get("BOOTSTRAP_ADMIN_EMAIL", "amina@estga.pt")
BOOTSTRAP_ADMIN_PASSWORD = os.environ.get("BOOTSTRAP_ADMIN_PASSWORD", "Admin1234*")


def api_request(
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    token: str | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict[str, str], Any]:
    """Executa um pedido HTTP contra o API Gateway e devolve (status, headers, json/text)."""
    url = f"{GATEWAY_URL}{path}"
    req_headers = {"Accept": "application/json"}
    if token:
        req_headers["Authorization"] = f"Bearer {token}"
    if headers:
        req_headers.update(headers)

    data: bytes | None = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            parsed = json.loads(raw) if raw else None
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, parsed
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = raw
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, parsed


def login_bootstrap_admin() -> tuple[dict[str, Any], str]:
    """Autentica a administradora inicial (bootstrap) e devolve (user, token)."""
    code, _, auth = api_request(
        "POST",
        "/api/users/login",
        body={
            "email": BOOTSTRAP_ADMIN_EMAIL,
            "password": BOOTSTRAP_ADMIN_PASSWORD,
        },
    )
    assert code == 200, f"Falha no login do admin bootstrap: {code} {auth}"
    return auth["user"], auth["access_token"]


def register_and_login(
    *,
    name: str,
    email: str,
    password: str,
    role: str,
    department: str = "ESTGA",
    admin_token: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Regista um utilizador no Users Service, efetua login JWT e devolve (user, token)."""
    auth_token = admin_token
    if role != "CAMPUS_USER" and auth_token is None:
        _, auth_token = login_bootstrap_admin()

    code, _, user = api_request(
        "POST",
        "/api/users",
        token=auth_token,
        body={
            "name": name,
            "email": email,
            "password": password,
            "role": role,
            "department": department,
        },
    )
    assert code == 201, f"Falha ao criar utilizador ({email}): {code} {user}"

    code, _, auth = api_request(
        "POST",
        "/api/users/login",
        body={"email": email, "password": password},
    )
    assert code == 200, f"Falha no login JWT ({email}): {code} {auth}"
    return user, auth["access_token"]


def _rmq_auth_header() -> str:
    token = base64.b64encode(f"{RABBITMQ_USER}:{RABBITMQ_PASS}".encode()).decode()
    return f"Basic {token}"


def rmq_publish(exchange: str, routing_key: str, payload_str: str) -> bool:
    """Publica uma mensagem diretamente numa exchange via RabbitMQ Management HTTP API."""
    url = f"{RABBITMQ_MGMT_URL}/api/exchanges/%2F/{urllib.parse.quote(exchange, safe='')}/publish"
    body = json.dumps(
        {
            "properties": {"content_type": "application/json", "delivery_mode": 2},
            "routing_key": routing_key,
            "payload": payload_str,
            "payload_encoding": "string",
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Authorization": _rmq_auth_header(),
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        result = json.loads(resp.read().decode("utf-8"))
        return bool(result.get("routed"))


def rmq_queue_messages(queue_name: str) -> int:
    """Obtém o total de mensagens atualmente presentes numa fila RabbitMQ."""
    url = f"{RABBITMQ_MGMT_URL}/api/queues/%2F/{urllib.parse.quote(queue_name, safe='')}"
    req = urllib.request.Request(
        url, headers={"Authorization": _rmq_auth_header()}, method="GET"
    )
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return int(data.get("messages", 0))


def wait_for_notifications(
    incident_id: str,
    expected_count: int,
    *,
    token: str,
    timeout_seconds: float = 15.0,
) -> list[dict[str, Any]]:
    """Faz polling autenticado até chegarem pelo menos `expected_count` notificações."""
    deadline = time.monotonic() + timeout_seconds
    last_items: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        code, _, data = api_request(
            "GET",
            f"/api/notifications?incident_id={incident_id}",
            token=token,
        )
        if code == 200 and isinstance(data, dict):
            last_items = data.get("items", [])
            if len(last_items) >= expected_count:
                return last_items
        time.sleep(0.4)
    return last_items


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)
