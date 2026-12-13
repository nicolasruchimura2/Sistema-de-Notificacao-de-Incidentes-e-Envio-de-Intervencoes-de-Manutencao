"""Configuração partilhada para carregar módulos de múltiplos microsserviços em pytest."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

_ACTIVE_SERVICE: str | None = None


def import_service_module(service_name: str, module_name: str):
    """
    Carrega um módulo `app.<x>` do microsserviço especificado sem colisões de namespace.

    Quando troca de serviço (ex.: incidents_service -> notifications_service),
    limpa o cache de `app` em `sys.modules` e ajusta o `sys.path`.
    """
    global _ACTIVE_SERVICE
    service_dir = str(PROJECT_ROOT / "services" / service_name)

    if _ACTIVE_SERVICE != service_name:
        for key in list(sys.modules.keys()):
            if key == "app" or key.startswith("app."):
                del sys.modules[key]
        # Remover caminhos de outros serviços
        services_root = str(PROJECT_ROOT / "services")
        sys.path[:] = [p for p in sys.path if not p.startswith(services_root)]
        sys.path.insert(0, service_dir)
        _ACTIVE_SERVICE = service_name

    return importlib.import_module(module_name)
