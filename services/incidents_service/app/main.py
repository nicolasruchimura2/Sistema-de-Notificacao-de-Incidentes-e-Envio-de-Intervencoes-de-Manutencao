"""Ponto de entrada da aplicação FastAPI do Incidents Service."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import settings
from app.database import engine, init_db
from app.outbox_relay import outbox_relay
from app.routes import jwks_verifier, router
from app.users_client import users_client
from shared.observability import configure_logging, register_observability

configure_logging(settings.service_name, settings.instance_id, settings.log_level)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("A iniciar Incidents Service...")
    await init_db()
    await users_client.start()
    await jwks_verifier.warm_up()
    await outbox_relay.start()
    logger.info("Incidents Service pronto.")
    yield
    await outbox_relay.stop()
    await users_client.close()
    await engine.dispose()
    logger.info("Incidents Service encerrado.")


app = FastAPI(
    title="Campus Incidents Service",
    description=(
        "Microsserviço responsável pelo ciclo de vida dos incidentes do campus, "
        "controlo de concorrência otimista (version/ETag/If-Match), validação de papéis "
        "com fallback resiliente e publicação fiável de eventos (Transactional Outbox)."
    ),
    version="1.0.0",
    root_path=settings.root_path,
    lifespan=lifespan,
)

register_observability(app, settings.service_name, settings.instance_id)
app.include_router(router)
