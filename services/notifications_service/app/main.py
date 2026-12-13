"""Ponto de entrada da aplicação FastAPI do Notifications Service."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import settings
from app.consumer import notification_consumer
from app.database import engine, init_db
from app.routes import jwks_verifier, router
from shared.observability import configure_logging, register_observability

configure_logging(settings.service_name, settings.instance_id, settings.log_level)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("A iniciar Notifications Service...")
    await init_db()
    await jwks_verifier.warm_up()
    await notification_consumer.start()
    logger.info("Notifications Service pronto.")
    yield
    await notification_consumer.stop()
    await engine.dispose()
    logger.info("Notifications Service encerrado.")


app = FastAPI(
    title="Campus Notifications Service",
    description=(
        "Microsserviço responsável pelo consumo assíncrono de eventos de incidentes "
        "(RabbitMQ Competing Consumers), garantia de idempotência, política Retry+DLQ "
        "e consulta persistente do histórico de notificações."
    ),
    version="1.0.0",
    root_path=settings.root_path,
    lifespan=lifespan,
)

register_observability(app, settings.service_name, settings.instance_id)
app.include_router(router)
