"""Ponto de entrada da aplicação FastAPI do Users Service."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import select, text

from app.config import settings
from app.database import AsyncSessionLocal, engine, init_db
from app.keys import init_keys
from app.models import User
from app.routes import router
from shared.auth import hash_password
from shared.observability import configure_logging, register_observability

configure_logging(settings.service_name, settings.instance_id, settings.log_level)
logger = logging.getLogger(__name__)


async def ensure_bootstrap_admin() -> None:
    """
    Garante de forma idempotente a existência do administrador inicial do sistema.

    Resolve o problema de bootstrap sem permitir auto-registo público de ADMINs.
    """
    email = settings.bootstrap_admin_email.strip().lower()
    async with AsyncSessionLocal() as session:
        async with session.begin():
            await session.execute(text("SELECT pg_advisory_xact_lock(1002)"))
            result = await session.execute(select(User).where(User.email == email))
            existing = result.scalar_one_or_none()
            if existing is None:
                session.add(
                    User(
                        name=settings.bootstrap_admin_name.strip(),
                        email=email,
                        password_hash=hash_password(settings.bootstrap_admin_password),
                        role="ADMIN",
                        department=settings.bootstrap_admin_department,
                    )
                )
                logger.info(
                    "Administrador inicial (bootstrap) criado com sucesso",
                    extra={"extra_data": {"email": email}},
                )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("A iniciar Users Service e a preparar base de dados e chaves RSA...")
    init_keys()
    await init_db()
    await ensure_bootstrap_admin()
    logger.info("Users Service pronto.")
    yield
    await engine.dispose()
    logger.info("Users Service encerrado.")


app = FastAPI(
    title="Campus Users Service",
    description=(
        "Microsserviço responsável pela gestão de utilizadores do campus, autenticação JWT "
        "e controlo de criação de papéis privilegiados (CAMPUS_USER, TECHNICIAN, ADMIN)."
    ),
    version="1.0.0",
    root_path=settings.root_path,
    lifespan=lifespan,
)

register_observability(app, settings.service_name, settings.instance_id)
app.include_router(router)
