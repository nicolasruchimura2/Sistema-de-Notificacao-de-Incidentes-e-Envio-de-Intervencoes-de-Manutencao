"""Camada de acesso assíncrono à base de dados isolada do Incidents Service."""

from collections.abc import AsyncGenerator

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.config import settings

engine = create_async_engine(
    settings.database_url,
    pool_pre_ping=True,
    pool_size=15,
    max_overflow=15,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


class Base(DeclarativeBase):
    """Base declarativa para os modelos ORM do Incidents Service."""


async def init_db() -> None:
    """Inicializa o esquema de tabelas de forma segura entre múltiplas réplicas."""
    from app import models  # noqa: F401

    async with engine.begin() as conn:
        # Advisory lock evita race conditions se incidents-service-1 e 2 arrancarem em simultâneo
        await conn.execute(text("SELECT pg_advisory_xact_lock(2001)"))
        await conn.run_sync(Base.metadata.create_all)


async def check_db_health() -> bool:
    """Verifica conectividade ativa com a base de dados PostgreSQL."""
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """Dependência FastAPI que fornece uma sessão de BD por pedido."""
    async with AsyncSessionLocal() as session:
        yield session
