"""Camada de acesso assíncrono à base de dados isolada do Users Service."""

from collections.abc import AsyncGenerator

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.config import settings

engine = create_async_engine(
    settings.database_url,
    pool_pre_ping=True,
    pool_size=10,
    max_overflow=10,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


class Base(DeclarativeBase):
    """Base declarativa para os modelos ORM do Users Service."""


async def init_db() -> None:
    """Cria as tabelas de forma segura usando advisory lock do PostgreSQL."""
    # Importação local para registar todos os modelos na metadata antes do create_all
    from app import models  # noqa: F401

    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(1001)"))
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
