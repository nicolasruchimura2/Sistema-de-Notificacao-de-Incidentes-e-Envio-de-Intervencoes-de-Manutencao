"""
Transactional Outbox Relay — Publicação fiável de eventos no RabbitMQ.

Funcionamento:
- Executa em background dentro de cada instância do Incidents Service.
- Seleciona eventos PENDING na `incidents-db` usando `FOR UPDATE SKIP LOCKED`,
  permitindo que múltiplas réplicas operem em paralelo sem duplicar trabalho.
- Publica na exchange topic `campus.incidents` com delivery_mode=PERSISTENT e
  publisher confirms ativos.
- Se o RabbitMQ estiver temporariamente indisponível, os eventos permanecem
  PENDING na BD e são entregues automaticamente assim que o broker recuperar.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from sqlalchemy import delete, func, select

from app.config import settings
from app.database import AsyncSessionLocal
from app.models import OutboxEvent

logger = logging.getLogger(__name__)


class OutboxRelay:
    """Worker assíncrono que drena `outbox_events` para o RabbitMQ."""

    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._connection: aio_pika.abc.AbstractConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._exchange: aio_pika.abc.AbstractExchange | None = None
        self.broker_connected: bool = False
        self._last_prune_monotonic: float = 0.0
        self.pruned_total: int = 0

    async def start(self) -> None:
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name="outbox-relay")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self._close_broker()

    async def _close_broker(self) -> None:
        self.broker_connected = False
        self._exchange = None
        if self._channel is not None and not self._channel.is_closed:
            try:
                await self._channel.close()
            except Exception:
                pass
        self._channel = None
        if self._connection is not None and not self._connection.is_closed:
            try:
                await self._connection.close()
            except Exception:
                pass
        self._connection = None

    async def _ensure_broker(self) -> aio_pika.abc.AbstractExchange:
        """Estabelece (ou recupera) ligação ao RabbitMQ com publisher confirms."""
        if (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and not self._channel.is_closed
            and self._exchange is not None
        ):
            self.broker_connected = True
            return self._exchange

        await self._close_broker()
        self._connection = await aio_pika.connect(settings.rabbitmq_url, timeout=5.0)
        # publisher_confirms=True garante que o broker confirmou persistência antes do commit
        self._channel = await self._connection.channel(publisher_confirms=True)
        self._exchange = await self._channel.declare_exchange(
            settings.rabbitmq_exchange,
            ExchangeType.TOPIC,
            durable=True,
        )
        self.broker_connected = True
        logger.info(
            "Outbox Relay ligado ao RabbitMQ",
            extra={"extra_data": {"exchange": settings.rabbitmq_exchange}},
        )
        return self._exchange

    async def _process_batch(self) -> int:
        """Processa um lote de eventos PENDING usando FOR UPDATE SKIP LOCKED."""
        async with AsyncSessionLocal() as session:
            async with session.begin():
                stmt = (
                    select(OutboxEvent)
                    .where(OutboxEvent.status == "PENDING")
                    .order_by(OutboxEvent.id.asc())
                    .limit(settings.outbox_batch_size)
                    .with_for_update(skip_locked=True)
                )
                result = await session.execute(stmt)
                events = list(result.scalars().all())
                if not events:
                    return 0

                try:
                    exchange = await self._ensure_broker()
                except Exception as exc:
                    self.broker_connected = False
                    error_msg = f"{type(exc).__name__}: {exc}"
                    for ev in events:
                        ev.attempts += 1
                        ev.last_error = error_msg[:500]
                    logger.warning(
                        "RabbitMQ indisponível; eventos permanecem PENDING no Outbox.",
                        extra={
                            "extra_data": {
                                "pending_in_batch": len(events),
                                "error": error_msg,
                            }
                        },
                    )
                    return 0

                published_count = 0
                for ev in events:
                    ev.attempts += 1
                    try:
                        body = json.dumps(
                            ev.payload, ensure_ascii=False, default=str
                        ).encode("utf-8")
                        message = Message(
                            body=body,
                            content_type="application/json",
                            delivery_mode=DeliveryMode.PERSISTENT,
                            message_id=str(ev.event_id),
                            correlation_id=ev.payload.get("correlation_id"),
                            type=ev.event_type,
                            headers={"x-retry-count": 0},
                        )
                        await exchange.publish(
                            message, routing_key=ev.routing_key, timeout=5.0
                        )
                        ev.status = "PUBLISHED"
                        ev.published_at = datetime.now(timezone.utc)
                        ev.last_error = None
                        published_count += 1
                        logger.info(
                            "Evento publicado via Outbox Relay",
                            extra={
                                "extra_data": {
                                    "event_id": str(ev.event_id),
                                    "event_type": ev.event_type,
                                    "incident_id": str(ev.aggregate_id),
                                    "attempts": ev.attempts,
                                }
                            },
                        )
                    except Exception as exc:
                        error_msg = f"{type(exc).__name__}: {exc}"
                        ev.last_error = error_msg[:500]
                        logger.warning(
                            "Falha ao publicar evento no RabbitMQ; ficará PENDING para retry.",
                            extra={
                                "extra_data": {
                                    "event_id": str(ev.event_id),
                                    "error": error_msg,
                                }
                            },
                        )
                        await self._close_broker()
                        break

                return published_count

    async def prune_published_events(self) -> int:
        """
        Remove registos PUBLISHED mais antigos que `OUTBOX_RETENTION_HOURS`.

        Evita crescimento ilimitado da tabela `outbox_events` mantendo uma janela
        recente para auditoria operacional.
        """
        cutoff = datetime.now(timezone.utc) - timedelta(
            hours=settings.outbox_retention_hours
        )
        async with AsyncSessionLocal() as session:
            async with session.begin():
                res = await session.execute(
                    delete(OutboxEvent).where(
                        OutboxEvent.status == "PUBLISHED",
                        OutboxEvent.published_at.is_not(None),
                        OutboxEvent.published_at < cutoff,
                    )
                )
                deleted = int(res.rowcount or 0)
        if deleted > 0:
            self.pruned_total += deleted
            logger.info(
                "Limpeza periódica do Outbox concluída",
                extra={
                    "extra_data": {
                        "deleted_events": deleted,
                        "retention_hours": settings.outbox_retention_hours,
                    }
                },
            )
        return deleted

    async def _run_loop(self) -> None:
        logger.info("Outbox Relay iniciado.")
        # Ligação inicial otimista para refletir estado no /health/ready mesmo sem eventos pendentes
        try:
            await self._ensure_broker()
        except Exception as exc:
            logger.warning(
                "RabbitMQ indisponível no arranque do Outbox Relay; tentará reconectar.",
                extra={"extra_data": {"error": str(exc)}},
            )

        while not self._stop_event.is_set():
            try:
                published = await self._process_batch()
                now_mono = time.monotonic()
                if (
                    now_mono - self._last_prune_monotonic
                    >= settings.outbox_prune_interval_seconds
                ):
                    self._last_prune_monotonic = now_mono
                    try:
                        await self.prune_published_events()
                    except Exception as exc:
                        logger.warning(
                            "Falha na limpeza periódica do Outbox",
                            extra={"extra_data": {"error": str(exc)}},
                        )
                if published == 0:
                    # Verifica periodicamente a ligação se estiver caída
                    if not self.broker_connected:
                        try:
                            await self._ensure_broker()
                        except Exception:
                            pass
                    await asyncio.sleep(settings.outbox_poll_interval_seconds)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Erro inesperado no ciclo do Outbox Relay")
                await asyncio.sleep(2.0)

    async def pending_count(self) -> int:
        """Retorna o número atual de eventos pendentes no Outbox (métrica de saúde)."""
        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(
                    select(func.count(OutboxEvent.id)).where(
                        OutboxEvent.status == "PENDING"
                    )
                )
                return int(result.scalar() or 0)
        except Exception:
            return -1


outbox_relay = OutboxRelay()
