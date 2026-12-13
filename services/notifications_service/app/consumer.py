"""
Consumidor Assíncrono RabbitMQ do Notifications Service.

Características de Sistemas Distribuídos implementadas:
1. Competing Consumers com `prefetch_count=1` para equilibrar carga entre réplicas.
2. Idempotência atómica via `UNIQUE(event_id)` na base de dados (descarta duplicados).
3. Manual ACK/NACK: só confirma a mensagem após commit persistente.
4. Retry Queue com TTL (`notifications.retry.queue`) para erros transitórios.
5. Dead-Letter Queue (`notifications.dlq`) para poison pills ou retries esgotados.
6. Reconexão automática caso o broker fique temporariamente indisponível.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError

from app.config import settings
from app.database import AsyncSessionLocal
from app.models import Notification
from app.schemas import IncidentEventEnvelope
from shared.observability import correlation_id_ctx

logger = logging.getLogger(__name__)


def _format_notification(
    envelope: IncidentEventEnvelope,
) -> tuple[uuid.UUID | None, str | None, str]:
    """Gera o destinatário lógico e a mensagem legível da notificação."""
    d = envelope.data
    etype = envelope.event_type

    if etype == "incident.created":
        return (
            d.reporter_id,
            "CAMPUS_USER",
            f"[{d.priority}] Novo incidente registado em '{d.location}': "
            f"{d.title} (categoria: {d.category}, estado: {d.status}).",
        )

    if etype == "incident.assigned":
        return (
            d.assigned_technician_id,
            "TECHNICIAN",
            f"[{d.priority}] Incidente '{d.title}' em '{d.location}' "
            f"atribuído ao técnico {d.assigned_technician_id} por {d.actor_role}.",
        )

    if etype == "incident.status_updated":
        return (
            d.reporter_id,
            "CAMPUS_USER",
            f"Incidente '{d.title}' atualizado de {d.previous_status} para "
            f"{d.status} (versão {d.incident_version}).",
        )

    if etype == "incident.closed":
        notes_part = f" Notas: {d.resolution_notes}" if d.resolution_notes else ""
        return (
            d.reporter_id,
            "CAMPUS_USER",
            f"Incidente '{d.title}' em '{d.location}' foi ENCERRADO "
            f"(versão {d.incident_version}).{notes_part}",
        )

    return (
        d.reporter_id,
        "CAMPUS_USER",
        f"Evento '{etype}' recebido para o incidente '{d.title}' (estado: {d.status}).",
    )


class NotificationConsumer:
    """Gestor da ligação RabbitMQ e do processamento concorrente de eventos."""

    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._connected_flag: bool = False
        self.processed_count: int = 0
        self.duplicates_ignored: int = 0
        self.retried_count: int = 0
        self.dlq_routed_count: int = 0

    @property
    def is_connected(self) -> bool:
        """Reflete em tempo real se a ligação e o canal AMQP estão realmente ativos."""
        return bool(
            self._connected_flag
            and self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and not self._channel.is_closed
        )

    def _on_connection_closed(self, _sender, exc: BaseException | None) -> None:
        self._connected_flag = False
        logger.warning(
            "Ligação RabbitMQ perdida no consumidor.",
            extra={"extra_data": {"error": str(exc) if exc else "closed"}},
        )

    def _on_connection_reconnected(self, _sender) -> None:
        self._connected_flag = True
        logger.info("Ligação RabbitMQ restabelecida automaticamente no consumidor.")

    async def start(self) -> None:
        self._stop_event.clear()
        self._task = asyncio.create_task(
            self._run_forever(), name="notifications-consumer"
        )

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self._close()

    async def _close(self) -> None:
        self._connected_flag = False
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

    async def _setup_topology(
        self, channel: aio_pika.abc.AbstractChannel
    ) -> aio_pika.abc.AbstractQueue:
        """Declara Exchanges, Fila Principal, Fila de Retry (TTL) e DLQ."""
        # 1. Exchange principal de eventos de incidentes
        main_exchange = await channel.declare_exchange(
            settings.rabbitmq_exchange, ExchangeType.TOPIC, durable=True
        )
        # 2. Dead-Letter Exchange (DLX) e Dead-Letter Queue (DLQ)
        dlx = await channel.declare_exchange(
            settings.rabbitmq_dlx, ExchangeType.DIRECT, durable=True
        )
        dlq = await channel.declare_queue(settings.rabbitmq_dlq, durable=True)
        await dlq.bind(dlx, routing_key="dead")

        # 3. Fila principal: mensagens rejeitadas (nack requeue=False) seguem para a DLQ
        main_queue = await channel.declare_queue(
            settings.rabbitmq_queue,
            durable=True,
            arguments={
                "x-dead-letter-exchange": settings.rabbitmq_dlx,
                "x-dead-letter-routing-key": "dead",
            },
        )
        await main_queue.bind(main_exchange, routing_key="incident.#")

        # 4. Fila de retry com TTL: após expirar o TTL, regressa à fila principal
        await channel.declare_queue(
            settings.rabbitmq_retry_queue,
            durable=True,
            arguments={
                "x-message-ttl": settings.notification_retry_ttl_ms,
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": settings.rabbitmq_queue,
            },
        )
        return main_queue

    async def _send_to_retry_queue(
        self, message: aio_pika.abc.AbstractIncomingMessage, next_retry: int
    ) -> None:
        """Reencaminha a mensagem para a fila de retry com TTL incrementando x-retry-count."""
        assert self._channel is not None
        headers = dict(message.headers or {})
        headers["x-retry-count"] = next_retry
        retry_msg = Message(
            body=message.body,
            content_type=message.content_type or "application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            message_id=message.message_id,
            correlation_id=message.correlation_id,
            type=message.type,
            headers=headers,
        )
        await self._channel.default_exchange.publish(
            retry_msg, routing_key=settings.rabbitmq_retry_queue
        )
        self.retried_count += 1

    async def _handle_message(
        self, message: aio_pika.abc.AbstractIncomingMessage
    ) -> None:
        """Processa uma mensagem individual com manual ACK, idempotência e retry/DLQ."""
        cid = message.correlation_id or str(uuid.uuid4())
        token = correlation_id_ctx.set(cid)
        try:
            # Passo 1: Parse e validação estrita de contrato (poison pills vão direto para DLQ)
            try:
                raw_payload = json.loads(message.body.decode("utf-8"))
                envelope = IncidentEventEnvelope.model_validate(raw_payload)
                if envelope.correlation_id:
                    correlation_id_ctx.set(envelope.correlation_id)
            except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
                self.dlq_routed_count += 1
                logger.error(
                    "Poison pill detetada (payload inválido); encaminhando imediatamente para DLQ.",
                    extra={
                        "extra_data": {
                            "routing_key": message.routing_key,
                            "error": str(exc)[:400],
                        }
                    },
                )
                await message.nack(requeue=False)
                return

            # Passo 2: Persistência idempotente na notifications-db
            recipient_id, recipient_role, text_msg = _format_notification(envelope)
            notification = Notification(
                id=uuid.uuid4(),
                event_id=envelope.event_id,
                incident_id=envelope.data.incident_id,
                incident_version=envelope.data.incident_version,
                event_type=envelope.event_type,
                recipient_id=recipient_id,
                recipient_role=recipient_role,
                channel="SYSTEM_LOG",
                message=text_msg,
                payload=raw_payload,
                correlation_id=envelope.correlation_id or cid,
                processed_by_instance=settings.instance_id,
                occurred_at=envelope.occurred_at,
                processed_at=datetime.now(timezone.utc),
            )

            try:
                async with AsyncSessionLocal() as session:
                    session.add(notification)
                    await session.commit()
            except IntegrityError:
                # Chave UNIQUE(event_id) violada -> evento já foi processado anteriormente
                self.duplicates_ignored += 1
                logger.info(
                    "Evento duplicado ignorado de forma idempotente (event_id já processado).",
                    extra={
                        "extra_data": {
                            "event_id": str(envelope.event_id),
                            "event_type": envelope.event_type,
                            "incident_id": str(envelope.data.incident_id),
                        }
                    },
                )
                await message.ack()
                return
            except Exception as exc:
                # Erro transitório (ex.: falha temporária da BD): aplicar retry com TTL ou DLQ
                current_retries = int((message.headers or {}).get("x-retry-count", 0))
                if current_retries < settings.notification_max_retries:
                    next_retry = current_retries + 1
                    logger.warning(
                        "Erro transitório ao processar evento; reencaminhando para fila de retry.",
                        extra={
                            "extra_data": {
                                "event_id": str(envelope.event_id),
                                "retry_attempt": next_retry,
                                "max_retries": settings.notification_max_retries,
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        },
                    )
                    await self._send_to_retry_queue(message, next_retry)
                    await message.ack()
                else:
                    self.dlq_routed_count += 1
                    logger.error(
                        "Máximo de retries atingido; encaminhando evento para DLQ.",
                        extra={
                            "extra_data": {
                                "event_id": str(envelope.event_id),
                                "retries": current_retries,
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        },
                    )
                    await message.nack(requeue=False)
                return

            # Passo 3: Commit confirmado -> envia ACK manual ao RabbitMQ
            self.processed_count += 1
            logger.info(
                "Notificação processada e persistida",
                extra={
                    "extra_data": {
                        "notification_id": str(notification.id),
                        "event_id": str(envelope.event_id),
                        "event_type": envelope.event_type,
                        "incident_id": str(envelope.data.incident_id),
                        "incident_version": envelope.data.incident_version,
                        "processed_by": settings.instance_id,
                    }
                },
            )
            await message.ack()
        finally:
            correlation_id_ctx.reset(token)

    async def _run_forever(self) -> None:
        """Mantém o consumidor ativo e reconecta em caso de falha do broker."""
        while not self._stop_event.is_set():
            try:
                logger.info("A ligar consumidor ao RabbitMQ...")
                self._connection = await aio_pika.connect_robust(
                    settings.rabbitmq_url, timeout=5.0
                )
                self._connection.close_callbacks.add(self._on_connection_closed)
                self._connection.reconnect_callbacks.add(self._on_connection_reconnected)
                self._channel = await self._connection.channel()
                # QoS prefetch=1 garante distribuição equilibrada entre as réplicas
                await self._channel.set_qos(prefetch_count=1)
                queue = await self._setup_topology(self._channel)
                await queue.consume(self._handle_message, no_ack=False)
                self._connected_flag = True
                logger.info(
                    "Consumidor RabbitMQ pronto (Competing Consumers ativo).",
                    extra={
                        "extra_data": {
                            "queue": settings.rabbitmq_queue,
                            "retry_queue": settings.rabbitmq_retry_queue,
                            "dlq": settings.rabbitmq_dlq,
                        }
                    },
                )
                # Permanece ativo até sinal de paragem ou queda fatal da ligação
                await self._stop_event.wait()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._connected_flag = False
                logger.warning(
                    "Falha na ligação do consumidor RabbitMQ; nova tentativa em 3s.",
                    extra={"extra_data": {"error": f"{type(exc).__name__}: {exc}"}},
                )
                await self._close()
                await asyncio.sleep(3.0)


notification_consumer = NotificationConsumer()
