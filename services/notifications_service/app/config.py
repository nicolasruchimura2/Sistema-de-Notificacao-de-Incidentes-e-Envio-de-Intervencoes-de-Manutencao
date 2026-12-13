"""Configuração do Notifications Service carregada via variáveis de ambiente."""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    service_name: str = "notifications-service"
    instance_id: str = "notifications-service-1"
    root_path: str = "/api/notifications"
    log_level: str = "INFO"

    database_url: str = (
        "postgresql+asyncpg://notifications_admin:notifications_pass"
        "@notifications-db:5432/notifications_db"
    )
    rabbitmq_url: str = "amqp://campus:campus_pass@rabbitmq:5672/"
    jwks_url: str = "http://users-service:8000/.well-known/jwks.json"

    # Topologia RabbitMQ
    rabbitmq_exchange: str = "campus.incidents"
    rabbitmq_dlx: str = "campus.incidents.dlx"
    rabbitmq_queue: str = "notifications.events.queue"
    rabbitmq_retry_queue: str = "notifications.retry.queue"
    rabbitmq_dlq: str = "notifications.dlq"

    # Política de retries antes de encaminhar para a DLQ
    notification_max_retries: int = 3
    notification_retry_ttl_ms: int = 5000


settings = Settings()
