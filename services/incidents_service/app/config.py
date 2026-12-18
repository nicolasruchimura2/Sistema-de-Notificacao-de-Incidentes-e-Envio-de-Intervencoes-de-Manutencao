"""Configuração do Incidents Service carregada via variáveis de ambiente."""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    service_name: str = "incidents-service"
    instance_id: str = "incidents-service-1"
    root_path: str = "/api/incidents"
    log_level: str = "INFO"

    database_url: str = (
        "postgresql+asyncpg://incidents_admin:incidents_pass@incidents-db:5432/incidents_db"
    )
    users_service_url: str = "http://users-service:8000"
    jwks_url: str = "http://users-service:8000/.well-known/jwks.json"
    rabbitmq_url: str = "amqp://campus:campus_pass@rabbitmq:5672/"
    rabbitmq_exchange: str = "campus.incidents"
    internal_service_key: str = "dev-only-internal-service-key-campus-2026"

    # Parâmetros de tolerância a falhas na chamada ao Users Service
    users_client_timeout_seconds: float = 2.0
    users_client_max_retries: int = 3
    users_cache_ttl_seconds: int = 60

    # Parâmetros do Transactional Outbox Relay e limpeza periódica (retention pruning)
    outbox_poll_interval_seconds: float = 0.5
    outbox_batch_size: int = 20
    outbox_retention_hours: int = 24
    outbox_prune_interval_seconds: int = 300

    # Rate limit por utilizador na criação de incidentes (anti-spam de notificações).
    # Janela deslizante partilhada pelas réplicas via PostgreSQL; limite <= 0 desativa.
    incident_create_limit: int = 20
    incident_create_window_seconds: int = 600


settings = Settings()
