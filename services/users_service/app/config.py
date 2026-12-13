"""Configuração do Users Service carregada a partir de variáveis de ambiente."""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    service_name: str = "users-service"
    instance_id: str = "users-service-1"
    root_path: str = "/api/users"
    log_level: str = "INFO"
    database_url: str = (
        "postgresql+asyncpg://users_admin:users_pass@users-db:5432/users_db"
    )

    # Assinatura JWT assimétrica (RS256) — apenas o Users Service possui a chave privada
    jwt_private_key_path: str | None = "/var/lib/users-keys/jwt_private.pem"
    jwt_private_key_pem: str | None = None
    jwt_expires_minutes: int = 60

    internal_service_key: str = "dev-only-internal-service-key-campus-2026"

    # Administrador inicial criado automaticamente no arranque (idempotente)
    bootstrap_admin_name: str = "Amina"
    bootstrap_admin_email: str = "amina@estga.pt"
    bootstrap_admin_password: str = "Admin1234*"
    bootstrap_admin_department: str = "Administração — ESTGA"


settings = Settings()
