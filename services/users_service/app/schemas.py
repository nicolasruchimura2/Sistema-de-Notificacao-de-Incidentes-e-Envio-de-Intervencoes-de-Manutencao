"""Esquemas Pydantic (contratos de entrada e saída REST) do Users Service."""

import uuid
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class UserRole(str, Enum):
    """Papéis lógicos suportados pelo sistema do campus."""

    CAMPUS_USER = "CAMPUS_USER"
    TECHNICIAN = "TECHNICIAN"
    ADMIN = "ADMIN"


class UserCreate(BaseModel):
    """Payload para registo de um novo utilizador com credenciais."""

    name: str = Field(..., min_length=2, max_length=120, examples=["Ana Silva"])
    email: EmailStr = Field(..., examples=["ana.silva@ua.pt"])
    password: str = Field(
        ...,
        min_length=6,
        max_length=128,
        examples=["Campus2026!"],
        description="Password de acesso (armazenada com PBKDF2-HMAC-SHA256 + salt)",
    )
    role: UserRole = Field(
        default=UserRole.CAMPUS_USER,
        examples=[UserRole.CAMPUS_USER],
        description="Registo público aceita apenas CAMPUS_USER; TECHNICIAN e ADMIN exigem JWT de ADMIN.",
    )
    department: str | None = Field(
        default=None, max_length=100, examples=["ESTGA - Informática"]
    )


class LoginRequest(BaseModel):
    """Credenciais para obtenção de token JWT."""

    email: EmailStr = Field(..., examples=["ana.silva@ua.pt"])
    password: str = Field(..., min_length=1, examples=["Campus2026!"])


class UserResponse(BaseModel):
    """Representação pública de um utilizador registado (sem expor password_hash)."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    email: EmailStr
    role: UserRole
    department: str | None
    created_at: datetime


class TokenResponse(BaseModel):
    """Resposta do endpoint de autenticação com token Bearer JWT."""

    access_token: str
    token_type: str = "bearer"
    expires_in: int
    user: UserResponse


class UserListResponse(BaseModel):
    """Envelope paginado de listagem de utilizadores."""

    total: int
    limit: int
    offset: int
    items: list[UserResponse]
