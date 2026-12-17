# Sistema de Notificação de Incidentes e Envio de Intervenções de Manutenção

Projeto prático da unidade curricular de **Sistemas Distribuídos** — Licenciatura em Engenharia Informática Aplicada (ESTGA — Universidade de Aveiro, Ano Letivo 2026/2027).

**Autores:** Nicolas Uchimura (122888) · Pedro Peyroteo (114868)

Sistema distribuído baseado em microsserviços independentes para registo de incidentes num campus universitário, despacho e gestão de intervenções de manutenção e emissão/processamento assíncrono de notificações.

---

## 1. Arquitetura e Serviços

```text
Cliente / Swagger / Scripts
        │
        ▼  HTTP :8080 (Authorization: Bearer <JWT> | X-Correlation-ID)
┌─────────────────────────────────────────────┐
│        API Gateway / Load Balancer          │
│                   (Nginx)                   │
└─────┬─────────────────┬────────────────┬────┘
      │ /api/users      │ /api/incidents │ /api/notifications
      ▼                 ▼ (Round-Robin)  ▼ (Round-Robin)
┌───────────┐   ┌───────────────┐   ┌────────────────────┐
│   Users   │◄──┤ Incidents x2  │   │  Notifications x2  │
│  Service  │   │ (+ Outbox)    │   │(Competing Consumers)│
└─────┬─────┘   └──────┬───┬────┘   └──────┬────────┬────┘
      │                │   │               │        │
      ▼                ▼   │ AMQP          │ AMQP   ▼
┌───────────┐   ┌──────────┴──┐     ┌──────┴───┐ ┌───────────────┐
│ users-db  │   │incidents-db │     │ RabbitMQ │ │notifications- │
│(PostgreSQL│   │ (PostgreSQL)│     │ (:15672) │ │db (PostgreSQL)│
└───────────┘   └─────────────┘     └──────────┘ └───────────────┘
```

| Serviço / Componente | Tecnologia | Réplicas | Base de Dados | Responsabilidade |
| :--- | :--- | :---: | :--- | :--- |
| `api-gateway` | Nginx 1.27 | 1 | — | Ponto de entrada único (`:8080`), serve a interface **Campus Sentinel**, *rate limiting* no login (`429`), reverse proxy, balanceamento Round-Robin e failover (`max_fails`). |
| `users-service` | Python 3.12 / FastAPI | 1 | `users-db` (PostgreSQL 16) + volume `users_keys` | Registo PBKDF2-HMAC-SHA256, proteção anti-escalada, bootstrap (`amina@estga.pt`), emissão **JWT RS256** (chave privada isolada), endpoint público **`/.well-known/jwks.json`** e listagem exclusiva `ADMIN`. |
| `incidents-service` | Python 3.12 / FastAPI | 2 | `incidents-db` (PostgreSQL 16) | Ciclo de vida dos incidentes, validação JWT + revalidação de papéis, máquina de estados, OCC (`version`/`ETag`/`If-Match`), *Transactional Outbox Relay* e *pruning* periódico. |
| `notifications-service` | Python 3.12 / FastAPI + `aio-pika` | 2 | `notifications-db` (PostgreSQL 16) | Consumo concorrente de eventos do RabbitMQ, idempotência (`UNIQUE event_id`), Retry Queue com TTL, DLQ, histórico paginado e `/stats`. |
| `rabbitmq` | RabbitMQ 3.13 Management | 1 | Volume persistente | Broker AMQP (`:5672`) e consola web de gestão (`:15672`). |

---

## 2. Portas e Endpoints Principais

| Recurso | URL | Credenciais / Notas |
| :--- | :--- | :--- |
| **Interface Web (*Campus Sentinel*)** | `http://localhost:8080/` | Aplicação web diferenciada por papel (`CAMPUS_USER`, `TECHNICIAN`, `ADMIN`), modo claro/noturno e estado em tempo real |
| **Users Swagger UI** | `http://localhost:8080/api/users/docs` | Registo (`POST /`), login JWT (`POST /login`), consulta |
| **Incidents Swagger UI** | `http://localhost:8080/api/incidents/docs` | Botão **Authorize** (`Bearer <token>`) integrado |
| **Notifications Swagger UI** | `http://localhost:8080/api/notifications/docs` | Histórico paginado e estatísticas (`/stats`) |
| **RabbitMQ Management UI** | `http://localhost:15672` | Utilizador: `campus` / Password: `campus_pass` |
| **RabbitMQ AMQP** | `amqp://localhost:5672` | Uso interno e testes de injeção |

---

## 3. Variáveis de Configuração

Todas as variáveis possuem valores por omissão para ambiente de desenvolvimento no [docker-compose.yml](docker-compose.yml) e estão documentadas em [.env.example](.env.example). Para personalizar:

```bash
cp .env.example .env
```

> **Nota de segurança:** Os valores default em `.env.example` existem apenas para facilitar a avaliação local via `docker compose up`. Em produção, a chave privada RSA do `users-service`, a `INTERNAL_SERVICE_KEY` e as credenciais de BD/broker devem ser injetados via *Secret Manager* ou *Docker/Kubernetes Secrets*.

Principais variáveis:
- `GATEWAY_PORT` (`8080`), `RABBITMQ_MGMT_PORT` (`15672`), `RABBITMQ_AMQP_PORT` (`5672`)
- `JWT_EXPIRES_MINUTES` (`60`), `JWT_PRIVATE_KEY_PATH` (`/var/lib/users-keys/jwt_private.pem`, gerada automaticamente no volume `users_keys` se não existir) ou, em alternativa, `JWT_PRIVATE_KEY_PEM` (chave privada RSA injetada diretamente)
- `INTERNAL_SERVICE_KEY` (autenticação serviço-a-serviço `Incidents → Users`)
- `JWKS_URL` (`http://users-service:8000/.well-known/jwks.json`, usado por `incidents-service` e `notifications-service`)
- `BOOTSTRAP_ADMIN_NAME` (`Amina`), `BOOTSTRAP_ADMIN_EMAIL` (`amina@estga.pt`), `BOOTSTRAP_ADMIN_PASSWORD` (`Admin1234*`)
- `USERS_DB_*`, `INCIDENTS_DB_*`, `NOTIFICATIONS_DB_*` — credenciais isoladas por serviço
- `USERS_CLIENT_TIMEOUT_SECONDS` (`2.0`), `USERS_CLIENT_MAX_RETRIES` (`3`), `USERS_CACHE_TTL_SECONDS` (`60`)
- `OUTBOX_POLL_INTERVAL_SECONDS` (`0.5`), `OUTBOX_RETENTION_HOURS` (`24`), `OUTBOX_PRUNE_INTERVAL_SECONDS` (`300`)
- `NOTIFICATION_MAX_RETRIES` (`3`), `NOTIFICATION_RETRY_TTL_MS` (`5000`)

---

## 4. Ordem de Arranque e Execução

### Pré-requisitos
- **Docker Desktop** (com Docker Compose v2) em execução
- **Python 3.10+** (os scripts de demonstração em `scripts/` não exigem `pip install`; para correr `pytest` localmente, instalar `requirements-dev.txt`)

### Arrancar toda a stack
O `docker-compose.yml` coordena a ordem de arranque através de `healthcheck` e `depends_on`:
1. `users-db`, `incidents-db`, `notifications-db` e `rabbitmq` arrancam primeiro até ficarem `healthy`.
2. `users-service`, `incidents-service-{1,2}` e `notifications-service-{1,2}` inicializam as suas tabelas (usando PostgreSQL advisory locks para evitar *race conditions* entre réplicas) e ligam-se ao broker.
3. `api-gateway` (Nginx) arranca por último e expõe a porta `8080`.

```bash
docker compose up -d --build
```

Comandos úteis:
```bash
docker compose ps
docker compose logs -f incidents-service-1 incidents-service-2 notifications-service-1 notifications-service-2
docker compose down        # Para containers mantendo volumes
docker compose down -v     # Limpa também os volumes das bases de dados
```

---

## 5. Mecanismos de Sistemas Distribuídos & Segurança

### Autenticação e Autorização
- **JWT Assimétrico RS256 + JWKS (RFC 7517):** apenas o `users-service` detém a chave privada RSA-2048 (persistida no volume exclusivo `users_keys`) e expõe a chave pública em `GET /api/users/.well-known/jwks.json`. `incidents-service` e `notifications-service` validam tokens exclusivamente com a chave pública em cache (continuando a validar mesmo se o `users-service` estiver em baixo).
- **Rate Limiting no Login:** o Nginx limita pedidos a `POST /api/users/login` (`limit_req_zone` → `429 Too Many Requests` estruturado contra *brute-force*).
- **Proteção anti-escalada de privilégios:** `POST /api/users` público aceita apenas `CAMPUS_USER`; a criação de `TECHNICIAN` ou `ADMIN` exige JWT de `ADMIN` (`403 ADMIN_REQUIRED_FOR_PRIVILEGED_ROLE`). O administrador inicial (`amina@estga.pt` / `Admin1234*`) é criado via *bootstrap* idempotente.
- **Proteção de leitura e escrita (RBAC estrito no servidor):** `GET /api/users` é exclusivo de `ADMIN` (`GET /api/users/me` para o próprio perfil; chamada interna `Incidents → Users` via `X-Internal-Service-Key`). `GET /api/incidents` e `GET /api/notifications` exigem JWT e filtram automaticamente por papel no SQL (`CAMPUS_USER` vê apenas os seus incidentes e notificações; `/stats` reservado a `ADMIN`/`TECHNICIAN`).
- As portas do RabbitMQ no host ficam vinculadas exclusivamente a `127.0.0.1` (não expostas na rede local).
- A interface **Campus Sentinel** (`http://localhost:8080/`) apresenta ecrã de login quando não há sessão, adapta menus e ações ao papel autenticado e inclui modo claro/noturno.

### Coordenação
1. **Optimistic Concurrency Control (OCC):** Coluna `version` exposta em `ETag`; mutações exigem `If-Match` ou `expected_version` e executam `UPDATE ... WHERE id = :id AND version = :expected_version` (`409 Conflict` em concorrência).
2. **Idempotência no Consumidor:** Restrição `UNIQUE(event_id)` na `notifications-db` ignora duplicados em entregas *at-least-once*.
3. **Outbox Multi-Réplica:** `SELECT ... FOR UPDATE SKIP LOCKED` coordena as 2 réplicas de `incidents-service` sem duplicações.

### Tolerância a Falhas & Operabilidade
1. **Timeouts + Retries com Exponential Backoff + Jitter** nas chamadas REST `Incidents → Users`.
2. **Fallback Degradado com Cache TTL:** Se `users-service` cair, utilizadores recentemente validados continuam a operar (`X-Degraded-Mode: true`), enquanto utilizadores fora da cache recebem `503 Service Unavailable` estruturado.
3. **Transactional Outbox + Retention Pruning:** Mutações e eventos partilham a mesma transação ACID; eventos `PUBLISHED` antigos são removidos periodicamente para evitar crescimento ilimitado.
4. **Manual ACK/NACK + Retry Queue (TTL 5s) + Dead-Letter Queue (`notifications.dlq`).**
5. **Probes Separados (`/health/live` vs. `/health/ready`):** Evita *restart loops* em cascata e reporta `503` honesto no `notifications-service` quando o consumidor RabbitMQ perde ligação.

### Escalabilidade
1. **Camada REST:** 2 réplicas de `incidents-service` atrás do Nginx Load Balancer (header `X-Instance-Id`).
2. **Camada Assíncrona (*Competing Consumers*):** 2 réplicas de `notifications-service` na fila `notifications.events.queue` (`prefetch_count=1`), com distribuição visível em `GET /api/notifications/stats`.

---

## 6. Testes Automatizados (Pytest), CI e Demonstrações

### Testes Unitários (`pytest`) — correm sem Docker
```bash
pip install -r requirements-dev.txt
pytest
```
Cobertura (**31 testes**): autenticação JWT assimétrica RS256 + JWKS (incluindo bloqueio de ataque *algorithm confusion* HS256), PBKDF2, proteção anti-escalada e chave interna no `users-service`, máquina de estados e papéis, helpers OCC/`If-Match`, cliente resiliente `UsersClient` (mocks de retry/fallback/404/503) e contratos de eventos/poison pills. O pipeline CI em [.github/workflows/ci.yml](.github/workflows/ci.yml) executa tanto a suíte `pytest` como **testes de integração reais** subindo o `docker-compose.yml` e correndo as 4 demos automaticamente.

### Seed Realista do Campus & Scripts de Demonstração (com Docker)
```bash
# 0. Popular o Campus Sentinel com 5 utilizadores e 6 incidentes realistas do campus
python scripts/seed_campus.py

# 1. Fluxo End-to-End (RF 1-11, proteção anti-escalada, auth JWT, papéis, máquina de estados e notificações)
python scripts/demo_e2e.py

# 2. Coordenação: corrida concorrente OCC (200 + 409) e idempotência de eventos duplicados
python scripts/demo_concurrency.py

# 3. Tolerância a falhas: queda do Users Service (fallback + 503), queda do RabbitMQ (Outbox + probes) e DLQ
python scripts/demo_fault_tolerance.py

# 4. Escalabilidade: Nginx Load Balancer (incidents x2) e Competing Consumers (notifications x2)
python scripts/demo_scalability.py
```

Exemplos de pedidos REST estão em [docs/requests.http](docs/requests.http) e o documento de apoio ao relatório (incluindo limitações conhecidas e evolução para produção) está em [docs/architecture.md](docs/architecture.md). O relatório com os diagramas de todas as comunicações (visão geral, RabbitMQ, Transactional Outbox e Nginx) está em [docs/relatorio-comunicacao.md](docs/relatorio-comunicacao.md).
