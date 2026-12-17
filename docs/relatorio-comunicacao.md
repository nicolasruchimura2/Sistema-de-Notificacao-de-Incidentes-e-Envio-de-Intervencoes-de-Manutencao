# Relatório de Arquitetura e Comunicação

**Sistema de Notificação de Incidentes e Envio de Intervenções de Manutenção**
Sistemas Distribuídos — ESTGA / Universidade de Aveiro — 2026/2027

Este relatório descreve, com diagramas, **todas as comunicações** do sistema: cliente e gateway, gateway e serviços, serviços entre si, serviços e bases de dados, broker de mensagens, infraestrutura Docker, frontend, logs, scripts de demonstração e pipeline de CI. Cada canal de comunicação tem um identificador (**C1 … C21**), usado de forma consistente em todos os diagramas e tabelas.

Os diagramas estão escritos em [Mermaid](https://mermaid.js.org/). São renderizados pelo GitHub, pela pré-visualização de Markdown do VS Code (extensão *Markdown Preview Mermaid Support*) e pela versão web deste relatório (`docs/relatorio-comunicacao.html`).

**Índice**

1. [Visão geral do sistema](#1-visão-geral-do-sistema)
2. [Docker e infraestrutura](#2-docker-e-infraestrutura)
3. [Bases de dados](#3-bases-de-dados)
4. [Autenticação e users-service](#4-autenticação-e-users-service)
5. [RabbitMQ — comunicação assíncrona](#5-rabbitmq--comunicação-assíncrona)
6. [Transactional Outbox e ciclo de vida do incidente](#6-transactional-outbox-e-ciclo-de-vida-do-incidente)
7. [Nginx — API Gateway e Load Balancer](#7-nginx--api-gateway-e-load-balancer)
8. [Frontend Campus Sentinel](#8-frontend-campus-sentinel)
9. [Observabilidade](#9-observabilidade)
10. [Demonstrações e integração contínua](#10-demonstrações-e-integração-contínua)
11. [Anexo — superfície REST de cada serviço](#11-anexo--superfície-rest-de-cada-serviço)

---

## 1. Visão geral do sistema

O sistema é composto por **3 microsserviços** (Users, Incidents ×2 réplicas, Notifications ×2 réplicas), **3 bases de dados PostgreSQL** (uma por serviço), **1 broker RabbitMQ** e **1 gateway Nginx**, todos ligados à rede Docker `campus-net`. Do exterior só são acessíveis o gateway (porta `8080`) e o RabbitMQ (`5672`/`15672`, apenas em `127.0.0.1`).

### 1.1 Diagrama geral de comunicação

```mermaid
flowchart LR
    subgraph HOST["Máquina anfitriã"]
        BR["Navegador<br/>Campus Sentinel (app.js)"]
        CLI["Swagger UI · requests.http<br/>scripts/*.py · GitHub Actions"]
        OPS["Operador<br/>RabbitMQ Management UI"]
        DOCKER["Docker Engine<br/>docker compose"]
    end

    subgraph NET["Rede Docker campus-net (bridge)"]
        DNS["Docker DNS<br/>127.0.0.11"]
        GW["api-gateway<br/>Nginx :80 (host :8080)"]
        US["users-service<br/>FastAPI :8000"]

        subgraph INC["incidents-service ×2"]
            IS1["incidents-service-1<br/>API REST + Outbox Relay"]
            IS2["incidents-service-2<br/>API REST + Outbox Relay"]
        end

        subgraph NOT["notifications-service ×2"]
            NS1["notifications-service-1<br/>API REST + Consumidor AMQP"]
            NS2["notifications-service-2<br/>API REST + Consumidor AMQP"]
        end

        MQ["rabbitmq<br/>AMQP :5672 · Mgmt :15672<br/>(host 127.0.0.1)"]
        UDB[("users-db<br/>PostgreSQL :5432")]
        IDB[("incidents-db<br/>PostgreSQL :5432")]
        NDB[("notifications-db<br/>PostgreSQL :5432")]
    end

    BR -->|"C1 HTTP · ficheiros estáticos"| GW
    BR -->|"C2 HTTP/JSON · /api/* · Bearer JWT"| GW
    CLI -->|"C3 HTTP/JSON · :8080"| GW
    CLI -->|"C4 HTTP · Management API"| MQ
    CLI -->|"C5 docker compose stop/start"| DOCKER
    OPS -->|"C20 HTTP · consola :15672"| MQ

    GW -.->|"C6 DNS (re-resolve 5s)"| DNS
    GW -->|"C7 HTTP · /api/users"| US
    GW -->|"C8 HTTP · Round-Robin"| IS1
    GW -->|"C8 HTTP · Round-Robin"| IS2
    GW -->|"C9 HTTP · Round-Robin"| NS1
    GW -->|"C9 HTTP · Round-Robin"| NS2

    INC -->|"C10 HTTP GET /{user_id}<br/>X-Internal-Service-Key"| US
    INC -->|"C11 HTTP GET JWKS"| US
    NOT -->|"C12 HTTP GET JWKS"| US

    US -->|"C13 SQL asyncpg"| UDB
    INC -->|"C14 SQL asyncpg"| IDB
    NOT -->|"C15 SQL asyncpg"| NDB

    INC -->|"C16 AMQP publish<br/>campus.incidents"| MQ
    MQ -->|"C17 AMQP deliver<br/>prefetch=1"| NOT
    NOT -->|"C18 AMQP ack/nack<br/>+ publish retry"| MQ

    DOCKER -.->|"C19 healthchecks"| NET
    NET -.->|"C21 stdout/stderr (logs JSON)"| DOCKER
```

### 1.2 Catálogo de comunicações

| ID | Origem → Destino | Protocolo / Porta | Conteúdo | Mecanismos associados |
| :-: | :--- | :--- | :--- | :--- |
| **C1** | Navegador → Nginx | HTTP `:8080` | `GET /`, `/app.js`, `/styles.css`, `/assets/*` | `try_files $uri $uri/ /index.html` (servido a partir de `./frontend`, montado só de leitura) |
| **C2** | Navegador → Nginx | HTTP/JSON `:8080` | `/api/users/login`, `/api/users`, `/api/users/me`, `/api/incidents/*`, `/api/notifications/*`, `/api/*/health/ready` | `Authorization: Bearer <JWT>`, `If-Match`/`expected_version`; o cliente lê `X-Instance-Id`, `X-Correlation-ID` e `X-Degraded-Mode` das respostas |
| **C3** | Swagger / `requests.http` / scripts / CI → Nginx | HTTP/JSON `:8080` | Os mesmos endpoints de C2 | Scripts usam `urllib` com `GATEWAY_URL` (por omissão `http://localhost:8080`) |
| **C4** | Scripts de demo → RabbitMQ | HTTP `127.0.0.1:15672` (Basic Auth) | `POST /api/exchanges/%2F/{exchange}/publish` (injeção de evento duplicado e de *poison pill*), `GET /api/queues/%2F/{fila}` (contagem de mensagens) | Usado em `demo_concurrency.py` e `demo_fault_tolerance.py` |
| **C5** | Scripts de demo → Docker Engine | CLI `docker compose` | `stop`/`start` de `users-service` e `rabbitmq` | Simulação de falhas em `demo_fault_tolerance.py` |
| **C6** | Nginx (e restantes containers) → Docker DNS | DNS `127.0.0.11` | Resolução de nomes de serviço (`users-service`, `incidents-db`, `rabbitmq`, …) | No Nginx: `resolver … valid=5s` + `zone` + `server … resolve` (IPs atualizados após reinícios) |
| **C7** | Nginx → `users-service` | HTTP `:8000` | Prefixo `/api/users` removido por `rewrite` | `limit_req` em `/api/users/login`; `max_fails=2 fail_timeout=5s` |
| **C8** | Nginx → `incidents-service-1/2` | HTTP `:8000` | Prefixo `/api/incidents` removido | Round-Robin, `max_fails=2 fail_timeout=5s`, `proxy_next_upstream error timeout http_502 http_503 http_504` |
| **C9** | Nginx → `notifications-service-1/2` | HTTP `:8000` | Prefixo `/api/notifications` removido | Idem C8 |
| **C10** | `incidents-service` → `users-service` | HTTP `:8000` | `GET /{user_id}` (revalidação do papel do ator e do técnico alvo) | Header `X-Internal-Service-Key` + `X-Correlation-ID`; timeout 2 s (connect 1,5 s); 3 tentativas com *exponential backoff* + *jitter*; cache TTL 60 s como recurso (`X-Degraded-Mode: true`) ou `503` |
| **C11** | `incidents-service` → `users-service` | HTTP `:8000` | `GET /.well-known/jwks.json` | No arranque (`warm_up`, 5 tentativas) e quando chega um token com `kid` desconhecido; timeout 3 s; chave pública em cache em memória |
| **C12** | `notifications-service` → `users-service` | HTTP `:8000` | `GET /.well-known/jwks.json` | Idem C11 |
| **C13** | `users-service` → `users-db` | PostgreSQL `:5432` (asyncpg) | Tabela `users` | Pool 10+10; `pg_advisory_xact_lock(1001)` na criação do esquema e `(1002)` no *bootstrap* do admin |
| **C14** | `incidents-service-1/2` → `incidents-db` | PostgreSQL `:5432` | Tabelas `incidents` e `outbox_events` | Pool 15+15 por réplica; `pg_advisory_xact_lock(2001)`; `UPDATE … WHERE version = :v` (OCC); `SELECT … FOR UPDATE SKIP LOCKED` (Outbox) |
| **C15** | `notifications-service-1/2` → `notifications-db` | PostgreSQL `:5432` | Tabela `notifications` | Pool 15+15 por réplica; `pg_advisory_xact_lock(3001)`; `UNIQUE(event_id)` (idempotência) |
| **C16** | Outbox Relay (`incidents-service-1/2`) → RabbitMQ | AMQP 0-9-1 `:5672` | Publicação na exchange `campus.incidents` (topic) | *Publisher confirms*, `delivery_mode=PERSISTENT`, `message_id = event_id`, reconexão no ciclo seguinte |
| **C17** | RabbitMQ → `notifications-service-1/2` | AMQP `:5672` | Entrega a partir de `notifications.events.queue` | *Competing consumers*, `prefetch_count=1`, ACK manual, `connect_robust` (reconexão automática) |
| **C18** | `notifications-service-1/2` → RabbitMQ | AMQP `:5672` | `basic.ack` / `basic.nack(requeue=false)` e publicação na `notifications.retry.queue` | Retry com TTL 5 s, máx. 3 tentativas, depois DLQ |
| **C19** | Docker Engine → containers | `exec` local no container | `pg_isready`, `rabbitmq-diagnostics ping`, `urllib` → `127.0.0.1:8000/health/ready` (users) ou `/health/live` (incidents, notifications) | Base do `depends_on: condition: service_healthy` |
| **C20** | Operador → RabbitMQ | HTTP `127.0.0.1:15672` | Consola web de gestão (filas, DLQ, mensagens) | Credenciais `campus` / `campus_pass` (apenas desenvolvimento) |
| **C21** | Todos os containers → Docker Engine | stdout / stderr | Logs JSON estruturados (serviços Python e Nginx) | Lidos com `docker compose logs`; recolhidos pelo CI em caso de falha |

### 1.3 Fluxo ponta-a-ponta: criar um incidente

Este diagrama de sequência mostra, por ordem, todas as comunicações envolvidas quando um utilizador cria um incidente e depois consulta as notificações. O `X-Correlation-ID` acompanha o pedido desde o gateway até à notificação gravada.

```mermaid
sequenceDiagram
    autonumber
    actor B as Navegador
    participant N as Nginx (api-gateway)
    participant I as incidents-service-1 ou 2
    participant U as users-service
    participant UDB as users-db
    participant IDB as incidents-db
    participant R as Outbox Relay (mesma réplica ou outra)
    participant MQ as RabbitMQ
    participant NS as notifications-service-1 ou 2
    participant NDB as notifications-db

    B->>N: C2 POST /api/incidents (Bearer JWT)
    Note over N: correlation_id = X-Correlation-ID do cliente ou $request_id
    N->>I: C8 POST / (X-Correlation-ID, X-Forwarded-For) Round-Robin
    Note over I: Valida assinatura RS256 com a chave pública JWKS em cache<br/>(C11 só se o kid for desconhecido)
    I->>U: C10 GET /{user_id} (X-Internal-Service-Key)
    U->>UDB: C13 SELECT users WHERE id
    UDB-->>U: linha do utilizador
    U-->>I: 200 {id, name, email, role}
    Note over I: guarda na cache TTL 60s e verifica o papel
    I->>IDB: C14 BEGIN, INSERT incidents (OPEN, version 1)
    I->>IDB: C14 INSERT outbox_events (PENDING, incident.created), COMMIT
    I-->>N: 201 + ETag "1" + X-Instance-Id
    N-->>B: 201 + X-Correlation-ID

    Note over R,MQ: Assíncrono, no máximo cerca de 0,5 s depois
    R->>IDB: C14 SELECT PENDING FOR UPDATE SKIP LOCKED
    R->>MQ: C16 basic.publish routing key incident.created
    MQ-->>R: publisher confirm
    R->>IDB: C14 UPDATE status PUBLISHED, COMMIT

    MQ->>NS: C17 deliver (prefetch 1)
    NS->>NDB: C15 INSERT notifications (UNIQUE event_id)
    NS->>MQ: C18 basic.ack

    B->>N: C2 GET /api/notifications?incident_id=...
    N->>NS: C9 GET /?incident_id=... Round-Robin
    Note over NS: Valida JWT com JWKS em cache (C12 só se kid desconhecido)
    NS->>NDB: C15 SELECT filtrado por papel
    NS-->>N: 200 lista paginada
    N-->>B: 200
```

---

## 2. Docker e infraestrutura

Todo o sistema é orquestrado pelo `docker-compose.yml`: 10 containers, 1 rede, 5 volumes nomeados e 2 *bind mounts*.

### 2.1 Containers, rede, portas e volumes

```mermaid
flowchart TB
    subgraph H["Máquina anfitriã"]
        P8080["0.0.0.0:8080"]
        P5672["127.0.0.1:5672"]
        P15672["127.0.0.1:15672"]
        CONF["./gateway/nginx.conf"]
        FE["./frontend/"]
    end

    subgraph NET["Rede campus-net (driver bridge)"]
        GW["campus-api-gateway<br/>nginx:1.27-alpine · :80"]
        US["campus-users-service<br/>imagem construída · :8000"]
        IS1["campus-incidents-service-1<br/>imagem construída · :8000"]
        IS2["campus-incidents-service-2<br/>imagem construída · :8000"]
        NS1["campus-notifications-service-1<br/>imagem construída · :8000"]
        NS2["campus-notifications-service-2<br/>imagem construída · :8000"]
        MQ["campus-rabbitmq<br/>rabbitmq:3.13-management-alpine<br/>:5672 · :15672"]
        UDB[("campus-users-db<br/>postgres:16-alpine · :5432")]
        IDB[("campus-incidents-db<br/>postgres:16-alpine · :5432")]
        NDB[("campus-notifications-db<br/>postgres:16-alpine · :5432")]
    end

    subgraph VOL["Volumes nomeados (persistentes)"]
        V1[("users_pgdata")]
        V2[("users_keys")]
        V3[("incidents_pgdata")]
        V4[("notifications_pgdata")]
        V5[("rabbitmq_data")]
    end

    P8080 -->|"publicada para :80"| GW
    P5672 -->|"publicada para :5672"| MQ
    P15672 -->|"publicada para :15672"| MQ
    CONF -->|"bind mount ro<br/>/etc/nginx/nginx.conf"| GW
    FE -->|"bind mount ro<br/>/usr/share/nginx/html"| GW

    UDB --- V1
    US ---|"/var/lib/users-keys<br/>(chave privada RSA)"| V2
    IDB --- V3
    NDB --- V4
    MQ --- V5
```

Os serviços Python e as bases de dados **não publicam portas** no anfitrião: só são alcançáveis dentro da rede `campus-net`, pelo nome do serviço.

### 2.2 Construção das imagens dos microsserviços

```mermaid
flowchart LR
    subgraph CTX["Contexto de build: raiz do repositório"]
        REQ["services/(serviço)/requirements.txt"]
        SH["shared/<br/>auth.py · observability.py"]
        APP["services/(serviço)/app/"]
    end

    BASE["python:3.12-slim<br/>PYTHONPATH=/app"]
    S1["1. COPY requirements.txt"]
    S2["2. pip install --no-cache-dir"]
    S3["3. COPY shared para /app/shared"]
    S4["4. COPY app para /app/app"]
    RUN["CMD uvicorn app.main:app<br/>--host 0.0.0.0 --port 8000"]

    BASE --> S1 --> S2 --> S3 --> S4 --> RUN
    REQ --> S1
    SH --> S3
    APP --> S4

    RUN --> IU["imagem users-service"]
    RUN --> II["imagem incidents-service<br/>(usada por 2 containers)"]
    RUN --> IN["imagem notifications-service<br/>(usada por 2 containers)"]
```

O código partilhado (`shared/`) é copiado para dentro de **cada** imagem: não há dependência em tempo de execução entre serviços para autenticação ou logging. As duas réplicas de cada serviço usam a mesma imagem e diferem apenas nas variáveis `INSTANCE_ID` (e no nome do container).

### 2.3 Resolução de nomes dentro da rede

```mermaid
sequenceDiagram
    participant C as Qualquer container
    participant DNS as Docker DNS 127.0.0.11
    participant T as Container de destino

    C->>DNS: C6 consulta A users-service (ou incidents-db, rabbitmq, ...)
    DNS-->>C: IP atual do container na campus-net
    C->>T: ligação TCP ao IP (HTTP :8000, PostgreSQL :5432 ou AMQP :5672)
    Note over C,DNS: Se o container de destino reiniciar, pode mudar de IP.<br/>Os clientes Python voltam a resolver ao abrir nova ligação.<br/>O Nginx volta a resolver a cada 5 s (resolver valid=5s + resolve).
```

### 2.4 Ordem de arranque

O `docker-compose.yml` impõe a ordem de arranque através de `depends_on`, com a condição alimentada pelos health checks (C19).

```mermaid
flowchart TB
    subgraph L1["1. Infraestrutura"]
        UDB[("users-db<br/>pg_isready")]
        IDB[("incidents-db<br/>pg_isready")]
        NDB[("notifications-db<br/>pg_isready")]
        MQ["rabbitmq<br/>rabbitmq-diagnostics ping"]
    end

    subgraph L2["2. Microsserviços"]
        US["users-service<br/>healthcheck /health/ready"]
        IS["incidents-service-1 e 2<br/>healthcheck /health/live"]
        NS["notifications-service-1 e 2<br/>healthcheck /health/live"]
    end

    GW["3. api-gateway (Nginx)"]

    UDB -->|"service_healthy"| US
    IDB -->|"service_healthy"| IS
    MQ -->|"service_healthy"| IS
    NDB -->|"service_healthy"| NS
    MQ -->|"service_healthy"| NS
    US -->|"service_started"| GW
    IS -->|"service_started"| GW
    NS -->|"service_started"| GW
```

Os serviços de incidentes e notificações **não** dependem do `users-service` no compose. Se arrancarem antes dele, o pré-carregamento do JWKS (C11/C12) falha e a chave pública é obtida no primeiro pedido autenticado (ver 4.4).

### 2.5 Health checks e reinícios

| Container | Comando do health check (C19) | Intervalo / timeout / tentativas | Política de reinício |
| :--- | :--- | :--- | :--- |
| `users-db`, `incidents-db`, `notifications-db` | `pg_isready -U <user> -d <db>` | 5 s / 3 s / 10 | nenhuma (por omissão) |
| `rabbitmq` | `rabbitmq-diagnostics -q ping` | 5 s / 5 s / 15 | nenhuma (por omissão) |
| `users-service` | `urllib` → `http://127.0.0.1:8000/health/ready` | 10 s / 3 s / 5 | `unless-stopped` |
| `incidents-service-1/2`, `notifications-service-1/2` | `urllib` → `http://127.0.0.1:8000/health/live` | 10 s / 3 s / 5 | `unless-stopped` |
| `api-gateway` | sem health check no compose (expõe `/health`) | — | `unless-stopped` |

```mermaid
stateDiagram-v2
    [*] --> starting : docker compose up
    starting --> healthy : health check com sucesso
    starting --> unhealthy : falhas consecutivas atingem o limite
    healthy --> unhealthy : falhas consecutivas atingem o limite
    unhealthy --> healthy : health check volta a ter sucesso
    healthy --> exited : processo termina
    unhealthy --> exited : processo termina
    exited --> starting : restart unless-stopped (só serviços e gateway)
    exited --> [*] : docker compose stop
```

O estado `unhealthy` serve para o `depends_on` e para diagnóstico. O Docker Compose **não** reinicia um container só por estar `unhealthy`; a política `unless-stopped` só atua quando o processo termina.

### 2.6 Arranque interno de cada serviço

```mermaid
sequenceDiagram
    autonumber
    participant US as users-service
    participant V as volume users_keys
    participant UDB as users-db
    participant IS as incidents-service
    participant IDB as incidents-db
    participant NS as notifications-service
    participant NDB as notifications-db
    participant MQ as RabbitMQ

    Note over US: lifespan do users-service
    US->>V: lê jwt_private.pem (ou gera RSA-2048 e grava com 0600)
    US->>UDB: C13 pg_advisory_xact_lock(1001) + CREATE TABLE IF NOT EXISTS
    US->>UDB: C13 pg_advisory_xact_lock(1002) + cria admin bootstrap se não existir

    Note over IS: lifespan do incidents-service (cada réplica)
    IS->>IDB: C14 pg_advisory_xact_lock(2001) + CREATE TABLE IF NOT EXISTS
    IS->>IS: cria cliente httpx para o users-service
    IS->>US: C11 GET /.well-known/jwks.json (até 5 tentativas)
    IS->>MQ: C16 ligação inicial do Outbox Relay + declara exchange

    Note over NS: lifespan do notifications-service (cada réplica)
    NS->>NDB: C15 pg_advisory_xact_lock(3001) + CREATE TABLE IF NOT EXISTS
    NS->>US: C12 GET /.well-known/jwks.json (até 5 tentativas)
    NS->>MQ: C17 connect_robust + QoS + declara topologia + consume
```

---

## 3. Bases de dados

Cada serviço tem a sua base PostgreSQL 16 (*Database-per-Service*). Nenhum serviço acede à base de outro: os dados de outros serviços são obtidos por REST (C10) ou chegam em eventos (C16/C17).

### 3.1 Modelo de dados: users-db

```mermaid
erDiagram
    USERS {
        uuid id PK
        string name "VARCHAR(120)"
        string email UK "VARCHAR(180), indexado"
        string password_hash "pbkdf2_sha256 iter salt hash"
        string role "CAMPUS_USER, TECHNICIAN ou ADMIN, indexado"
        string department "VARCHAR(100), opcional"
        timestamptz created_at
    }
```

### 3.2 Modelo de dados: incidents-db

```mermaid
erDiagram
    INCIDENTS ||--o{ OUTBOX_EVENTS : "aggregate_id (referência lógica)"
    INCIDENTS {
        uuid id PK
        string title "VARCHAR(160)"
        string category "indexado"
        string location "VARCHAR(160)"
        text description
        string priority "indexado"
        string status "indexado"
        uuid reporter_id "indexado, id em users-db"
        uuid assigned_technician_id "indexado, id em users-db"
        text resolution_notes
        int version "OCC, incrementa a cada mutação"
        timestamptz created_at
        timestamptz updated_at
        timestamptz closed_at
    }
    OUTBOX_EVENTS {
        bigint id PK "autoincrement, define a ordem de leitura"
        uuid event_id UK "chave de idempotência"
        uuid aggregate_id "indexado, id do incidente"
        string event_type
        string routing_key
        jsonb payload "envelope completo do evento"
        string status "PENDING ou PUBLISHED"
        int attempts
        text last_error
        timestamptz created_at
        timestamptz published_at
    }
```

Índice composto `ix_outbox_status_id (status, id)` para a consulta do relay.

### 3.3 Modelo de dados: notifications-db

```mermaid
erDiagram
    NOTIFICATIONS {
        uuid id PK
        uuid event_id UK "idempotência, vem de outbox_events.event_id"
        uuid incident_id "indexado"
        int incident_version "ordem lógica"
        string event_type "indexado"
        uuid recipient_id "reporter ou técnico"
        string recipient_role
        string channel "SYSTEM_LOG"
        text message
        jsonb payload "envelope recebido"
        string correlation_id
        string processed_by_instance "indexado, réplica consumidora"
        timestamptz occurred_at
        timestamptz processed_at
    }
```

Índice composto `ix_notifications_incident_version (incident_id, incident_version)`.

### 3.4 Referências entre bases (sem chaves estrangeiras)

```mermaid
flowchart LR
    subgraph UDB["users-db"]
        U["users.id"]
    end
    subgraph IDB["incidents-db"]
        I["incidents.reporter_id<br/>incidents.assigned_technician_id"]
        O["outbox_events.event_id<br/>outbox_events.payload"]
    end
    subgraph NDB["notifications-db"]
        N["notifications.event_id<br/>notifications.recipient_id<br/>notifications.payload"]
    end

    I -.->|"validado por REST (C10), não por FK"| U
    O -.->|"copiado via RabbitMQ (C16, C17)"| N
    N -.->|"recipient_id contém um users.id"| U
```

A integridade entre serviços é garantida pela aplicação (validação via C10 antes de gravar) e não pela base de dados, o que mantém as bases independentes.

### 3.5 Ligações e pools

```mermaid
flowchart LR
    subgraph USP["users-service"]
        UE["AsyncEngine<br/>pool 10 + overflow 10<br/>pool_pre_ping"]
    end
    subgraph ISP["incidents-service-1 e 2"]
        IE1["AsyncEngine réplica 1<br/>pool 15 + overflow 15"]
        IE2["AsyncEngine réplica 2<br/>pool 15 + overflow 15"]
    end
    subgraph NSP["notifications-service-1 e 2"]
        NE1["AsyncEngine réplica 1<br/>pool 15 + overflow 15"]
        NE2["AsyncEngine réplica 2<br/>pool 15 + overflow 15"]
    end

    UE -->|"C13 até 20 ligações"| UDB[("users-db")]
    IE1 -->|"C14 até 30 ligações"| IDB[("incidents-db")]
    IE2 -->|"C14 até 30 ligações"| IDB
    NE1 -->|"C15 até 30 ligações"| NDB[("notifications-db")]
    NE2 -->|"C15 até 30 ligações"| NDB
```

Cada pedido HTTP recebe uma sessão própria (`get_db`). O Outbox Relay e o consumidor AMQP abrem as suas sessões a partir do mesmo pool. No pior caso, cada base de incidentes ou notificações recebe 60 ligações, abaixo do limite por omissão do PostgreSQL (100).

### 3.6 Criação do esquema entre réplicas

```mermaid
sequenceDiagram
    participant R1 as incidents-service-1
    participant R2 as incidents-service-2
    participant IDB as incidents-db

    par Arranque simultâneo
        R1->>IDB: BEGIN, SELECT pg_advisory_xact_lock(2001)
        IDB-->>R1: lock obtido
    and
        R2->>IDB: BEGIN, SELECT pg_advisory_xact_lock(2001)
        Note over R2,IDB: fica à espera do lock
    end
    R1->>IDB: CREATE TABLE incidents, outbox_events (se não existirem)
    R1->>IDB: COMMIT (liberta o lock)
    IDB-->>R2: lock obtido
    R2->>IDB: CREATE TABLE IF NOT EXISTS (nada a fazer)
    R2->>IDB: COMMIT
```

O mesmo padrão é usado no `notifications-service` (lock `3001`) e no `users-service` (`1001` para o esquema e `1002` para o administrador inicial).

### 3.7 Concorrência otimista entre réplicas (OCC)

Cenário do `demo_concurrency.py`: duas atribuições simultâneas sobre a versão 1 do mesmo incidente, distribuídas pelo Nginx por réplicas diferentes.

```mermaid
sequenceDiagram
    autonumber
    actor A as Admin (pedido 1)
    actor B as Admin (pedido 2)
    participant N as Nginx
    participant R1 as incidents-service-1
    participant R2 as incidents-service-2
    participant IDB as incidents-db

    par
        A->>N: POST /assign (If-Match "1", técnico A)
        N->>R1: C8
    and
        B->>N: POST /assign (If-Match "1", técnico B)
        N->>R2: C8
    end
    R2->>IDB: C14 UPDATE incidents SET ..., version = 2 WHERE id AND version = 1
    IDB-->>R2: 1 linha (bloqueia a linha até ao COMMIT)
    R1->>IDB: C14 UPDATE ... WHERE id AND version = 1
    Note over R1,IDB: espera pelo COMMIT de R2
    R2->>IDB: INSERT outbox_events, COMMIT
    IDB-->>R1: 0 linhas (a versão já é 2)
    R1->>IDB: ROLLBACK
    R2-->>N: 200 (ETag "2")
    R1-->>N: 409 VERSION_CONFLICT (expected 1, current 2)
    N-->>B: 200
    N-->>A: 409
```

### 3.8 Idempotência entre consumidores

```mermaid
sequenceDiagram
    participant MQ as RabbitMQ
    participant N1 as notifications-service-1
    participant N2 as notifications-service-2
    participant NDB as notifications-db

    MQ->>N1: C17 evento E (event_id X)
    N1->>NDB: C15 INSERT notifications (event_id X)
    NDB-->>N1: OK
    N1->>MQ: C18 ack
    Note over MQ: o mesmo evento chega de novo<br/>(republicação do relay ou injeção pelo demo via C4)
    MQ->>N2: C17 evento E (event_id X)
    N2->>NDB: C15 INSERT notifications (event_id X)
    NDB-->>N2: violação UNIQUE(event_id)
    N2->>MQ: C18 ack (duplicado ignorado, nada é gravado)
```

### 3.9 Filtragem por papel nas consultas

```mermaid
flowchart TB
    T["Pedido GET com JWT válido"] --> R{"Papel no token"}

    R -->|"CAMPUS_USER"| C1["GET /incidents<br/>WHERE reporter_id = sub<br/>(parâmetro reporter_id ignorado)"]
    R -->|"CAMPUS_USER"| C2["GET /incidents/{id}<br/>403 se reporter_id diferente de sub"]
    R -->|"CAMPUS_USER"| C3["GET /notifications<br/>WHERE recipient_id = sub<br/>OR payload.data.reporter_id = sub"]
    R -->|"CAMPUS_USER ou TECHNICIAN"| C4["GET /users<br/>403 ADMIN_REQUIRED (usar /users/me)"]
    R -->|"CAMPUS_USER"| C5["GET /notifications/stats<br/>403 FORBIDDEN_ROLE"]

    R -->|"TECHNICIAN ou ADMIN"| T1["GET /incidents e /notifications<br/>todos os registos, filtros opcionais"]
    R -->|"TECHNICIAN ou ADMIN"| T2["GET /notifications/stats"]
    R -->|"ADMIN"| A1["GET /users<br/>lista paginada, filtro role"]
```

---

## 4. Autenticação e users-service

### 4.1 Visão geral da segurança

```mermaid
flowchart LR
    U["users-service<br/>chave privada RSA-2048<br/>(volume users_keys)"]
    I["incidents-service"]
    N["notifications-service"]
    C["Cliente"]

    C -->|"POST /login (rate limit Nginx)"| U
    U -->|"JWT RS256 (kid, sub, role, email, iss, exp)"| C
    C -->|"Authorization: Bearer JWT"| I
    C -->|"Authorization: Bearer JWT"| N
    U -->|"C11/C12 JWKS (só chave pública)"| I
    U -->|"C11/C12 JWKS (só chave pública)"| N
    I -->|"C10 X-Internal-Service-Key (comparação em tempo constante)"| U
```

- Apenas o `users-service` assina tokens; os outros serviços **só verificam** (algoritmo fixo `RS256`, o que impede *algorithm confusion* com HS256).
- A comunicação serviço-a-serviço C10 é autenticada com uma chave partilhada (`X-Internal-Service-Key`) e não com o JWT do utilizador.
- Portas expostas: `8080` (gateway, todas as interfaces) e `5672`/`15672` (RabbitMQ, apenas `127.0.0.1`).

### 4.2 Login e emissão do token

```mermaid
sequenceDiagram
    autonumber
    actor C as Cliente
    participant N as Nginx
    participant U as users-service
    participant UDB as users-db

    C->>N: C2 POST /api/users/login {email, password}
    N->>N: limit_req login_limit (30/min por IP, burst 15)
    alt limite excedido
        N-->>C: 429 RATE_LIMIT_EXCEEDED + Retry-After 2
    else dentro do limite
        N->>U: C7 POST /login
        U->>UDB: C13 SELECT users WHERE email
        UDB-->>U: utilizador e password_hash
        U->>U: PBKDF2-HMAC-SHA256 (100 000 iterações) + compare_digest
        alt credenciais inválidas
            U-->>N: 401 INVALID_CREDENTIALS
            N-->>C: 401
        else credenciais válidas
            U->>U: assina JWT RS256 com a chave privada (header kid)
            U-->>N: 200 {access_token, expires_in 3600, user}
            N-->>C: 200
        end
    end
```

### 4.3 Registo de utilizadores e proteção contra escalada de privilégios

```mermaid
flowchart TB
    P["POST /api/users {role, ...}"] --> R{"role pedido"}
    R -->|"CAMPUS_USER"| OK["Permitido sem token<br/>(auto-registo público)"]
    R -->|"TECHNICIAN ou ADMIN"| T{"Bearer JWT presente?"}
    T -->|"não"| F1["403 ADMIN_REQUIRED_FOR_PRIVILEGED_ROLE"]
    T -->|"sim"| V{"assinatura RS256 válida?"}
    V -->|"não"| F2["401 INVALID_TOKEN ou TOKEN_EXPIRED"]
    V -->|"sim"| A{"papel do token = ADMIN?"}
    A -->|"não"| F3["403 ADMIN_REQUIRED_FOR_PRIVILEGED_ROLE"]
    A -->|"sim"| OK2["Permitido"]
    OK --> DB["C13 INSERT users<br/>(hash PBKDF2 com salt)"]
    OK2 --> DB
    DB -->|"email duplicado"| F4["409 USER_EMAIL_ALREADY_EXISTS"]
    DB -->|"sucesso"| S["201 utilizador criado"]
```

### 4.4 Validação de tokens nos outros serviços (JWKS)

```mermaid
flowchart TB
    IN["Pedido com Authorization: Bearer JWT"] --> H{"Cabeçalho JWT legível?"}
    H -->|"não"| E1["401 INVALID_TOKEN"]
    H -->|"sim"| ALG{"alg = RS256?"}
    ALG -->|"não (ex.: HS256)"| E2["401 INVALID_TOKEN"]
    ALG -->|"sim"| K{"kid na cache local?"}
    K -->|"sim"| DEC["Verifica assinatura, exp, iss,<br/>claims sub, role, email, iat"]
    K -->|"não"| REF["C11/C12 GET /.well-known/jwks.json<br/>(timeout 3 s)"]
    REF --> K2{"kid agora conhecido?"}
    K2 -->|"sim"| DEC
    K2 -->|"não e cache vazia"| E3["503 JWKS_UNAVAILABLE"]
    K2 -->|"não e cache com outras chaves"| E4["401 INVALID_TOKEN"]
    DEC -->|"expirado"| E5["401 TOKEN_EXPIRED"]
    DEC -->|"inválido"| E6["401 INVALID_TOKEN"]
    DEC -->|"válido"| OK["AuthenticatedActor (user_id, role, email)"]
```

Como a chave pública fica em cache, os serviços continuam a validar tokens mesmo com o `users-service` em baixo.

### 4.5 Revalidação do utilizador: Incidents → Users com retry, backoff e cache

```mermaid
sequenceDiagram
    autonumber
    participant I as incidents-service (UsersClient)
    participant U as users-service
    participant K as Cache TTL local (60 s, por réplica)

    I->>U: C10 tentativa 1 GET /{user_id} (timeout 2 s)
    alt 200
        U-->>I: utilizador
        I->>K: guarda (expira em 60 s)
        Note over I: segue a operação normalmente
    else 404
        U-->>I: 404
        I->>K: remove entrada
        Note over I: 404 USER_NOT_FOUND, sem novas tentativas
    else erro de rede, timeout ou 5xx
        Note over I: espera 0,2 s + jitter (0,02 a 0,1 s)
        I->>U: C10 tentativa 2
        Note over I: espera 0,4 s + jitter
        I->>U: C10 tentativa 3
        I->>K: procura entrada válida
        alt entrada em cache
            K-->>I: utilizador
            Note over I: modo degradado, resposta com X-Degraded-Mode true
        else sem entrada
            Note over I: 503 USERS_SERVICE_UNAVAILABLE
        end
    end
```

A cache é local a cada réplica: um utilizador pode estar na cache da réplica 1 e não na da réplica 2. Por isso, o `demo_fault_tolerance.py` aquece a cache com dois pedidos (um por réplica).

---

## 5. RabbitMQ — comunicação assíncrona

O RabbitMQ desacopla o `incidents-service` (produtor) do `notifications-service` (consumidor). Os eventos são publicados pelo **Outbox Relay** (C16) e consumidos em regime de **Competing Consumers** pelas duas réplicas de notificações (C17/C18).

### 5.1 Topologia de exchanges e filas

```mermaid
flowchart LR
    subgraph PROD["Produtores (C16)"]
        R1["Outbox Relay<br/>incidents-service-1"]
        R2["Outbox Relay<br/>incidents-service-2"]
    end

    SCR["Scripts de demo (C4)<br/>Management HTTP API"]

    EX{{"Exchange campus.incidents<br/>tipo topic · durable"}}
    Q[["Fila notifications.events.queue<br/>durable<br/>x-dead-letter-exchange = campus.incidents.dlx<br/>x-dead-letter-routing-key = dead"]]
    RQ[["Fila notifications.retry.queue<br/>durable<br/>x-message-ttl = 5000 ms<br/>x-dead-letter-exchange = (default)<br/>x-dead-letter-routing-key = notifications.events.queue"]]
    DEF{{"Default exchange<br/>(nome vazio, direct)"}}
    DLX{{"Exchange campus.incidents.dlx<br/>tipo direct · durable"}}
    DLQ[["Fila notifications.dlq<br/>durable"]]

    subgraph CONS["Consumidores (C17 / C18)"]
        N1["notifications-service-1<br/>prefetch=1 · ACK manual"]
        N2["notifications-service-2<br/>prefetch=1 · ACK manual"]
    end

    R1 -->|"incident.created<br/>incident.assigned<br/>incident.status_updated<br/>incident.closed"| EX
    R2 -->|"mesmas routing keys"| EX
    SCR -->|"duplicado / poison pill"| EX

    EX -->|"binding incident.#"| Q
    Q -->|"C17 deliver"| N1
    Q -->|"C17 deliver"| N2

    N1 -->|"C18 erro transitório<br/>publish com x-retry-count+1"| DEF
    N2 -->|"C18 erro transitório"| DEF
    DEF -->|"routing key = nome da fila"| RQ
    RQ -->|"TTL expira (dead-letter)"| DEF
    DEF -->|"routing key notifications.events.queue"| Q

    N1 -->|"C18 nack requeue=false<br/>(poison pill ou retries esgotados)"| Q
    Q -->|"dead-letter, routing key dead"| DLX
    DLX -->|"binding dead"| DLQ
```

**Quem declara o quê:** o Outbox Relay declara apenas a exchange `campus.incidents`. As filas, a DLX e os bindings são todos declarados pelo `notifications-service` no arranque (`_setup_topology`). Todas as entidades são `durable` e as mensagens são `PERSISTENT`, guardadas no volume `rabbitmq_data`, pelo que sobrevivem a um reinício do broker.

### 5.2 Formato da mensagem AMQP

| Propriedade AMQP | Valor |
| :--- | :--- |
| `routing_key` | Tipo de evento (`incident.created`, `incident.assigned`, `incident.status_updated`, `incident.closed`) |
| `message_id` | `event_id` (UUID, chave de idempotência) |
| `correlation_id` | `X-Correlation-ID` do pedido HTTP original |
| `type` | Tipo de evento |
| `content_type` | `application/json` |
| `delivery_mode` | `2` (persistente) |
| `headers.x-retry-count` | `0` na publicação; incrementado em cada retry |

Corpo (envelope canónico, `schema_version = 1`):

```json
{
  "event_id": "uuid",
  "event_type": "incident.assigned",
  "schema_version": 1,
  "occurred_at": "2026-12-17T10:00:00+00:00",
  "correlation_id": "…",
  "producer_instance": "incidents-service-2",
  "data": {
    "incident_id": "uuid", "incident_version": 2,
    "title": "…", "category": "EQUIPMENT", "location": "…", "priority": "HIGH",
    "previous_status": "OPEN", "status": "ASSIGNED",
    "reporter_id": "uuid", "assigned_technician_id": "uuid",
    "actor_id": "uuid", "actor_role": "ADMIN", "resolution_notes": null
  }
}
```

### 5.3 Ciclo de vida de uma mensagem no consumidor

```mermaid
sequenceDiagram
    autonumber
    participant MQ as RabbitMQ<br/>notifications.events.queue
    participant NS as notifications-service (réplica 1 ou 2)
    participant NDB as notifications-db
    participant RQ as notifications.retry.queue
    participant DLQ as campus.incidents.dlx para notifications.dlq

    MQ->>NS: C17 deliver (prefetch 1, sem ACK automático)
    NS->>NS: json.loads + validação Pydantic do envelope

    alt Payload inválido (poison pill)
        NS->>MQ: C18 nack(requeue=false)
        MQ->>DLQ: dead-letter imediato (routing key dead)
    else Payload válido
        NS->>NDB: C15 INSERT notifications (UNIQUE event_id)
        alt Commit com sucesso
            NDB-->>NS: OK
            NS->>MQ: C18 basic.ack
        else IntegrityError (event_id já existe)
            NDB-->>NS: violação UNIQUE
            Note over NS: Duplicado ignorado (idempotência)
            NS->>MQ: C18 basic.ack
        else Erro transitório e x-retry-count menor que 3
            NDB-->>NS: erro (por exemplo BD indisponível)
            NS->>RQ: C18 publish na default exchange (x-retry-count + 1)
            NS->>MQ: C18 basic.ack do original
            Note over RQ: aguarda TTL de 5 s
            RQ->>MQ: dead-letter de volta à fila principal
        else Erro transitório e retries esgotados
            NS->>MQ: C18 nack(requeue=false)
            MQ->>DLQ: dead-letter (routing key dead)
        end
    end
```

### 5.4 Distribuição entre réplicas (Competing Consumers)

```mermaid
sequenceDiagram
    participant MQ as notifications.events.queue
    participant N1 as notifications-service-1
    participant N2 as notifications-service-2

    MQ->>N1: mensagem 1
    MQ->>N2: mensagem 2
    Note over N1,N2: prefetch_count=1, cada réplica só recebe nova mensagem depois do ACK da anterior
    N1->>MQ: ack 1
    MQ->>N1: mensagem 3
    N2->>MQ: ack 2
    MQ->>N2: mensagem 4
```

Cada notificação grava `processed_by_instance`, o que permite ver a distribuição em `GET /api/notifications/stats`.

### 5.5 Ligação e recuperação

```mermaid
stateDiagram-v2
    state "Consumidor (connect_robust)" as CONS {
        [*] --> Ligando
        Ligando --> Consumindo : ligação, QoS, topologia e consume
        Ligando --> Espera3s : falha na ligação inicial
        Espera3s --> Ligando
        Consumindo --> Reconectando : broker cai (ready 503, live 200)
        Reconectando --> Consumindo : aio-pika restaura canal e consumo
    }
```

```mermaid
stateDiagram-v2
    state "Outbox Relay (connect simples)" as REL {
        [*] --> Ligado : ligação inicial com publisher confirms
        [*] --> Desligado : broker indisponível no arranque
        Ligado --> Desligado : erro ao publicar (fecha ligação)
        Desligado --> Desligado : ciclo de 0,5 s, eventos ficam PENDING
        Desligado --> Ligado : nova ligação bem sucedida
    }
```

| Componente | Comportamento em falha do broker | Probe |
| :--- | :--- | :--- |
| Outbox Relay (C16) | Os eventos ficam `PENDING` na BD; nova tentativa de ligação a cada ciclo (0,5 s) | `incidents /health/ready` devolve `200` com `status=degraded` |
| Consumidor (C17/C18) | Reconexão automática da biblioteca; se a ligação inicial falhar, nova tentativa a cada 3 s | `notifications /health/ready` devolve `503`; `/health/live` mantém `200` |

**Notas para a defesa:**
- A semântica de entrega é **at-least-once**: pode haver duplicados (por exemplo, se o relay publicar e falhar antes do `COMMIT`), que são absorvidos pelo `UNIQUE(event_id)`.
- A **ordem de entrega não é garantida** (2 relays, 2 consumidores e a fila de retry). A ordem lógica é reconstruída na leitura: `GET /api/notifications?incident_id=…` ordena por `incident_version`.
- Como as filas são declaradas pelo consumidor, um evento publicado antes de o `notifications-service` ter arrancado pela primeira vez não teria fila de destino. Depois da primeira execução, a topologia persiste no volume do broker.

---

## 6. Transactional Outbox e ciclo de vida do incidente

O padrão **Transactional Outbox** resolve o problema do *dual write* (gravar na BD **e** publicar no broker não é atómico). O `incidents-service` grava a mutação e o evento na **mesma transação** (C14). Um processo em segundo plano, o **Outbox Relay** (que corre dentro de cada réplica), lê os eventos pendentes e publica-os no RabbitMQ (C16).

### 6.1 Máquina de estados do incidente e eventos emitidos

```mermaid
stateDiagram-v2
    [*] --> OPEN : POST /incidents, emite incident.created
    OPEN --> ASSIGNED : POST /assign, emite incident.assigned
    ASSIGNED --> IN_PROGRESS : PATCH /status, emite incident.status_updated
    ASSIGNED --> RESOLVED : PATCH /status, emite incident.status_updated
    IN_PROGRESS --> RESOLVED : PATCH /status, emite incident.status_updated
    IN_PROGRESS --> ASSIGNED : PATCH /status, emite incident.status_updated
    RESOLVED --> IN_PROGRESS : PATCH /status, emite incident.status_updated
    IN_PROGRESS --> ASSIGNED : POST /assign (reatribuição)
    RESOLVED --> ASSIGNED : POST /assign (reatribuição)
    OPEN --> CLOSED : POST /close (só ADMIN), emite incident.closed
    ASSIGNED --> CLOSED : POST /close, emite incident.closed
    IN_PROGRESS --> CLOSED : POST /close, emite incident.closed
    RESOLVED --> CLOSED : POST /close, emite incident.closed
    CLOSED --> [*]
```

Todas as mutações exigem papel `TECHNICIAN` ou `ADMIN` (exceto a criação) e a versão esperada (`If-Match` ou `expected_version`). `ASSIGNED` também pode ser reatribuído a outro técnico. Um incidente `CLOSED` não aceita mais alterações (`409 INCIDENT_ALREADY_CLOSED`).

### 6.2 Escrita atómica: mutação + evento (com OCC)

Exemplo com `POST /api/incidents/{id}/assign`; `PATCH /status` e `POST /close` seguem o mesmo padrão.

```mermaid
sequenceDiagram
    autonumber
    actor C as Cliente
    participant N as Nginx
    participant I as incidents-service
    participant U as users-service
    participant IDB as incidents-db

    C->>N: C2 POST /api/incidents/{id}/assign (If-Match "1", technician_id)
    N->>I: C8 POST /{id}/assign
    I->>U: C10 GET /{actor_id} (papel ADMIN ou TECHNICIAN?)
    U-->>I: 200
    I->>U: C10 GET /{technician_id} (é TECHNICIAN?)
    U-->>I: 200
    I->>IDB: C14 SELECT incidents WHERE id (máquina de estados)
    I->>IDB: C14 UPDATE incidents SET status ASSIGNED, version = version+1<br/>WHERE id = :id AND version = 1 RETURNING version

    alt 0 linhas afetadas (outra réplica alterou primeiro)
        I->>IDB: ROLLBACK
        I-->>N: 409 VERSION_CONFLICT (expected 1, current 2)
        N-->>C: 409
    else 1 linha afetada
        I->>IDB: C14 INSERT outbox_events (PENDING, incident.assigned, payload JSONB)
        I->>IDB: COMMIT (incidente e evento juntos)
        I-->>N: 200 + ETag "2"
        N-->>C: 200
    end
```

### 6.3 Publicação pelo Outbox Relay (2 réplicas em paralelo)

```mermaid
sequenceDiagram
    autonumber
    participant R1 as Outbox Relay<br/>incidents-service-1
    participant R2 as Outbox Relay<br/>incidents-service-2
    participant IDB as incidents-db<br/>outbox_events
    participant MQ as RabbitMQ<br/>campus.incidents

    par Réplica 1
        R1->>IDB: BEGIN, SELECT ... WHERE status PENDING<br/>ORDER BY id LIMIT 20 FOR UPDATE SKIP LOCKED
        IDB-->>R1: eventos 1 a 20 (bloqueados)
    and Réplica 2
        R2->>IDB: BEGIN, mesma query
        IDB-->>R2: eventos 21 a 40 (ignora as linhas bloqueadas por R1)
    end

    loop Para cada evento do lote
        R1->>MQ: C16 basic.publish (persistent, message_id = event_id)
        alt Publisher confirm recebido
            MQ-->>R1: confirm
            R1->>R1: status PUBLISHED, published_at = agora, attempts+1
        else Falha na publicação
            R1->>R1: last_error, attempts+1, fecha a ligação e interrompe o lote
        end
    end
    R1->>IDB: COMMIT (liberta os bloqueios)

    alt Broker indisponível antes do lote
        R2->>MQ: C16 tentativa de ligação
        MQ--xR2: erro de ligação
        R2->>IDB: attempts+1, last_error, COMMIT (continuam PENDING)
    end

    Note over R1,R2: Sem eventos: dorme 0,5 s. Com eventos publicados: novo ciclo imediato.<br/>A cada 300 s: DELETE dos PUBLISHED com published_at anterior a agora - 24 h
```

### 6.4 Estados de um registo `outbox_events`

```mermaid
stateDiagram-v2
    [*] --> PENDING : INSERT na transação da mutação
    PENDING --> PENDING : broker indisponível ou falha na publicação (attempts+1, last_error)
    PENDING --> PUBLISHED : publisher confirm e COMMIT do relay
    PUBLISHED --> [*] : pruning após OUTBOX_RETENTION_HOURS (24 h)
```

### 6.5 Garantias e parâmetros

| Aspeto | Implementação |
| :--- | :--- |
| Atomicidade | Incidente e evento na mesma transação PostgreSQL: ou existem os dois, ou nenhum |
| Sem trabalho duplicado entre réplicas | `FOR UPDATE SKIP LOCKED` |
| Durabilidade no broker | *Publisher confirms* + `delivery_mode=PERSISTENT` |
| Duplicados residuais | Crash entre o *confirm* e o `COMMIT` leva a nova publicação; absorvido pelo `UNIQUE(event_id)` no consumidor |
| Crescimento da tabela | *Pruning* periódico (`OUTBOX_PRUNE_INTERVAL_SECONDS=300`, `OUTBOX_RETENTION_HOURS=24`) |
| Observabilidade | `GET /api/incidents/health/ready` devolve `outbox_pending_events`, `outbox_pruned_total` e `rabbitmq_relay` |
| Parâmetros | `OUTBOX_POLL_INTERVAL_SECONDS=0.5`, lote de 20 eventos, timeout de publicação 5 s, timeout de ligação 5 s |

---

## 7. Nginx — API Gateway e Load Balancer

O Nginx é o **ponto de entrada único** (porta `8080` no anfitrião). Serve o frontend, encaminha os pedidos `/api/*` para os serviços, faz balanceamento Round-Robin e *failover* entre réplicas, limita tentativas de login e gera/propaga o `X-Correlation-ID`.

### 7.1 Encaminhamento de pedidos (blocos `location`)

```mermaid
flowchart TB
    REQ["Pedido HTTP em :80 (host :8080)<br/>C1 / C2 / C3"]
    CID["map: correlation_id =<br/>X-Correlation-ID do cliente ou $request_id"]
    REQ --> CID --> M{"Correspondência de location<br/>(exatas primeiro, depois regex por ordem, por fim prefixo /)"}

    M -->|"= /health"| H["200 JSON<br/>status ok, service api-gateway<br/>(responde o próprio Nginx)"]

    M -->|"= /api/users/login"| RL{"limit_req zone=login_limit<br/>30 pedidos/min por IP<br/>burst=15 nodelay"}
    RL -->|"dentro do limite"| RW1["rewrite /api/users/login para /login"]
    RL -->|"excedido"| E429["429 RATE_LIMIT_EXCEEDED<br/>JSON + Retry-After: 2"]
    RW1 --> UB

    M -->|"~ ^/api/users(/.*)?$"| RW2["rewrite remove /api/users"] --> UB
    M -->|"~ ^/api/incidents(/.*)?$"| RW3["rewrite remove /api/incidents"] --> IB
    M -->|"~ ^/api/notifications(/.*)?$"| RW4["rewrite remove /api/notifications"] --> NB
    M -->|"/ (restantes caminhos)"| ST["Ficheiros estáticos /usr/share/nginx/html<br/>try_files uri, uri/, /index.html"]

    subgraph UPS["Upstreams (zone + resolve, DNS 127.0.0.11 valid=5s, C6)"]
        UB["users_backend<br/>users-service:8000"]
        IB["incidents_backend (Round-Robin)<br/>incidents-service-1:8000<br/>incidents-service-2:8000"]
        NB["notifications_backend (Round-Robin)<br/>notifications-service-1:8000<br/>notifications-service-2:8000"]
    end

    UB -->|"C7"| US["users-service"]
    IB -->|"C8"| IS1["incidents-service-1"]
    IB -->|"C8"| IS2["incidents-service-2"]
    NB -->|"C9"| NS1["notifications-service-1"]
    NB -->|"C9"| NS2["notifications-service-2"]
```

O `rewrite` remove o prefixo (`/api/incidents/abc/assign` passa a `/abc/assign`) e a *query string* é preservada. Os serviços FastAPI estão configurados com `root_path=/api/<serviço>`, para que a documentação Swagger gere URLs corretos atrás do gateway.

### 7.2 Balanceamento e failover

```mermaid
sequenceDiagram
    autonumber
    actor C as Cliente
    participant N as Nginx<br/>incidents_backend
    participant I1 as incidents-service-1
    participant I2 as incidents-service-2

    C->>N: GET /api/incidents (pedido A)
    N->>I1: C8 GET / (Round-Robin)
    I1-->>N: 200 (X-Instance-Id incidents-service-1)
    N-->>C: 200
    C->>N: GET /api/incidents (pedido B)
    N->>I2: C8 GET /
    I2-->>N: 200 (X-Instance-Id incidents-service-2)
    N-->>C: 200

    Note over I1: incidents-service-1 cai
    C->>N: GET /api/incidents (pedido C)
    N->>I1: C8 tentativa (proxy_connect_timeout 3s)
    I1--xN: erro de ligação
    Note over N: proxy_next_upstream error timeout 502 503 504<br/>falha contabilizada (max_fails=2 em fail_timeout=5s)
    N->>I2: C8 nova tentativa no servidor seguinte
    I2-->>N: 200
    N-->>C: 200 (o cliente não vê a falha)
    Note over N: Com 2 falhas em 5 s, o servidor 1 fica fora da rotação durante 5 s
```

**Nota:** por omissão, o Nginx **não** repete pedidos não idempotentes (`POST`, `PATCH`) noutro servidor se o pedido já tiver sido enviado ao primeiro. Para estes métodos, o *failover* só acontece quando a ligação falha antes do envio (por exemplo, réplica parada).

### 7.3 Rate limiting no login

```mermaid
sequenceDiagram
    actor A as Cliente (mesmo IP)
    participant N as Nginx login_limit

    Note over N: Taxa base 30 pedidos/min (1 a cada 2 s) e burst de 15 sem atraso
    A->>N: pedidos 1 a 16 em rajada
    N-->>A: aceites e encaminhados para o users-service (C7)
    A->>N: pedido 17 na mesma rajada
    N-->>A: 429 RATE_LIMIT_EXCEEDED, Retry-After 2
    Note over A,N: O balde liberta 1 lugar a cada 2 s
    A->>N: novo pedido passados 2 s
    N-->>A: aceite
```

### 7.4 Cabeçalhos e parâmetros

| Cabeçalho / parâmetro | Direção | Função |
| :--- | :--- | :--- |
| `X-Correlation-ID` | Cliente → Nginx → serviço → evento AMQP → notificação; devolvido ao cliente | Rastreabilidade ponta-a-ponta; presente nos logs JSON de todos os componentes |
| `Host`, `X-Real-IP`, `X-Forwarded-For`, `X-Forwarded-Proto` | Nginx → serviço | Origem real do pedido |
| `X-Instance-Id`, `X-Service-Name` | Serviço → cliente | Identifica a réplica que respondeu (demo de escalabilidade) |
| `ETag` / `If-Match` | Serviço ↔ cliente | Versão do incidente para o OCC |
| `X-Degraded-Mode: true` | `incidents-service` → cliente | A operação usou a cache TTL porque o `users-service` estava indisponível |
| `Retry-After: 2` | Nginx → cliente | Em respostas `429` do rate limiting |
| `proxy_connect_timeout 3s`, `proxy_send_timeout 10s`, `proxy_read_timeout 15s` | Nginx → upstream | Tempos limite defensivos |
| `access_log` em JSON | Nginx → stdout (C21) | Regista `correlation_id`, `upstream_addr`, `upstream_status` e `request_time` |

---

## 8. Frontend Campus Sentinel

A interface web é uma aplicação estática (HTML, CSS e JavaScript sem framework) servida pelo Nginx (C1). Todas as chamadas à API passam pelo mesmo gateway (C2), por isso não há pedidos entre origens diferentes (CORS).

### 8.1 Vistas e endpoints chamados

```mermaid
flowchart LR
    subgraph UI["Campus Sentinel (navegador)"]
        LOGIN["Ecrã de login e registo"]
        OV["Vista Visão geral"]
        INC["Vista Incidentes<br/>+ detalhe do incidente"]
        NOTI["Vista Notificações"]
        USR["Vista Utilizadores<br/>(só ADMIN)"]
        HP["Painel de estado dos serviços"]
        LS[("localStorage<br/>cs_token, cs_user,<br/>cs_read_notifs, cs_theme")]
    end

    GW["Nginx :8080"]

    LOGIN -->|"POST /api/users/login<br/>POST /api/users (CAMPUS_USER)"| GW
    LOGIN -->|"guarda token e utilizador"| LS
    OV -->|"GET /api/incidents, /api/notifications"| GW
    INC -->|"GET /api/incidents?filtros<br/>GET /api/incidents/{id}<br/>GET /api/notifications?incident_id"| GW
    INC -->|"POST /api/incidents<br/>POST /{id}/assign (If-Match)<br/>PATCH /{id}/status (If-Match)<br/>POST /{id}/close (If-Match)"| GW
    NOTI -->|"GET /api/notifications?event_type<br/>GET /api/notifications/stats"| GW
    USR -->|"GET /api/users (ADMIN) ou /api/users/me<br/>POST /api/users com JWT ADMIN"| GW
    HP -->|"GET /api/users, /api/incidents e /api/notifications<br/>/health/ready"| GW
    LS -->|"Authorization: Bearer token"| GW
```

### 8.2 Sessão, ações e atualização periódica

```mermaid
sequenceDiagram
    autonumber
    actor P as Pessoa
    participant FE as app.js
    participant LS as localStorage
    participant N as Nginx (C2)

    P->>FE: abre http://localhost:8080
    FE->>N: C1 GET / , app.js, styles.css
    FE->>LS: lê cs_token e cs_user
    alt sem sessão
        FE-->>P: ecrã de login
        P->>FE: email e password
        FE->>N: POST /api/users/login
        N-->>FE: 200 access_token e user
        FE->>LS: grava cs_token e cs_user
    end
    FE->>N: refreshAllData (users ou me, incidents, notifications, health)
    N-->>FE: dados + X-Instance-Id + X-Correlation-ID
    FE-->>P: vistas adaptadas ao papel e diagnóstico da última réplica

    loop a cada 5 s, com sessão
        FE->>N: GET /api/*/health/ready (3 serviços)
        FE->>N: GET /api/notifications (nas vistas Visão geral e Notificações)
    end

    P->>FE: Assumir incidente (TECHNICIAN)
    FE->>N: POST /api/incidents/{id}/assign, If-Match versão atual, technician_id próprio
    alt 409 VERSION_CONFLICT
        N-->>FE: 409
        FE->>N: recarrega a lista de incidentes
    else 200
        N-->>FE: 200 (X-Degraded-Mode mostra aviso se true)
    end

    alt resposta 401 TOKEN_EXPIRED, INVALID_TOKEN ou MISSING_AUTH_TOKEN
        FE->>LS: apaga cs_token e cs_user
        FE-->>P: volta ao ecrã de login
    end
```

---

## 9. Observabilidade

### 9.1 Propagação do X-Correlation-ID

```mermaid
flowchart LR
    C["Cliente<br/>(pode enviar X-Correlation-ID)"]
    N["Nginx<br/>map: header do cliente ou $request_id"]
    MW["ObservabilityMiddleware<br/>contextvar correlation_id"]
    UC["UsersClient<br/>header X-Correlation-ID em C10"]
    OB["outbox_events.payload<br/>campo correlation_id"]
    AM["Mensagem AMQP<br/>propriedade correlation_id"]
    CO["Consumidor<br/>contextvar correlation_id"]
    NT["notifications.correlation_id"]
    LG["Todos os logs JSON<br/>campo correlation_id"]
    R["Resposta HTTP<br/>header X-Correlation-ID"]

    C -->|"C2"| N -->|"C8 proxy_set_header"| MW
    MW --> UC
    MW --> OB -->|"C16"| AM -->|"C17"| CO --> NT
    MW --> LG
    CO --> LG
    N --> LG
    MW --> R
    N -->|"add_header always"| R
```

Com o `X-Correlation-ID` devolvido ao cliente, é possível procurar nos logs de todos os containers as linhas do mesmo pedido, incluindo o processamento assíncrono da notificação.

### 9.2 Logs e erros estruturados

```mermaid
flowchart LR
    subgraph SVC["Serviços Python (cada réplica)"]
        L1["JsonLogFormatter<br/>timestamp, level, service,<br/>instance_id, correlation_id,<br/>message, data, exception"]
        EH["Handlers de erro<br/>ServiceError, validação 422,<br/>exceções 500"]
    end
    NG["Nginx<br/>access_log gateway_json<br/>error_log warn"]
    DE["Docker Engine<br/>(driver de logs json-file)"]
    OP["docker compose logs -f<br/>CI: logs --tail=80 em falha"]
    CL["Cliente"]

    L1 -->|"C21 stdout"| DE
    NG -->|"C21 stdout / stderr"| DE
    DE --> OP
    EH -->|"JSON error: code, message,<br/>correlation_id, service,<br/>instance_id, timestamp, details"| CL
    EH --> L1
```

---

## 10. Demonstrações e integração contínua

### 10.1 Como os scripts comunicam com o sistema

```mermaid
flowchart LR
    subgraph SC["scripts/ (Python, só biblioteca padrão)"]
        CM["_common.py<br/>api_request, register_and_login,<br/>rmq_publish, rmq_queue_messages"]
        SEED["seed_campus.py"]
        D1["demo_e2e.py"]
        D2["demo_concurrency.py"]
        D3["demo_fault_tolerance.py"]
        D4["demo_scalability.py"]
    end

    GW["Nginx :8080"]
    MG["RabbitMQ Management API<br/>127.0.0.1:15672"]
    DK["Docker Engine"]

    SEED --> CM
    D1 --> CM
    D2 --> CM
    D3 --> CM
    D4 --> CM
    CM -->|"C3 HTTP/JSON"| GW
    CM -->|"C4 publish e contagem de filas"| MG
    D3 -->|"C5 docker compose stop/start<br/>users-service e rabbitmq"| DK
```

| Script | Comunicações usadas | O que demonstra |
| :--- | :--- | :--- |
| `seed_campus.py` | C3 | 5 utilizadores (técnicos criados com o JWT da admin) e 6 incidentes em todos os estados |
| `demo_e2e.py` | C3 | Requisitos funcionais 1–11, RBAC, máquina de estados e 5 eventos ordenados por versão |
| `demo_concurrency.py` | C3, C4 | OCC (200 + 409 entre réplicas, ver 3.7) e idempotência (reenvio de `event_id`, ver 3.8) |
| `demo_fault_tolerance.py` | C3, C4, C5 | Cache de recurso e `503`, Outbox com broker em baixo, probes, *poison pill* na DLQ |
| `demo_scalability.py` | C3 | 16 criações em paralelo distribuídas pelas 2 réplicas REST e pelos 2 consumidores |

### 10.2 Demonstração de tolerância a falhas

```mermaid
sequenceDiagram
    autonumber
    participant S as demo_fault_tolerance.py
    participant DK as Docker Engine
    participant N as Nginx
    participant I as incidents-service ×2
    participant U as users-service
    participant MQ as RabbitMQ
    participant NS as notifications-service ×2

    Note over S,NS: Preparação
    S->>N: C3 2 criações com o utilizador A (aquece a cache das 2 réplicas)

    Note over S,NS: Cenário A, queda do users-service
    S->>DK: C5 docker compose stop users-service
    S->>N: C3 POST /api/incidents (utilizador A)
    N->>I: C8
    I-xU: C10 3 tentativas falham
    I-->>S: 201 + X-Degraded-Mode true (cache)
    S->>N: C3 POST /api/incidents (utilizador B, fora da cache)
    I-->>S: 503 USERS_SERVICE_UNAVAILABLE
    S->>DK: C5 docker compose start users-service

    Note over S,NS: Cenário B, queda do RabbitMQ
    S->>DK: C5 docker compose stop rabbitmq
    S->>N: GET /api/notifications/health/live e /health/ready
    NS-->>S: live 200, ready 503
    S->>N: C3 POST /api/incidents
    I-->>S: 201 (evento fica PENDING no Outbox)
    S->>DK: C5 docker compose start rabbitmq
    I->>MQ: C16 relay publica o evento pendente
    MQ->>NS: C17 entrega
    S->>N: GET /api/notifications?incident_id
    NS-->>S: notificação presente

    Note over S,NS: Cenário C, poison pill
    S->>MQ: C4 publish JSON inválido em campus.incidents
    MQ->>NS: C17 entrega
    NS->>MQ: C18 nack requeue=false
    S->>MQ: C4 GET contagem de notifications.dlq
    MQ-->>S: mais 1 mensagem na DLQ
```

### 10.3 Demonstração de escalabilidade

```mermaid
sequenceDiagram
    participant S as demo_scalability.py (6 threads)
    participant N as Nginx
    participant I1 as incidents-service-1
    participant I2 as incidents-service-2
    participant MQ as RabbitMQ
    participant N1 as notifications-service-1
    participant N2 as notifications-service-2

    par 16 POST /api/incidents em paralelo
        S->>N: C3 pedidos ímpares
        N->>I1: C8 Round-Robin
    and
        S->>N: C3 pedidos pares
        N->>I2: C8 Round-Robin
    end
    Note over S: conta X-Instance-Id, observado 8 e 8
    I1->>MQ: C16 eventos incident.created
    I2->>MQ: C16 eventos incident.created
    par Competing Consumers
        MQ->>N1: C17 metade das mensagens
    and
        MQ->>N2: C17 outra metade
    end
    S->>N: C3 GET /api/notifications e /stats
    Note over S: conta processed_by_instance, observado 8 e 8
```

### 10.4 Pipeline de CI (GitHub Actions)

```mermaid
flowchart TB
    PUSH["push em main, master ou develop<br/>ou pull request"] --> J1

    subgraph J1["Job unit-tests (ubuntu-latest)"]
        A1["checkout"] --> A2["Python 3.12 + cache pip"] --> A3["pip install -r requirements-dev.txt"]
        A3 --> A4["py_compile de todos os ficheiros .py"] --> A5["pytest (31 testes)"]
    end

    J1 -->|"needs: unit-tests"| J2

    subgraph J2["Job integration-tests (ubuntu-latest)"]
        B1["checkout"] --> B2["docker compose config --quiet"] --> B3["docker compose up -d --build"]
        B3 --> B4["espera até 90 s por /health e 3× /health/ready (C3)"]
        B4 --> B5["demo_e2e.py"] --> B6["demo_concurrency.py"] --> B7["demo_fault_tolerance.py"] --> B8["demo_scalability.py"]
        B8 --> B9["docker compose down -v (sempre)"]
        B4 -.->|"se falhar"| BL["docker compose logs --tail=80 (C21)"]
        B5 -.->|"se falhar"| BL
        B8 -.->|"se falhar"| BL
        BL -.-> B9
    end
```

---

## 11. Anexo — superfície REST de cada serviço

Caminhos externos (via gateway). Internamente, o prefixo `/api/<serviço>` é removido pelo Nginx.

| Serviço | Método e caminho | Autorização | Comunicações adicionais |
| :--- | :--- | :--- | :--- |
| users | `GET /api/users/.well-known/jwks.json` | Pública | Também usado internamente por C11/C12 |
| users | `POST /api/users/login` | Pública (rate limit) | C13 |
| users | `POST /api/users` | Pública para `CAMPUS_USER`; JWT `ADMIN` para `TECHNICIAN`/`ADMIN` | C13 |
| users | `GET /api/users` | JWT `ADMIN` | C13 |
| users | `GET /api/users/me` | JWT | C13 |
| users | `GET /api/users/{user_id}` | JWT (próprio ou `ADMIN`) ou `X-Internal-Service-Key` | C13; destino de C10 |
| incidents | `POST /api/incidents` | JWT (qualquer papel) | C10, C14, depois C16 |
| incidents | `GET /api/incidents`, `GET /api/incidents/{id}` | JWT (`CAMPUS_USER` só vê os seus) | C14 |
| incidents | `POST /api/incidents/{id}/assign` | JWT `ADMIN`/`TECHNICIAN` + `If-Match` | C10 (×2), C14, depois C16 |
| incidents | `PATCH /api/incidents/{id}/status` | JWT `ADMIN`/`TECHNICIAN` + `If-Match` | C10, C14, depois C16 |
| incidents | `POST /api/incidents/{id}/close` | JWT `ADMIN`/`TECHNICIAN` + `If-Match` | C10, C14, depois C16 |
| notifications | `GET /api/notifications`, `GET /api/notifications/{id}` | JWT (`CAMPUS_USER` só vê as dos seus incidentes) | C15 |
| notifications | `GET /api/notifications/stats` | JWT `ADMIN`/`TECHNICIAN` | C15 |
| todos | `GET /api/<serviço>/health/live`, `/health/ready`, `/health` | Pública | `ready` verifica a BD (C13/C14/C15) e, conforme o serviço, o broker |
