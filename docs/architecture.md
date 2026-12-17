# Documento Técnico de Arquitetura (Base para o Relatório)

Este documento reúne a fundamentação técnica, as decisões arquiteturais (ADRs), os diagramas, o mapeamento de requisitos, a análise crítica de limitações/evolução para produção e o modelo de declaração de utilização de IA para apoio à redação do relatório final de **Sistemas Distribuídos (ESTGA / UA — 2026/2027)**.

---

## 1. Mapeamento de Requisitos do Enunciado

### 1.1 Requisitos Funcionais (Secção 4.1)

| # | Requisito | Implementação |
| :-: | :--- | :--- |
| 1 | Criar utilizador do campus | `POST /api/users` (`users-service`, password PBKDF2-HMAC-SHA256, registo público restrito a `CAMPUS_USER`; `TECHNICIAN`/`ADMIN` protegidos por JWT de Admin + bootstrap idempotente `amina@estga.pt`) + login `POST /api/users/login` (**JWT RS256**) + `GET /api/users/.well-known/jwks.json` |
| 2 | Listar utilizadores registados | `GET /api/users` (exclusivo `ADMIN`, paginado `limit`/`offset`, filtro `?role=...`) + `GET /api/users/me` |
| 3 | Criar registo de incidente | `POST /api/incidents` (`Authorization: Bearer <JWT>`, estado `OPEN`, `version=1`) |
| 4 | Listar incidentes existentes | `GET /api/incidents` (paginado, filtros: `status`, `priority`, `category`, `assigned_technician_id`, `reporter_id`) |
| 5 | Consultar detalhes de um incidente | `GET /api/incidents/{id}` (retorna `ETag` e `X-Instance-Id`) |
| 6 | Atribuir incidente a um técnico | `POST /api/incidents/{id}/assign` (valida JWT, papel `ADMIN`/`TECHNICIAN`, alvo `TECHNICIAN` + OCC) |
| 7 | Atualizar estado de um incidente | `PATCH /api/incidents/{id}/status` (valida máquina de estados + OCC) |
| 8 | Encerrar um incidente | `POST /api/incidents/{id}/close` (estado terminal `CLOSED` + OCC) |
| 9 | Gerar evento assíncrono em cada ação | `outbox_events` → RabbitMQ `campus.incidents` (`incident.created`, `incident.assigned`, `incident.status_updated`, `incident.closed`) |
| 10 | Processar eventos no Serviço de Notificações | 2× `notifications-service` em *Competing Consumers* (`notifications.events.queue`) |
| 11 | Armazenar e disponibilizar histórico | Persistência em `notifications-db` + `GET /api/notifications` (paginado), `GET /api/notifications/{id}`, `GET /api/notifications/stats` + logs JSON |

### 1.2 Requisitos Técnicos (Secção 4.2)

| Pilar | Solução Adotada | Justificação |
| :--- | :--- | :--- |
| **≥ 3 serviços independentes** | `users-service`, `incidents-service` (×2), `notifications-service` (×2) + `api-gateway` | Responsabilidades separadas por contexto delimitado (*Bounded Context*); cada serviço tem o seu ciclo de vida independente. |
| **Comunicação REST documentada** | FastAPI + OpenAPI 3 / Swagger UI em todos os 3 serviços | Validação estrita via Pydantic, segurança Bearer integrada no Swagger UI e documentação viva em `/api/*/docs`. |
| **Mensageria assíncrona** | RabbitMQ (Topic Exchange `campus.incidents`, Retry Queue TTL, DLX/DLQ) | Adequado a filas de trabalho, roteamento por tópico, ACK manual, DLQ nativa e inspeção visual na UI `:15672`. |
| **Armazenamento persistente** | 3 instâncias PostgreSQL 16 (*Database-per-Service*) | Isolamento físico/lógico total; suporta concorrência multi-réplica, `UNIQUE` para idempotência e `FOR UPDATE SKIP LOCKED` para o Outbox. |
| **Coordenação** | OCC (`version`/`ETag`/`If-Match`) + Idempotência (`UNIQUE event_id`) | Evita *lost updates* sem locks globais e protege contra duplicações *at-least-once*. |
| **Tolerância a falhas** | Timeout + Retry/Backoff + Cache TTL fallback + Transactional Outbox (+ *pruning*) + Retry Queue/DLQ + Probes `/health/live` & `/health/ready` | Protege chamadas REST inter-serviços, indisponibilidade do broker, mensagens envenenadas e evita *restart loops*. |
| **Escalabilidade** | Nginx Load Balancer (2× `incidents-service`) + *Competing Consumers* (2× `notifications-service`) | Demonstra escala horizontal tanto na camada síncrona (HTTP) como na assíncrona (AMQP). |
| **Qualidade, Segurança & UX** | Suíte unitária `pytest` (31 testes) + CI real em `.github/workflows/ci.yml` (sobe Docker Compose e corre as 4 demos) + `seed_campus.py` + Frontend **Campus Sentinel** | RBAC no servidor em todos os `GET` e mutações, `X-Internal-Service-Key` inter-serviços, proteção anti-escalada, RabbitMQ restrito a `127.0.0.1` e TTL de cache reduzido para `60s`. |

---

## 2. Diagrama de Arquitetura e Fluxos

### 2.1 Topologia de Componentes

```mermaid
flowchart LR
    Client["Cliente / Swagger / Scripts"] -->|"HTTP :8080 (JWT)"| GW["Nginx API Gateway & Load Balancer"]

    GW -->|/api/users| US["Users Service"]
    GW -->|/api/incidents| IS1["Incidents Service #1"]
    GW -->|/api/incidents| IS2["Incidents Service #2"]
    GW -->|/api/notifications| NS1["Notifications Service #1"]
    GW -->|/api/notifications| NS2["Notifications Service #2"]

    US --> UDB[("PostgreSQL: users-db")]
    IS1 --> IDB[("PostgreSQL: incidents-db")]
    IS2 --> IDB
    NS1 --> NDB[("PostgreSQL: notifications-db")]
    NS2 --> NDB

    IS1 -.->|"REST + Retry + Cache TTL"| US
    IS2 -.->|"REST + Retry + Cache TTL"| US

    IS1 -->|"Outbox Relay"| RMQ["RabbitMQ (:15672)"]
    IS2 -->|"Outbox Relay"| RMQ

    RMQ -->|"Competing Consumers (prefetch=1)"| NS1
    RMQ -->|"Competing Consumers (prefetch=1)"| NS2
```

### 2.2 Topologia de Filas RabbitMQ (Retry + DLQ)

```mermaid
flowchart LR
    EX["Exchange: campus.incidents (topic)"] -->|"incident.#"| Q["Queue: notifications.events.queue"]
    Q -->|"Consumer OK -> manual ACK"| DB[("notifications-db")]
    Q -->|"Erro transitório (retries < 3)"| RQ["Queue: notifications.retry.queue (TTL 5s)"]
    RQ -->|"TTL expirado -> default exchange"| Q
    Q -->|"Poison pill / retries >= 3 -> nack(requeue=false)"| DLX["Exchange: campus.incidents.dlx (direct)"]
    DLX -->|"routing_key: dead"| DLQ["Queue: notifications.dlq"]
```

---

## 3. Justificação das Decisões Técnicas (Resumo para Defesa Oral)

1. **Porquê RabbitMQ em vez de Kafka ou Redis Streams?**
   O domínio requer entrega fiável de eventos de estado para consumidores paralelos, com confirmação individual (`manual ACK`), fila de retry com atraso e isolamento de falhas (`DLQ`). O RabbitMQ fornece estas primitivas nativamente com baixo custo operacional e consola visual (`:15672`). O Kafka seria preferível em *event streaming* de altíssimo débito com retenção longa e *replay* histórico.

2. **Porquê 3 instâncias PostgreSQL em vez de SQLite ou BD partilhada?**
   Uma BD partilhada cria acoplamento rígido de esquema entre serviços. O SQLite não suporta escritas concorrentes seguras entre múltiplos containers (`incidents-service-{1,2}` e `notifications-service-{1,2}`). O PostgreSQL assegura isolamento por serviço, transações ACID (essenciais ao *Transactional Outbox*), `UNIQUE` atómico e `FOR UPDATE SKIP LOCKED`.

3. **Porquê separar `/health/live` e `/health/ready`?**
   - **Liveness (`/health/live`)** indica se o processo está saudável (evitando que o orquestrador reinicie containers em cascata quando o RabbitMQ cai).
   - **Readiness (`/health/ready`)** reflete capacidade operacional real: no `notifications-service`, devolve `503` se a BD **ou** o consumidor RabbitMQ caírem; no `incidents-service`, devolve `503` se a BD cair, mas mantém `200` com `status="degraded"` se apenas o RabbitMQ cair, porque o padrão *Transactional Outbox* permite continuar a registar incidentes sem perda de eventos.

4. **Como funciona a autenticação JWT RS256/JWKS, o rate limiting e o controlo de papéis?**
   O `users-service` gera e persiste uma chave privada **RSA-2048** no volume exclusivo `users_keys`, assina os tokens em `POST /api/users/login` com **RS256** (protegido por *rate limiting* no Nginx contra *brute-force*) e publica apenas a chave pública em `GET /api/users/.well-known/jwks.json` (RFC 7517). `incidents-service` e `notifications-service` validam os tokens apenas com a chave pública em cache — mesmo durante quedas do `users-service`. O registo público (`POST /api/users` sem token) aceita apenas `CAMPUS_USER`; `GET /api/users` é exclusivo de `ADMIN`; e `GET /api/incidents` / `GET /api/notifications` aplicam filtragem SQL por papel no servidor.

5. **Como é evitado o crescimento ilimitado de dados no Outbox e nas consultas?**
   O `outbox_relay.py` executa *pruning* periódico de registos `PUBLISHED` mais antigos que `OUTBOX_RETENTION_HOURS`, e todos os endpoints de listagem suportam paginação explícita (`limit`, `offset`, `total`).

---

## 4. Resultados Experimentais Obtidos (Evidências Reais)

| Verificação | Resultado Real Observado |
| :--- | :--- |
| **Testes Unitários (`pytest`)** | **31/31 PASS** (JWT assimétrico RS256 + JWKS + bloqueio de ataque HS256, PBKDF2, proteção anti-escalada e `X-Internal-Service-Key`, máquina de estados, OCC/`If-Match`, `UsersClient` retries+fallback, contratos de eventos e *poison pills*). |
| **Demo E2E (`scripts/demo_e2e.py`)** | Probes `/health/live` e `/health/ready` `200`; JWKS RS256 validado; auto-registo `ADMIN` bloqueado (`403`); `GET /users`, `GET /incidents`, `GET /notifications` e `POST /incidents` sem token rejeitados (`401`); `GET /users` restrito a `ADMIN` (`403` para `CAMPUS_USER` e `TECHNICIAN`, `/me=200`); isolamento de incidentes/notificações (`403` em incidente alheio, 0 notificações alheias, `403` em `/stats`); ciclo completo (`OPEN → ASSIGNED → IN_PROGRESS → RESOLVED → CLOSED`) com 5 eventos ordenados (`v1..v5`). |
| **Demo Coordenação (`scripts/demo_concurrency.py`)** | 2 atribuições simultâneas em `v=1` tratadas por réplicas distintas (`incidents-service-2` venceu `200`, `incidents-service-1` devolveu `409 VERSION_CONFLICT`); reenvio manual de `event_id` duplicado ignorado de forma idempotente. |
| **Demo Tolerância a Falhas (`scripts/demo_fault_tolerance.py`)** | Queda do `users-service`: fallback Cache TTL ativo (`201` + `X-Degraded-Mode: true`) vs. utilizador fora da cache (`503` após retries em 5,25s). Queda do `rabbitmq`: `/api/notifications/health/live=200` e `/health/ready=503`, incidente aceite via *Transactional Outbox* e entregue automaticamente após recuperação. *Poison pill* isolada em `notifications.dlq`. |
| **Demo Escalabilidade (`scripts/demo_scalability.py`)** | 16 criações concorrentes: Nginx distribuiu **8/8** entre `incidents-service-1` e `2`; *Competing Consumers* no RabbitMQ distribuiu **8/8** entre `notifications-service-1` e `2`. |

---

## 5. Limitações Conhecidas e Evolução para Produção

Esta arquitetura demonstra solidamente escalabilidade horizontal na camada de aplicação, coordenação e tolerância a falhas, mas apresenta limitações deliberadas face a um ambiente produtivo de missão crítica:

| Área | Limitação Atual (Âmbito Académico) | Evolução Recomendada para Produção |
| :--- | :--- | :--- |
| **Alta Disponibilidade de Infraestrutura (SPOFs)** | 1× Nginx Gateway, 1× RabbitMQ e 1× PostgreSQL por serviço (sem replicação de infraestrutura). | **RabbitMQ Cluster** (≥ 3 nós com *Quorum Queues*); **PostgreSQL Primary-Replica** com failover automático (ex.: Patroni); múltiplos Gateways atrás de um Load Balancer L4 / DNS failover. |
| **Gestão de Segredos, TLS & Sessões** | Credenciais default em `.env.example`, HTTP local sem TLS e tokens stateless sem *refresh token* / revogação. | Injeção de segredos via **HashiCorp Vault / Docker Secrets**, terminação **TLS/HTTPS** no Gateway, **rotação periódica de chaves RSA no JWKS**, *refresh tokens* com revogação e cookies `HttpOnly; Secure; SameSite=Lax`. |
| **Cache de Fallback Local** | Cache TTL em memória (`60s`) por réplica de `incidents-service`; janela máxima de 60s de papel obsoleto caso uma revogação ocorra imediatamente antes de o `users-service` cair. | **Redis** em modo HA para cache partilhada + invalidação orientada a eventos (`user.role_updated` via RabbitMQ). |
| **Observabilidade Avançada** | Logs JSON estruturados, `X-Correlation-ID` e `/api/notifications/stats`, sem métricas temporais nem dashboards. | Instrumentação **OpenTelemetry** (traces distribuídos em Jaeger/Tempo) + métricas **Prometheus** (`/metrics`) e dashboards/alertas em **Grafana**. |
| **Retenção do Histórico de Notificações** | Persistência contínua na `notifications-db` (com paginação na consulta). | Política de arquivamento/particionamento temporal (*table partitioning* no PostgreSQL por mês) e exportação para *cold storage*. |

---

## 6. Modelo de Declaração de Utilização de IA (Secção 5.3 do Enunciado)

> *Adapte e complete este bloco no relatório final de acordo com a participação efetiva do grupo.*

- **Ferramenta utilizada:** Antigravity (assistente de IA); Claude Code (Anthropic) na revisão final do projeto face ao enunciado, na correção da documentação (`README.md`, `docs/architecture.md`) e na elaboração do relatório de diagramas de comunicação (`docs/relatorio-comunicacao.md`).
- **Tipo de apoio obtido:** Discussão de alternativas arquiteturais (ADRs), estruturação dos serviços FastAPI, implementação de autenticação JWT, configuração de Docker Compose/Nginx/RabbitMQ, criação de testes automatizados (`pytest`), scripts de demonstração e revisão da documentação técnica.
- **Validação e autoria do grupo:** Todas as decisões técnicas (divisão de serviços, escolha de RabbitMQ, *Database-per-Service*, OCC, *Transactional Outbox*, probes *liveness/readiness*, fallback por cache e análise crítica de limitações) foram selecionadas, revistas, testadas e compreendidas pelos elementos do grupo, que assumem total responsabilidade técnica pelo trabalho entregue e pela sua defesa oral.
