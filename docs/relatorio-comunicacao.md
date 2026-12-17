# Relatório de Arquitetura e Comunicação

**Sistema de Notificação de Incidentes e Envio de Intervenções de Manutenção**
Sistemas Distribuídos — ESTGA / Universidade de Aveiro — 2026/2027
**Autores:** Nicolas Uchimura (122888) · Pedro Peyroteo (114868)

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

### 1.0 Apresentação: porquê, comunicações e escolhas

**Porque existe este sistema.** O enunciado pede um *Sistema de Notificação de Incidentes* em que os utilizadores do campus registam avarias, as equipas de manutenção as gerem e **cada mudança de estado gera automaticamente uma notificação**. O sistema tem de ser **distribuído**: vários serviços independentes que comunicam por **REST** e por **mensagens assíncronas**, com persistência, coordenação, tolerância a falhas e escalabilidade. Este capítulo mostra a arquitetura inteira de uma vez; os capítulos seguintes abrem cada peça.

```mermaid
flowchart LR
    P1["Uma aplicação única falha toda de uma vez<br/>e não pode crescer por partes"]:::dead -->|"escolha"| E1["<b>3 microsserviços</b><br/>users, incidents, notifications<br/>cada um com uma só responsabilidade"]:::ex -->|"resultado"| R1["Cada serviço arranca, falha<br/>e escala sozinho"]:::q
    P2["O cliente teria de conhecer o endereço<br/>de cada serviço e de cada réplica"]:::dead -->|"escolha"| E2["<b>Gateway Nginx</b> na porta 8080<br/><i>C1, C2, C3 e C7 a C9</i>"]:::ex -->|"resultado"| R2["Um só endereço;<br/>as réplicas ficam invisíveis para o cliente"]:::q
    P3["Enviar a notificação dentro do pedido<br/>torna-o lento e frágil"]:::dead -->|"escolha"| E3["<b>Eventos assíncronos</b> pelo RabbitMQ<br/><i>C16 a C18</i>"]:::ex -->|"resultado"| R3["O incidente é gravado mesmo<br/>com as notificações em baixo"]:::q
    P4["Uma base partilhada liga os serviços<br/>uns aos outros"]:::dead -->|"escolha"| E4["<b>Uma base PostgreSQL por serviço</b><br/><i>C13 a C15</i>"]:::ex -->|"resultado"| R4["Cada serviço é dono dos seus dados"]:::q
    P5["Um só servidor por serviço<br/>é um ponto único de falha"]:::dead -->|"escolha"| E5["<b>2 réplicas</b> de incidents e de notifications"]:::ex -->|"resultado"| R5["Mais capacidade e o sistema continua<br/>a funcionar se uma réplica cair"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.**

| Requisito (secção 4.2 do enunciado) | Como é cumprido |
|---|---|
| 1. Pelo menos três serviços distribuídos | `users-service`, `incidents-service` e `notifications-service`, cada um no seu contentor |
| 2. Comunicação REST documentada | Os três serviços expõem APIs REST (FastAPI), com documentação OpenAPI/Swagger gerada automaticamente |
| 3. Comunicação assíncrona com broker | O `incidents-service` publica eventos no RabbitMQ; o `notifications-service` consome-os |
| 4. Armazenamento persistente | Três bases PostgreSQL, uma por serviço, em volumes Docker |
| 5. Coordenação | Controlo de versões dos incidentes (OCC), deteção de eventos duplicados e ordenação por versão |
| 6. Tolerância a falhas (mínimo 2 mecanismos) | Timeouts, retries com *backoff*, cache de recurso, Outbox, retry de mensagens, DLQ, health checks, *failover* no Nginx |
| 7. Escalabilidade | 2 réplicas REST atrás de um balanceador e 2 consumidores a competir pela mesma fila |

**As famílias de comunicação.** Os 21 canais do catálogo (secção 1.2) dividem-se em seis grupos:

| Grupo | Canais | Protocolo | Para quê |
|---|---|---|---|
| Cliente → gateway | C1, C2, C3 | HTTP | Carregar o frontend e chamar a API |
| Gateway → serviços | C7, C8, C9 | HTTP | Encaminhar cada pedido para o serviço e réplica certos |
| Serviço → serviço (síncrono) | C10, C11, C12 | HTTP/REST | Confirmar dados de utilizadores e obter a chave pública dos tokens |
| Serviço → base de dados | C13, C14, C15 | PostgreSQL | Guardar e ler o estado de cada serviço |
| Assíncrono (mensagens) | C16, C17, C18 | AMQP | Levar os eventos dos incidentes até às notificações |
| Infraestrutura e operação | C4, C5, C6, C19, C20, C21 | DNS, HTTP, CLI, stdout | Resolver nomes, verificar saúde, ler logs e simular falhas |

**Porque se escolheu esta tecnologia.**

| Decisão | Alternativas consideradas | Porque esta |
|---|---|---|
| Python 3.12 + FastAPI | Flask, Spring Boot, Node.js/Express | Suporte assíncrono nativo: a base (`asyncpg`), o broker (`aio-pika`) e os pedidos HTTP (`httpx`) correm no mesmo *event loop*. Validação automática com Pydantic e documentação Swagger sem trabalho extra |
| Divisão em 3 serviços | 2 serviços, ou um serviço por entidade | Segue as fronteiras naturais dos dados (quem é o utilizador, o que aconteceu, quem foi avisado) e os exemplos do enunciado |
| RabbitMQ | Kafka, Redis Streams, ActiveMQ | Explicado no capítulo 5: filas com ACK, retry e DLQ nativos, leve para correr em Docker |
| PostgreSQL | MongoDB, SQLite, ficheiros | Transações ACID, necessárias para o Outbox e para o controlo de versões (capítulos 3 e 6) |
| Docker Compose | Kubernetes, instalação manual | Explicado no capítulo 2: um comando arranca tudo, igual em qualquer máquina e no CI |

**O que acontece quando uma peça falha.**

| Peça em baixo | O que continua a funcionar | Mecanismo |
|---|---|---|
| Uma réplica do `incidents-service` | Todos os pedidos, pela outra réplica | *Failover* no Nginx (capítulo 7) |
| `users-service` | Validação de tokens; ações de incidentes durante 60 s | Cache da chave pública (JWKS) e cache de recurso do utilizador (capítulo 4) |
| RabbitMQ | Criar e alterar incidentes | Os eventos ficam guardados no Outbox e são publicados depois (capítulo 6) |
| As duas réplicas de notificações | Tudo o resto; os eventos esperam na fila | Fila persistente no RabbitMQ (capítulo 5) |

**Onde está no código.** `docker-compose.yml` (toda a topologia), `services/` (os três serviços), `shared/` (autenticação, logs e erros comuns), `gateway/nginx.conf` e `frontend/`.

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

### 2.0 Apresentação: porquê, comunicações e escolhas

**Porque existe esta camada.** O sistema tem 10 contentores: 3 serviços (5 processos, contando as réplicas), 3 bases de dados, 1 broker e 1 gateway. Sem uma ferramenta de orquestração, cada pessoa teria de instalar três PostgreSQL, um RabbitMQ e um Nginx com as versões e portas certas, e arrancá-los pela ordem certa. O Docker resolve isso: **a infraestrutura inteira fica descrita num ficheiro** e arranca com `docker compose up`.

```mermaid
flowchart LR
    P1["Instalar e configurar tudo à mão<br/>dá resultados diferentes em cada máquina"]:::dead -->|"escolha"| E1["<b>Docker Compose</b><br/>um ficheiro descreve os 10 contentores"]:::ex -->|"resultado"| R1["Um comando arranca tudo,<br/>igual no portátil, na defesa e no CI"]:::q
    P2["Os serviços precisam de se encontrar,<br/>mas os IPs mudam a cada arranque"]:::dead -->|"escolha"| E2["<b>Rede campus-net e DNS do Docker</b><br/><i>C6</i>"]:::ex -->|"resultado"| R2["Cada serviço chega aos outros pelo nome,<br/>por exemplo rabbitmq ou users-db"]:::q
    P3["Um serviço que arranca antes da sua base<br/>falha logo"]:::dead -->|"escolha"| E3["<b>Health checks + depends_on</b><br/><i>C19</i>"]:::ex -->|"resultado"| R3["Cada contentor só arranca quando<br/>aquilo de que depende está pronto"]:::q
    P4["Recriar um contentor apagaria os dados"]:::dead -->|"escolha"| E4["<b>5 volumes nomeados</b><br/>3 bases, broker e chaves RSA"]:::ex -->|"resultado"| R4["Os dados sobrevivem a reinícios<br/>e a reconstruções"]:::q
    P5["Um processo que bloqueia ou morre<br/>fica parado"]:::dead -->|"escolha"| E5["<b>restart: unless-stopped</b><br/>nos serviços e no gateway"]:::ex -->|"resultado"| R5["O Docker reinicia-o sozinho"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** A secção 6 do enunciado exige como entregáveis os ficheiros de configuração (`docker-compose.yml`) e a ordem de arranque. O requisito 4.2.1 exige que cada serviço possa correr de forma independente: cada um tem o seu contentor, a sua imagem e o seu *health check*. O requisito 4.2.7 (escalabilidade) é cumprido aqui ao declarar duas réplicas de `incidents-service` e de `notifications-service`.

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C6 | Contentores → DNS interno do Docker (`127.0.0.11`) | Traduzir nomes de serviço em IPs |
| C19 | Docker Engine → cada contentor | Correr o *health check* (`pg_isready`, `rabbitmq-diagnostics ping`, `/health/...`) |
| C21 | Cada contentor → Docker Engine | Enviar os logs (stdout/stderr) |
| C5 | Scripts de demonstração → Docker Engine | Parar e arrancar contentores para simular falhas |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| Docker Compose | Kubernetes; correr tudo diretamente no Windows | O Kubernetes é pensado para vários servidores e seria demasiado pesado para uma máquina e uma defesa. Sem contentores, cada máquina teria versões diferentes |
| Réplicas declaradas uma a uma (`incidents-service-1` e `-2`) | `docker compose up --scale` | Cada réplica tem um nome e um `INSTANCE_ID` fixos. Isso permite vê-la nos logs, nas respostas (`X-Instance-Id`) e no `upstream` do Nginx |
| Bases sem portas publicadas | Publicar a 5432 de cada base | Só os serviços lhes devem aceder. Menos portas abertas significa menos superfície de ataque (ver 3.11 para as consultar) |
| Imagens `alpine` e `python:3.12-slim` | Imagens completas | São mais pequenas e arrancam mais depressa |

**O que acontece quando algo falha.** Um contentor que morre é reiniciado pelo Docker (`restart: unless-stopped`). Enquanto o *health check* falha, os contentores que dependem dele não arrancam. Os dados ficam nos volumes. Só `docker compose down -v` os apaga.

**Onde está no código.** `docker-compose.yml` e os `Dockerfile` em `services/*/`.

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

### 2.7 Réplicas: porquê existem e quem faz o quê

O enunciado pede **escalabilidade** (aguentar mais pedidos acrescentando instâncias) e **tolerância a falhas** (o sistema continua a responder quando uma instância cai). Uma réplica é **outro contentor criado a partir da mesma imagem**, com o mesmo código, mas com um `INSTANCE_ID` diferente. No `docker-compose.yml` as réplicas estão declaradas à mão como serviços distintos (`incidents-service-1`, `incidents-service-2`, …) em vez de `deploy.replicas`: assim cada réplica tem um **nome DNS fixo** que o Nginx pode listar no seu `upstream`.

```mermaid
flowchart TB
    GW["Nginx (api-gateway)<br/>reparte os pedidos HTTP"]

    subgraph INC["incidents-service: 2 réplicas, mesma imagem"]
        I1["incidents-service-1<br/>INSTANCE_ID=incidents-service-1<br/>API REST + Outbox Relay"]
        I2["incidents-service-2<br/>INSTANCE_ID=incidents-service-2<br/>API REST + Outbox Relay"]
    end
    subgraph NOT["notifications-service: 2 réplicas, mesma imagem"]
        N1["notifications-service-1<br/>API REST + consumidor AMQP"]
        N2["notifications-service-2<br/>API REST + consumidor AMQP"]
    end
    U["users-service<br/>1 instância<br/>única dona da chave privada RSA"]

    GW -->|"Round-Robin"| I1
    GW -->|"Round-Robin"| I2
    GW -->|"Round-Robin"| N1
    GW -->|"Round-Robin"| N2
    GW -->|"único servidor"| U

    I1 --> IDB[("incidents-db<br/>partilhada pelas 2 réplicas")]
    I2 --> IDB
    I1 -->|"publica eventos"| MQ[["RabbitMQ<br/>notifications.events.queue"]]
    I2 -->|"publica eventos"| MQ
    MQ -->|"mensagem 1, 3, 5 ..."| N1
    MQ -->|"mensagem 2, 4, 6 ..."| N2
    N1 --> NDB[("notifications-db<br/>partilhada pelas 2 réplicas")]
    N2 --> NDB
    U --> UDB[("users-db")]
```

**Como ler o diagrama.** As duas réplicas de cada serviço são **iguais e intermutáveis**: nenhuma é "principal". O trabalho chega-lhes por dois caminhos diferentes:

1. **Pedidos HTTP** chegam pelo Nginx, que alterna entre as réplicas (Round-Robin). Um `GET /api/incidents` pode ser respondido pela réplica 1 e o seguinte pela réplica 2. O campo `instance_id` das respostas de erro e o cabeçalho `X-Instance-Id` mostram qual delas respondeu.
2. **Mensagens AMQP** chegam pelo RabbitMQ, que entrega cada mensagem da fila a **uma só** réplica de notificações (padrão *Competing Consumers*, secção 5.5).

**Porque é que isto funciona: as réplicas não guardam estado próprio.** Tudo o que importa (incidentes, eventos, notificações) vive na base de dados partilhada. Em memória ficam apenas caches (chaves JWKS, utilizadores validados), que podem ser perdidas sem prejuízo. Por isso **qualquer réplica pode responder a qualquer pedido**, e se uma morrer a outra continua com exatamente os mesmos dados.

**Porque é que o `users-service` tem só uma instância.** É ele que guarda a chave privada RSA no volume `users_keys`. A tolerância à sua falha é obtida de outra forma: os outros serviços guardam em cache a chave pública (JWKS, secção 4.4) e os utilizadores já validados (cache TTL, secção 4.5), por isso continuam a funcionar em modo degradado enquanto ele estiver em baixo.

| Componente | Réplicas | Como o trabalho é repartido | Onde fica o estado |
|---|---|---|---|
| `incidents-service` | 2 | Nginx Round-Robin (HTTP) + os dois Outbox Relays dividem os eventos pendentes | `incidents-db` (partilhada) |
| `notifications-service` | 2 | Nginx Round-Robin (HTTP) + RabbitMQ entrega cada mensagem a uma só réplica | `notifications-db` (partilhada) |
| `users-service` | 1 | Recebe todos os pedidos de `/api/users` | `users-db` + volume `users_keys` |
| PostgreSQL, RabbitMQ, Nginx | 1 cada | Não replicados nesta versão | Volumes Docker |

Ter duas cópias do mesmo serviço a mexer nos mesmos dados cria problemas que não existem com uma só. O diagrama seguinte mostra cada problema e o mecanismo que o resolve.

```mermaid
flowchart LR
    P1["As 2 réplicas arrancam ao mesmo tempo<br/>e tentam criar as mesmas tabelas"] --> S1["Advisory lock do PostgreSQL<br/>pg_advisory_xact_lock<br/>secção 3.6"]
    P2["2 pedidos alteram o mesmo incidente<br/>em réplicas diferentes"] --> S2["Concorrência otimista<br/>coluna version + If-Match<br/>secção 3.7"]
    P3["Os 2 Outbox Relays veem<br/>os mesmos eventos PENDING"] --> S3["FOR UPDATE SKIP LOCKED<br/>cada linha é tratada por um só relay<br/>secção 6.3"]
    P4["A mesma mensagem é entregue<br/>a mais do que uma réplica"] --> S4["UNIQUE(event_id) na notifications-db<br/>o segundo INSERT falha e é ignorado<br/>secção 3.8"]
    P5["Uma réplica morre a meio"] --> S5["Nginx: max_fails + proxy_next_upstream (7.2)<br/>RabbitMQ: mensagem sem ACK é reentregue (5.9)"]
    P6["Saber que réplica fez o quê"] --> S6["X-Instance-Id, instance_id nos erros,<br/>processed_by_instance, producer_instance"]
```

Cada linha do diagrama é uma decisão de projeto que só faz sentido **porque há réplicas**. Numa defesa oral, este é o resumo de "como coordenam as réplicas sem um coordenador central": **a base de dados e o broker fazem a arbitragem** (locks, versões, restrições `UNIQUE` e entrega exclusiva de mensagens), e o Nginx esconde as falhas do cliente.

---

## 3. Bases de dados

Cada serviço tem a sua base PostgreSQL 16 (*Database-per-Service*). Nenhum serviço acede à base de outro: os dados de outros serviços são obtidos por REST (C10) ou chegam em eventos (C16/C17).

### 3.0 Apresentação: porquê, comunicações e escolhas

**Porque existem três bases de dados.** Cada serviço guarda o seu próprio estado: o `users-service` guarda as contas, o `incidents-service` os incidentes e os eventos por publicar, e o `notifications-service` o histórico de notificações. Se partilhassem uma só base, uma alteração no esquema de um serviço podia avariar outro. Por isso o projeto segue o padrão **Database-per-Service**: cada serviço tem a sua base e **nenhum serviço lê a base de outro**.

```mermaid
flowchart LR
    P1["Uma base partilhada liga os serviços:<br/>mudar uma tabela pode avariar outro serviço"]:::dead -->|"escolha"| E1["<b>Database-per-Service</b><br/>3 PostgreSQL 16<br/><i>C13, C14, C15</i>"]:::ex -->|"resultado"| R1["Cada serviço evolui<br/>e falha sozinho"]:::q
    P2["Precisar dos dados de outro serviço<br/>sem aceder à base dele"]:::dead -->|"escolha"| E2["<b>Pedir por REST ou receber por eventos</b><br/><i>C10 e C16/C17</i>"]:::ex -->|"resultado"| R2["Os dados chegam por contrato,<br/>sem acoplamento ao esquema"]:::q
    P3["Duas réplicas alteram o mesmo<br/>incidente ao mesmo tempo"]:::dead -->|"escolha"| E3["<b>Controlo de versões (OCC)</b><br/>UPDATE ... WHERE version = v"]:::ex -->|"resultado"| R3["Uma alteração ganha,<br/>a outra recebe 409 e nada se perde"]:::q
    P4["O mesmo evento chega duas vezes"]:::dead -->|"escolha"| E4["<b>UNIQUE(event_id)</b> na notifications-db"]:::ex -->|"resultado"| R4["Nunca há notificações em duplicado"]:::q
    P5["Duas réplicas criam as tabelas<br/>ao mesmo tempo no arranque"]:::dead -->|"escolha"| E5["<b>pg_advisory_xact_lock</b><br/>um cadeado por serviço"]:::ex -->|"resultado"| R5["As tabelas são criadas uma vez,<br/>sem erros"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** O requisito 4.2.4 pede armazenamento persistente e, de preferência, uma base própria para os utilizadores e outra para os incidentes; o projeto tem as duas e ainda uma terceira para as notificações. O requisito 4.2.5 (coordenação) é cumprido aqui com o controlo de versões e a deteção de duplicados. O requisito funcional 11 (histórico de notificações persistente) é cumprido pela tabela `notifications`.

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C13 | `users-service` → `users-db` | Contas, papéis e hashes das passwords |
| C14 | `incidents-service-1/2` → `incidents-db` | Incidentes e a tabela `outbox_events`, na mesma transação |
| C15 | `notifications-service-1/2` → `notifications-db` | Histórico de notificações, com `event_id` único |
| C10 | `incidents-service` → `users-service` | Obter os dados de um utilizador sem ler a `users-db` |
| C16/C17 | `incidents` → RabbitMQ → `notifications` | Levar os dados do incidente até à base das notificações |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| PostgreSQL | MongoDB, SQLite, ficheiros JSON | Transações ACID: o Outbox exige gravar o incidente e o evento juntos, de forma atómica. `FOR UPDATE SKIP LOCKED` permite que duas réplicas partilhem o Outbox sem conflitos. JSONB guarda o envelope do evento |
| Uma base por serviço | Uma base com três esquemas | É o padrão recomendado para microsserviços e o que o enunciado sugere |
| Sem chaves estrangeiras entre bases (3.4) | Uma base única com FKs | As bases estão separadas, por isso uma FK entre elas é impossível. A consistência é garantida pela revalidação por REST (C10) |
| Controlo otimista (versões) | Cadeados pessimistas (`SELECT ... FOR UPDATE`) durante o pedido | Não prende linhas enquanto o utilizador decide. Os conflitos são raros e, quando acontecem, devolvem `409` com a versão atual |
| Tabelas criadas pelo código (`create_all`) | Scripts SQL, ferramentas de migração (Alembic) | Zero passos manuais: `docker compose up` deixa tudo pronto. Numa evolução do projeto, seria natural passar a usar migrações |

**O que acontece quando uma base falha.** O serviço dessa base deixa de estar pronto (`/health/ready` devolve `503`) e os outros continuam. Se for a `notifications-db`, as mensagens entram no ciclo de retry e, se a base não voltar a tempo, vão para a DLQ (capítulo 5). Se for a `incidents-db`, os pedidos de incidentes falham com erro estruturado e nenhum evento se perde, porque o evento só existe se a transação tiver sido gravada.

**Onde está no código.** `services/*/app/models.py` (tabelas), `services/*/app/database.py` (ligação e criação do esquema) e as variáveis `DATABASE_URL` no `docker-compose.yml`.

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

### 3.10 Como as bases são criadas (sem pgAdmin nem scripts SQL)

Não há nenhum PostgreSQL instalado no Windows e não é preciso abrir o pgAdmin: **as bases nascem sozinhas quando se corre `docker compose up`**. Tudo está escrito em dois sítios: o `docker-compose.yml` (cria o servidor, o utilizador e a base) e o código Python de cada serviço (cria as tabelas). O diagrama segue o `users-service`; os outros dois serviços fazem exatamente o mesmo com as suas bases.

```mermaid
flowchart TB
    subgraph CFG["1. Configuração em docker-compose.yml"]
        ENV["users-db.environment<br/>POSTGRES_USER = users_admin<br/>POSTGRES_PASSWORD = users_pass<br/>POSTGRES_DB = users_db"]
        URL["users-service.environment<br/>DATABASE_URL = postgresql+asyncpg://<br/>users_admin:users_pass@users-db:5432/users_db"]
    end

    subgraph PG["2. Contentor campus-users-db (imagem postgres:16-alpine)"]
        FIRST{"O volume users_pgdata<br/>está vazio?"}
        INIT["initdb: cria o cluster,<br/>o utilizador users_admin<br/>e a base users_db"]
        START["Servidor PostgreSQL a ouvir na porta 5432<br/>(só dentro da rede campus-net)"]
        HC["healthcheck: pg_isready a cada 5 s"]
    end

    subgraph APP["3. Contentor campus-users-service (Python)"]
        CONF["config.py lê DATABASE_URL"]
        ENG["database.py: create_async_engine<br/>pool de 10 + 10 ligações"]
        INITDB["main.py (lifespan) chama init_db()"]
        CA["Base.metadata.create_all<br/>CREATE TABLE users, se ainda não existir<br/>(a partir das classes de models.py)"]
    end

    VOL[("Volume Docker users_pgdata<br/>montado em /var/lib/postgresql/data")]

    ENV --> FIRST
    FIRST -->|"sim: 1.º arranque"| INIT --> START
    FIRST -->|"não: dados já existem"| START
    VOL --- START
    START --> HC
    HC -->|"depends_on: service_healthy<br/>só agora o serviço arranca"| CONF
    URL --> CONF --> ENG --> INITDB --> CA
    CA -->|"SQL pela rede Docker"| START
```

**Passo a passo:**

1. **O `docker-compose.yml` define as credenciais.** A sintaxe `${USERS_DB_USER:-users_admin}` quer dizer "usa a variável `USERS_DB_USER` se existir (no terminal ou num ficheiro `.env`); se não, usa `users_admin`". Como não há `.env`, valem os valores por omissão.
2. **A imagem oficial do PostgreSQL inicializa-se sozinha.** No primeiro arranque, quando a pasta de dados está vazia, o script de entrada da imagem lê `POSTGRES_USER`, `POSTGRES_PASSWORD` e `POSTGRES_DB` e cria o utilizador e a base. Nos arranques seguintes a pasta já tem dados e este passo é saltado.
3. **O serviço só arranca quando a base está pronta.** O `depends_on` com `condition: service_healthy` faz o Docker esperar até o `pg_isready` responder com sucesso.
4. **As tabelas são criadas pelo SQLAlchemy.** Cada classe em `models.py` (por exemplo `class User` com `__tablename__ = "users"`) descreve uma tabela. O `create_all` compara essas classes com o que já existe na base e emite os `CREATE TABLE` em falta. O *advisory lock* (secção 3.6) garante que, com duas réplicas, só uma o faz de cada vez.
5. **Os dados persistem no volume.** O volume `users_pgdata` sobrevive a `docker compose down` e a reinícios. Só é apagado com `docker compose down -v`.

**Consequências práticas que convém saber:**

- Mudar a password no `docker-compose.yml` **depois** do primeiro arranque não muda a password da base existente: as variáveis `POSTGRES_*` só são lidas quando o volume está vazio. Para aplicar a mudança é preciso `docker compose down -v` (apaga os dados).
- O `create_all` **só cria tabelas que faltam**; não altera tabelas que já existem (não há migrações tipo Alembic). Se se acrescentar uma coluna a um modelo, é preciso recriar o volume.
- O nome `users-db` no `DATABASE_URL` não é um endereço da Internet: é o nome do contentor, resolvido pelo DNS interno do Docker (secção 2.3).

| Base | Contentor | Utilizador / password | Base | Volume | Tabelas criadas pelo código |
|---|---|---|---|---|---|
| Utilizadores | `campus-users-db` | `users_admin` / `users_pass` | `users_db` | `users_pgdata` | `users` |
| Incidentes | `campus-incidents-db` | `incidents_admin` / `incidents_pass` | `incidents_db` | `incidents_pgdata` | `incidents`, `outbox_events` |
| Notificações | `campus-notifications-db` | `notifications_admin` / `notifications_pass` | `notifications_db` | `notifications_pgdata` | `notifications` |

### 3.11 Ver os dados: psql dentro do contentor (e como sair)

A forma mais simples de olhar para os dados é usar o `psql`, o cliente de linha de comandos do PostgreSQL, **que já vem dentro do contentor**. Não é preciso instalar nada no Windows.

```mermaid
sequenceDiagram
    autonumber
    actor D as Você (PowerShell)
    participant DE as Docker Engine
    participant P as psql (dentro de campus-users-db)
    participant S as Servidor PostgreSQL

    D->>DE: docker exec -it campus-users-db psql -U users_admin -d users_db
    DE->>P: cria um processo novo dentro do contentor<br/>-i liga o teclado, -t cria um terminal
    P->>S: liga pelo socket local do contentor (sem password)
    S-->>P: sessão aberta
    P-->>D: prompt users_db=#
    D->>P: \dt
    P->>S: consulta o catálogo
    S-->>D: lista de tabelas (users)
    D->>P: SELECT email, role FROM users
    S-->>D: linhas da tabela
    D->>P: \q (ou Ctrl+D)
    P->>S: fecha a sessão
    P-->>DE: o processo psql termina
    DE-->>D: volta ao prompt do PowerShell
    Note over P,S: O contentor e o servidor PostgreSQL continuam a correr.<br/>Só a sessão do psql terminou.
```

**O que acontece em cada passo.** O `docker exec` não abre uma ligação de rede à base: **entra no contentor** e corre lá dentro o programa `psql`. Por isso funciona mesmo sem a porta 5432 publicada no Windows. Lá dentro, a imagem oficial aceita ligações locais sem pedir password. Quando se sai com `\q`, termina só o processo `psql`; o contentor continua ligado.

| Base | Comando para entrar |
|---|---|
| Utilizadores | `docker exec -it campus-users-db psql -U users_admin -d users_db` |
| Incidentes | `docker exec -it campus-incidents-db psql -U incidents_admin -d incidents_db` |
| Notificações | `docker exec -it campus-notifications-db psql -U notifications_admin -d notifications_db` |

| Dentro do psql | Efeito |
|---|---|
| `\dt` | Lista as tabelas |
| `\d users` | Mostra as colunas, índices e restrições de uma tabela |
| `\x` | Alterna para modo vertical (útil para linhas largas com JSON) |
| `SELECT ... ;` | Consulta SQL normal (termina sempre com `;`) |
| `\q` ou `Ctrl+D` | **Sai** do psql e volta ao PowerShell |
| `q` | Fecha uma listagem longa quando aparece `:` ou `(END)` no fundo |
| `Ctrl+C` | Cancela um comando incompleto (prompt `users_db-#`, com hífen) |

**Consultas úteis para a demonstração:**

- Estado do Outbox (na `incidents_db`): `SELECT status, count(*) FROM outbox_events GROUP BY status;`
- Distribuição entre réplicas (na `notifications_db`): `SELECT processed_by_instance, count(*) FROM notifications GROUP BY 1;`
- Ver que as passwords estão em hash (na `users_db`): `SELECT email, left(password_hash, 40) FROM users;`

**E o pgAdmin?** O pgAdmin corre no Windows e precisa de uma **ligação de rede** à base. As bases não têm a secção `ports:` no `docker-compose.yml`, por isso só são alcançáveis de dentro da rede `campus-net`.

```mermaid
flowchart LR
    subgraph WIN["Windows (anfitrião)"]
        PGA["pgAdmin 4"]
        PS["PowerShell"]
    end
    subgraph NET["Rede Docker campus-net"]
        US["users-service"]
        UDB["users-db<br/>porta 5432 interna"]
    end
    US -->|"users-db:5432<br/>nome DNS interno"| UDB
    PS -->|"docker exec<br/>entra no contentor"| UDB
    PGA -.->|"localhost:5432<br/>falha: porta não publicada"| UDB
    PGA ==>|"localhost:5433<br/>funciona se acrescentar<br/>ports: 5433:5432"| UDB
```

A seta tracejada é o que acontece hoje: o pgAdmin não chega à base. A seta grossa é o que passaria a funcionar acrescentando ao serviço `users-db` as linhas `ports:` e `- "5433:5432"` (a porta 5433 evita conflito com um PostgreSQL instalado localmente). Depois, no pgAdmin, ligava-se a `localhost:5433` com `users_admin` / `users_pass`. O projeto **não publica** estas portas de propósito: menos portas abertas significa menos superfície de ataque, e o princípio *database-per-service* diz que só o próprio serviço deve falar com a sua base.

---

## 4. Autenticação e users-service

### 4.0 Apresentação: porquê, comunicações e escolhas

**Porque existe autenticação.** O enunciado exige que o sistema distinga três papéis (utilizador do campus, técnico e administrador) e que cada operação indique quem a executa. Sem autenticação, qualquer pessoa podia dizer que era administradora. O `users-service` resolve isso: guarda as contas, verifica as passwords e emite **tokens JWT assinados** que os outros serviços conseguem verificar **sem lhe perguntar nada**.

```mermaid
flowchart LR
    P1["Guardar passwords em texto expõe<br/>todas as contas se a base for lida"]:::dead -->|"escolha"| E1["<b>Hash PBKDF2-SHA256</b><br/>100 000 iterações + salt"]:::ex -->|"resultado"| R1["Mesmo com a base, as passwords<br/>não podem ser recuperadas"]:::q
    P2["Os outros serviços teriam de perguntar<br/>ao users-service em cada pedido"]:::dead -->|"escolha"| E2["<b>Token JWT assinado com RS256</b><br/><i>emitido em C7, verificado localmente</i>"]:::ex -->|"resultado"| R2["Cada serviço valida o token sozinho,<br/>em microssegundos"]:::q
    P3["Os serviços precisam da chave<br/>para verificar a assinatura"]:::dead -->|"escolha"| E3["<b>Chave pública publicada em JWKS</b><br/><i>C11 e C12, com cache</i>"]:::ex -->|"resultado"| R3["A chave privada nunca sai<br/>do users-service"]:::q
    P4["Um papel no token pode estar<br/>desatualizado ou ser de outra pessoa"]:::dead -->|"escolha"| E4["<b>Revalidação do utilizador</b><br/><i>C10, com retry e cache de 60 s</i>"]:::ex -->|"resultado"| R4["As ações sensíveis usam o papel atual,<br/>mesmo com falhas breves"]:::q
    P5["Alguém pode tentar adivinhar passwords<br/>em força bruta"]:::dead -->|"escolha"| E5["<b>Limite de pedidos no login</b><br/>no Nginx"]:::ex -->|"resultado"| R5["No máximo 30 tentativas por minuto<br/>por endereço IP"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** A secção 4 do enunciado pede a distinção lógica dos três papéis e diz que a autenticação completa **não é obrigatória**. O projeto vai além do mínimo, com login real e controlo de acesso por papel (RBAC) em todos os endpoints. Os requisitos funcionais 1 e 2 (criar e listar utilizadores) são cumpridos pelo `users-service`.

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C2 + C7 | Navegador → Nginx → `users-service` | Login (`POST /login`) e registo; o login tem limite de pedidos |
| C11 / C12 | `incidents` e `notifications` → `users-service` | Descarregar a chave pública (`/.well-known/jwks.json`) no arranque e quando aparece um `kid` desconhecido |
| C10 | `incidents-service` → `users-service` | Confirmar o papel atual do ator e do técnico alvo, com a chave interna `X-Internal-Service-Key` |
| C13 | `users-service` → `users-db` | Ler e gravar contas |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| JWT (sem estado) | Sessões guardadas no servidor | Com sessões, cada serviço teria de consultar uma tabela de sessões partilhada. O JWT leva o papel dentro do token assinado |
| RS256 (par de chaves RSA) | HS256 (um segredo partilhado) | Com HS256, todos os serviços teriam o segredo e qualquer um podia **emitir** tokens. Com RS256, só o `users-service` assina; os outros só verificam |
| JWKS com cache | Copiar a chave pública para cada serviço | A chave é obtida automaticamente e pode ser trocada (`kid`) sem reconfigurar os serviços |
| PBKDF2 da biblioteca padrão | bcrypt, Argon2 | Não exige dependências nativas na imagem e é um algoritmo recomendado (NIST). O Argon2 seria a evolução natural |
| Revalidação com cache de recurso | Confiar só no token | Um admin que despromova um técnico vê isso refletido de imediato. Se o `users-service` cair, a cache de 60 s mantém o sistema a funcionar em modo degradado (`X-Degraded-Mode`) |

**O que acontece quando o users-service falha.** O login fica indisponível, mas **os tokens já emitidos continuam válidos**, porque a chave pública está em cache nos outros serviços. As ações sobre incidentes usam a cache de 60 s; depois disso, respondem `503` com erro estruturado.

**Onde está no código.** `services/users_service/app/` (`routes.py` e `keys.py`), `shared/auth.py` (hash das passwords, `JWKSVerifier` e dependências de papel) e `services/incidents_service/app/users_client.py`.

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

### 4.6 Criptografia: onde está e o que protege

Na conversa comum chama-se "criptografia" a tudo, mas no projeto há **três técnicas diferentes**, cada uma com um objetivo:

- **Hash** (função de sentido único): transforma a password num valor do qual não se consegue voltar atrás. Serve para **guardar passwords** sem as conhecer.
- **Assinatura digital**: prova **quem** escreveu uma mensagem e que ela **não foi alterada**. O conteúdo continua legível.
- **Cifra** (encriptação): esconde o conteúdo de quem não tem a chave. **Não é usada nesta versão.**

```mermaid
flowchart TB
    subgraph HASH["Hash: não se consegue reverter"]
        H1["Password do utilizador<br/>PBKDF2-HMAC-SHA256<br/>salt aleatório + 100 000 iterações"]
    end
    subgraph SIG["Assinatura digital: autoria e integridade"]
        S1["Token JWT de acesso<br/>RS256 = RSA-2048 + SHA-256"]
        S2["JWKS: publica só a chave pública"]
    end
    subgraph SEC["Segredo partilhado"]
        K1["X-Internal-Service-Key<br/>incidents para users (C10)<br/>comparação em tempo constante"]
    end
    subgraph NONE["Sem cifra nesta versão"]
        N1["HTTP entre cliente, Nginx e serviços"]
        N2["AMQP para o RabbitMQ"]
        N3["Dados guardados nas bases"]
    end

    H1 -->|"guardado em"| DB[("users.password_hash")]
    S1 -->|"assinado com"| PK["Chave privada RSA<br/>volume users_keys<br/>só o users-service a tem"]
    S2 -->|"descarregada por"| V["incidents-service e<br/>notifications-service<br/>verificam os tokens sozinhos"]
```

| Mecanismo | Onde no código | Protege contra | Não protege contra |
|---|---|---|---|
| PBKDF2 das passwords | `shared/auth.py`: `hash_password`, `verify_password` | Fuga da base de dados: quem a roubar não vê as passwords | Passwords fracas adivinhadas por tentativa (mitigado pelo rate limit do login) |
| Assinatura RS256 do JWT | `shared/auth.py`: `create_access_token`, `decode_access_token`, `JWKSVerifier` | Tokens forjados ou alterados (por exemplo, mudar o papel para `ADMIN`) | Alguém **ler** o token (o conteúdo é só Base64) ou roubar e reutilizar um token válido até expirar |
| `X-Internal-Service-Key` | `users_service/app/routes.py`: `is_valid_internal_service_key` | Chamadas de fora à rota interna de consulta de utilizadores | Quem conhecer o valor (o valor por omissão `dev-only-...` é público no repositório) |
| `hmac.compare_digest` | Usado nas duas comparações acima | *Timing attacks*: descobrir o segredo medindo quanto tempo a comparação demora | — |

### 4.7 Passwords: hash PBKDF2 com salt

```mermaid
sequenceDiagram
    autonumber
    actor C as Cliente
    participant U as users-service<br/>shared/auth.py
    participant DB as users-db

    rect rgba(127,182,200,0.18)
    Note over C,DB: Registo
    C->>U: POST /register com password Segredo123
    U->>U: salt = secrets.token_hex(16), 32 caracteres aleatórios
    U->>U: dk = pbkdf2_hmac(sha256, password, salt, 100 000 iterações)
    U->>DB: INSERT users com password_hash = pbkdf2_sha256$100000$salt$dk
    end

    rect rgba(168,85,27,0.12)
    Note over C,DB: Login
    C->>U: POST /login com email e password
    U->>DB: SELECT users WHERE email
    DB-->>U: password_hash guardado
    U->>U: separa o texto por $ em esquema, iterações, salt e hash esperado
    U->>U: recalcula pbkdf2_hmac com o mesmo salt e as mesmas iterações
    U->>U: hmac.compare_digest(calculado, esperado)
    alt Iguais
        U-->>C: 200 com o token JWT
    else Diferentes, ou email inexistente
        U-->>C: 401 INVALID_CREDENTIALS
    end
    end
```

**Porque é que se faz assim:**

- **Nunca se guarda a password.** Guarda-se o resultado do hash, e no login recalcula-se o hash da password enviada e comparam-se os dois. Se forem iguais, a password estava certa.
- **O salt** é um valor aleatório diferente para cada utilizador, guardado junto do hash. Faz com que duas pessoas com a mesma password tenham hashes diferentes e impede o uso de tabelas pré-calculadas (*rainbow tables*).
- **As 100 000 iterações** tornam cada cálculo propositadamente lento (milissegundos). Para um utilizador legítimo é impercetível, mas para quem roubou a base e quer testar milhões de passwords o custo multiplica-se por 100 000.
- **O formato `pbkdf2_sha256$100000$<salt>$<hash>`** guarda o algoritmo e o número de iterações junto do hash. Se um dia se aumentarem as iterações, os hashes antigos continuam a poder ser verificados.
- **A mesma mensagem de erro** (`INVALID_CREDENTIALS`) para email inexistente e password errada evita revelar que emails estão registados.

### 4.8 Chaves RSA e assinatura do token (RS256)

O token JWT é assinado com **criptografia assimétrica**: há um par de chaves matematicamente ligadas. A **chave privada** cria assinaturas; a **chave pública** só as consegue verificar. Por isso a chave pública pode ser distribuída livremente, e só quem tem a privada consegue emitir tokens.

```mermaid
flowchart TB
    A["Arranque do users-service<br/>keys.py: init_keys()"] --> B{"Existe o ficheiro<br/>/var/lib/users-keys/jwt_private.pem?"}
    B -->|"não: 1.º arranque"| G["rsa.generate_private_key<br/>2048 bits, expoente 65537"]
    G --> W["Grava a chave em PEM (PKCS8)<br/>no volume users_keys, permissões 0600"]
    B -->|"sim"| L["Lê a chave privada do ficheiro"]
    W --> D["Deriva a chave pública"]
    L --> D
    D --> K["kid = primeiros 16 caracteres hex<br/>de SHA-256(chave pública)"]
    K --> J["JWK com kty RSA, n, e,<br/>use sig, alg RS256, kid"]
    J --> E["Publicado em GET /.well-known/jwks.json"]
    K --> T["Posto no cabeçalho kid<br/>de cada token emitido"]
```

**Porque é que a chave fica num volume.** Se a chave fosse gerada de novo a cada arranque, todos os tokens já emitidos deixavam de ser válidos sempre que o `users-service` reiniciasse. Guardada no volume `users_keys`, a mesma chave sobrevive a reinícios. O `kid` (*key id*) identifica a chave: se um dia ela mudar, os outros serviços veem um `kid` novo e vão buscar o JWKS atualizado.

Um token tem três partes separadas por pontos: `header.payload.assinatura`.

```mermaid
flowchart LR
    H["HEADER<br/>Base64URL, legível<br/>alg: RS256<br/>typ: JWT<br/>kid: identificador da chave"]
    P["PAYLOAD<br/>Base64URL, legível<br/>sub: id do utilizador<br/>role: ADMIN, TECHNICIAN ou CAMPUS_USER<br/>email<br/>iss: campus-users-service<br/>iat: emitido em<br/>exp: expira 60 min depois"]
    S["ASSINATURA<br/>RSA com SHA-256 sobre header.payload<br/>feita com a chave privada"]
    H -->|"."| P -->|"."| S
```

O header e o payload **não estão cifrados**: qualquer pessoa os lê colando o token em jwt.io. O que a assinatura garante é que **ninguém os consegue alterar**. O diagrama seguinte mostra uma tentativa de fraude:

```mermaid
sequenceDiagram
    autonumber
    actor M as Utilizador malicioso
    participant I as incidents-service<br/>JWKSVerifier

    M->>M: descodifica o payload em Base64 (é legível)
    M->>M: troca role CAMPUS_USER por ADMIN e volta a codificar
    M->>I: Authorization: Bearer header.payload_alterado.assinatura_original
    I->>I: o header exige alg RS256 e o kid existe na cache
    I->>I: verifica a assinatura com a chave pública<br/>sobre header.payload_alterado
    I-->>M: 401 INVALID_TOKEN (assinatura não corresponde)
    Note over M,I: Para produzir uma assinatura válida para o novo payload<br/>seria preciso a chave privada, que só existe no volume users_keys
```

Antes de chegar a esta verificação, cada pedido passa por uma sequência de controlos. É aqui que nasce o erro `MISSING_AUTH_TOKEN`:

```mermaid
flowchart TB
    R["Pedido a uma rota protegida"] --> A{"Há cabeçalho Authorization<br/>com esquema Bearer?"}
    A -->|"não"| E1["401 MISSING_AUTH_TOKEN<br/>falta fazer login ou enviar o header"]
    A -->|"sim"| B{"Cabeçalho do JWT legível<br/>e alg = RS256?"}
    B -->|"não"| E2["401 INVALID_TOKEN"]
    B -->|"sim"| C{"Chave pública do kid<br/>em cache ou obtida por JWKS?"}
    C -->|"JWKS nunca obtido"| E3["503 JWKS_UNAVAILABLE"]
    C -->|"kid desconhecido"| E2
    C -->|"sim"| D{"Assinatura, iss e claims<br/>obrigatórias corretas?"}
    D -->|"não"| E2
    D -->|"sim"| X{"exp já passou?"}
    X -->|"sim"| E4["401 TOKEN_EXPIRED<br/>fazer login de novo"]
    X -->|"não"| OK["Pedido segue com o ator autenticado<br/>(user_id, role, email)"]
    OK --> RB{"O papel tem permissão<br/>para esta operação?"}
    RB -->|"não"| E5["403 (por exemplo FORBIDDEN_ROLE)"]
    RB -->|"sim"| GO["Executa a operação"]
```

### 4.9 O que não é cifrado

```mermaid
flowchart LR
    BR["Navegador ou script"] -->|"HTTP em texto claro<br/>porta 8080"| GW["Nginx"]
    GW -->|"HTTP em texto claro<br/>rede campus-net"| SV["users / incidents /<br/>notifications"]
    SV -->|"protocolo PostgreSQL<br/>sem TLS"| DB[("3 bases PostgreSQL<br/>dados guardados sem cifra")]
    SV -->|"AMQP sem TLS<br/>porta 5672"| MQ[["RabbitMQ"]]
```

Nesta versão **nenhum canal usa TLS** (HTTPS ou AMQPS) e os dados guardados nas bases não estão cifrados; só as passwords estão protegidas, porque estão em hash. Isto significa que quem conseguir escutar o tráfego entre o navegador e a porta 8080 vê os tokens e as passwords enviadas no login. O risco é reduzido no contexto do projeto (a rede `campus-net` é interna ao Docker e o RabbitMQ só está publicado em `127.0.0.1`), mas num ambiente real o passo seguinte seria pôr o Nginx a servir HTTPS (`listen 443 ssl` com um certificado). Para o relatório, a descrição correta é: **integridade e autenticidade com assinatura RS256, proteção das passwords com hash PBKDF2, sem confidencialidade em trânsito.**

---

## 5. RabbitMQ — comunicação assíncrona

O RabbitMQ é o **intermediário de mensagens** entre o `incidents-service` (que **produz** eventos: "o incidente 42 foi atribuído") e o `notifications-service` (que os **consome** e grava notificações). Os eventos são publicados pelo **Outbox Relay** (C16) e consumidos pelas duas réplicas de notificações (C17/C18).

### 5.0 Apresentação: porquê, comunicações e escolhas

**Porque existe um broker de mensagens.** Sempre que um incidente muda, alguém tem de ser avisado. Se o `incidents-service` chamasse o `notifications-service` diretamente, cada pedido ficaria à espera dessa chamada e falharia sempre que as notificações estivessem em baixo. Com o RabbitMQ no meio, o `incidents-service` **deixa o evento** e continua; o broker **guarda-o** até uma réplica de notificações o ir buscar.

```mermaid
flowchart LR
    P1["Notificar dentro do pedido HTTP<br/>torna-o lento e falha se o destino cair"]:::dead -->|"escolha"| E1["<b>RabbitMQ</b> entre os dois serviços<br/><i>C16 publica, C17 entrega</i>"]:::ex -->|"resultado"| R1["Os serviços ficam desacoplados<br/>no tempo, no local e na carga"]:::q
    P2["Uma mensagem pode perder-se<br/>se o broker reiniciar"]:::dead -->|"escolha"| E2["<b>Filas durable + mensagens persistentes</b><br/>+ publisher confirms"]:::ex -->|"resultado"| R2["O que o broker aceitou<br/>fica guardado em disco"]:::q
    P3["O consumidor pode morrer<br/>a meio de uma mensagem"]:::dead -->|"escolha"| E3["<b>ACK manual</b> depois do COMMIT<br/><i>C18</i>"]:::ex -->|"resultado"| R3["A mensagem volta à fila<br/>e outra réplica trata-a"]:::q
    P4["A base das notificações<br/>pode estar em baixo por instantes"]:::dead -->|"escolha"| E4["<b>Fila de retry com prazo de 5 s</b><br/>até 3 novas tentativas"]:::ex -->|"resultado"| R4["Erros passageiros resolvem-se sozinhos"]:::q
    P5["Uma mensagem impossível de tratar<br/>bloquearia a fila para sempre"]:::dead -->|"escolha"| E5["<b>Dead Letter Queue</b>"]:::ex -->|"resultado"| R5["A mensagem é posta de lado<br/>e a fila continua"]:::q
    P6["Uma só réplica limita o ritmo<br/>e é um ponto único de falha"]:::dead -->|"escolha"| E6["<b>2 consumidores na mesma fila</b><br/>Competing Consumers"]:::ex -->|"resultado"| R6["O trabalho é dividido<br/>e não há duplicados"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** O requisito 4.2.3 exige que o `incidents-service` publique eventos num broker e que o `notifications-service` os consuma, **justificando a tecnologia** (feito abaixo). O requisito funcional 9 (gerar um evento por criação, atribuição, atualização e encerramento) corresponde às quatro routing keys `incident.*`, e o 10 (processar os eventos) ao consumidor. Os requisitos 4.2.6 (tolerância a falhas: reprocessamento, fila de mensagens não processadas) e 4.2.7 (consumo concorrente por vários consumidores) são cumpridos aqui de forma direta.

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C16 | Outbox Relay (2 réplicas de incidents) → RabbitMQ | Publicar os eventos na exchange `campus.incidents` |
| C17 | RabbitMQ → `notifications-service-1/2` | Entregar as mensagens da fila principal |
| C18 | `notifications-service-1/2` → RabbitMQ | Confirmar (ack), rejeitar (nack) ou reenviar para a fila de retry |
| C4 | Scripts de demonstração → API de gestão | Injetar duplicados e *poison pills*, contar mensagens na DLQ |
| C20 | Operador → painel web (`localhost:15672`) | Observar filas e mensagens |

**Porque se escolheu o RabbitMQ.**

| Alternativa | O que oferece | Porque não foi a escolhida |
|---|---|---|
| **Kafka** | Registo de eventos com grande débito e possibilidade de os voltar a ler | Pesado para correr em Docker numa só máquina (é preciso ZooKeeper ou KRaft). Não tem retry nem DLQ prontos: teriam de ser programados |
| **Redis Streams** | Simples e rápido | A persistência e as confirmações são mais fracas, e não existe DLQ nativa |
| **ActiveMQ** | Broker JMS clássico | O ecossistema Python é mais pobre e a configuração mais pesada |
| **HTTP direto** | Nada a instalar | Não cumpre o requisito 4.2.3 e acopla os serviços (5.1) |
| **RabbitMQ** (escolhido) | Filas com ACK, exchanges `topic`, TTL e *dead-lettering* nativos, painel web de gestão e a biblioteca `aio-pika` assíncrona | Cobre o retry, a DLQ e os *competing consumers* só com configuração, e é leve |

**O que acontece quando algo falha.** Se o RabbitMQ cair, o `incidents-service` continua a gravar e os eventos ficam `PENDING` no Outbox (capítulo 6). O consumidor religa sozinho e, entretanto, o seu `/health/ready` devolve `503`. Se as notificações caírem, as mensagens acumulam-se na fila e são tratadas quando as réplicas voltarem.

**Onde está no código.** `services/incidents_service/app/outbox_relay.py` (publicação), `services/notifications_service/app/consumer.py` (topologia, consumo, retry e DLQ) e o serviço `rabbitmq` no `docker-compose.yml`.

**Como ler o resto do capítulo.**

- **5.1 a 5.3:** porque há um broker, como está instalado e ligado, e as peças do RabbitMQ.
- **5.4 e 5.5:** inventário completo de exchanges, filas e bindings do projeto, e porque há duas réplicas de notificações.
- **5.6 a 5.11:** a mensagem, os seus caminhos possíveis (normal, retry, DLQ), ACK, retry e recuperação de ligações.
- **5.12:** como ver tudo isto na interface de gestão.
- **5.13 a 5.15:** o `notifications-service` por dentro.
- **5.16:** garantias e notas para a defesa.

```mermaid
flowchart LR
    L1["<b>Programa</b><br/><i>serviço ou réplica</i><br/>envia ou recebe mensagens"]:::svc
    L2{{"<b>Distribuidor</b><br/><i>exchange</i><br/>não guarda nada,<br/>só decide o caminho"}}:::ex
    L3[["<b>Fila</b><br/><i>queue</i><br/>as mensagens esperam aqui"]]:::q
    L4[["<b>Sala de espera com prazo</b><br/><i>fila de retry</i><br/>espera 5 s e devolve"]]:::wait
    L5[["<b>Mensagens mortas</b><br/><i>DLQ</i><br/>o que se desistiu de processar"]]:::dead
    L1 ~~~ L2 ~~~ L3 ~~~ L4 ~~~ L5
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Dicionário do capítulo.** Os nomes técnicos aparecem nos diagramas em *itálico*, por baixo de uma descrição em palavras simples. A analogia dos correios da última coluna é usada ao longo do capítulo.

| Termo técnico | Em palavras simples | Na analogia dos correios |
|---|---|---|
| **Broker** (o RabbitMQ) | Programa intermediário que guarda e entrega mensagens | A central de correios |
| **Produtor** | Quem envia mensagens | O remetente |
| **Consumidor** | Quem recebe e trata mensagens | O destinatário |
| **Exchange** | Distribuidor: decide para que fila vai cada mensagem. Não guarda nada | O balcão de triagem |
| **Routing key** | A etiqueta da mensagem | O assunto escrito no envelope |
| **Binding** | Regra que liga um distribuidor a uma fila | "Cartas com assunto `incident.…` vão para a caixa X" |
| **Fila** (*queue*) | Onde as mensagens esperam até alguém as tratar | A caixa de correio |
| **ACK** | "Recebi e tratei, já podes apagar" | O recibo assinado |
| **NACK** | "Não consigo tratar esta mensagem" | A carta recusada |
| **Dead letter** | Mensagem que uma fila deixou de querer: foi rejeitada ou passou do prazo | Uma carta devolvida |
| **DLX** (*dead letter exchange*) | O distribuidor que recebe as mensagens mortas | O balcão das cartas devolvidas |
| **DLQ** (*dead letter queue*) | A fila onde ficam as mensagens mortas, para alguém as analisar | A caixa de perdidos e achados |
| **TTL** | Prazo máximo que uma mensagem pode ficar numa fila | O prazo de levantamento |
| **Prefetch** | Quantas mensagens um consumidor pode ter em mãos ao mesmo tempo | Quantas cartas o carteiro entrega de cada vez |
| **Argumentos `x-…`** | Opções extra escritas na definição de uma fila (explicadas na secção 5.4) | Instruções coladas na própria caixa |

### 5.1 Porque há um broker: comunicação síncrona vs assíncrona

```mermaid
flowchart LR
    subgraph ASYNC["Com intermediário: o que o projeto faz"]
        direction LR
        A2["incidents-service"]:::svc -->|"1. deixa o aviso<br/>e continua logo o seu trabalho"| MQ[["RabbitMQ<br/>guarda o aviso em disco"]]:::q
        MQ -->|"2. entrega-o quando o notifications<br/>estiver ligado e livre"| B2["notifications-service<br/>2 réplicas"]:::svc
    end
    subgraph SYNC["Sem intermediário: NÃO é o que o projeto faz"]
        direction LR
        A1["incidents-service"]:::svc -->|"1. avisa: o incidente foi atribuído<br/>e fica parado à espera da resposta"| B1["notifications-service"]:::svc
        B1 -.->|"2. se estiver desligado ou lento"| X1["O pedido do utilizador falha ou demora<br/>e o aviso perde-se"]:::dead
    end
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

Na versão síncrona, o `incidents-service` dependia de o `notifications-service` estar vivo **no exato momento** do pedido. Com o broker no meio, os dois serviços ficam **desacoplados** em quatro sentidos:

| Desacoplamento | O que significa no projeto |
|---|---|
| **No tempo** | O produtor e o consumidor não precisam de estar ligados ao mesmo tempo. Se as notificações estiverem em baixo, as mensagens esperam na fila. |
| **Na localização** | O produtor não sabe quantas réplicas de notificações existem nem onde estão. Só conhece o nome da exchange `campus.incidents`. |
| **Na carga** | Um pico de eventos acumula-se na fila e é consumido ao ritmo que as réplicas conseguirem, sem atrasar os pedidos HTTP. |
| **Na evolução** | Um serviço novo (por exemplo, envio de emails) pode receber os mesmos eventos ligando uma fila própria à exchange, sem mudar uma linha do `incidents-service`. |

### 5.2 O contentor RabbitMQ e quem se liga a ele

```mermaid
flowchart LR
    subgraph PC["O seu computador (Windows)"]
        OP["Navegador<br/>http://localhost:15672"]:::svc
        SC["Scripts de demonstração<br/><i>scripts/demo_*.py</i>"]:::svc
    end
    subgraph NET["Dentro do Docker (rede campus-net)"]
        I1["incidents-service-1<br/>envia avisos"]:::svc
        I2["incidents-service-2<br/>envia avisos"]:::svc
        subgraph RMQ["Contentor campus-rabbitmq"]
            AMQP["<b>Porta 5672</b><br/>porta das mensagens<br/><i>protocolo AMQP</i>"]:::ex
            MGMT["<b>Porta 15672</b><br/>painel de controlo web<br/><i>Management UI e HTTP API</i>"]:::ex
        end
        N1["notifications-service-1<br/>recebe avisos"]:::svc
        N2["notifications-service-2<br/>recebe avisos"]:::svc
        VOL[("Disco: volume rabbitmq_data<br/>as mensagens sobrevivem<br/>a um reinício")]:::note
    end
    I1 -->|"C16 envia"| AMQP
    I2 -->|"C16 envia"| AMQP
    AMQP -->|"C17 entrega"| N1
    AMQP -->|"C17 entrega"| N2
    OP -->|"C20 observa"| MGMT
    SC -->|"C4 injeta mensagens de teste<br/>e conta as mensagens mortas"| MGMT
    AMQP --- VOL
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

O serviço `rabbitmq` do `docker-compose.yml` usa a imagem com o plugin de gestão já ativo. As credenciais vêm de `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` (por omissão `campus` / `campus_pass`) e, tal como no PostgreSQL, só são aplicadas no primeiro arranque, quando o volume está vazio. O *healthcheck* corre `rabbitmq-diagnostics -q ping` a cada 5 s, e os serviços que dependem do broker só arrancam quando ele responde.

As duas portas estão publicadas **apenas em `127.0.0.1`**: acessíveis a partir do próprio Windows, mas não de outras máquinas da rede. Dentro da rede Docker, os serviços usam o nome `rabbitmq` e a porta 5672.

| Quem | Protocolo e endereço | Ligações e canais | Para quê |
|---|---|---|---|
| Outbox Relay (2×) | AMQP `amqp://campus:campus_pass@rabbitmq:5672/` | 1 ligação simples + 1 canal em modo *confirm*, por réplica | Publicar eventos (C16) |
| Consumidor de notificações (2×) | AMQP, mesmo URL | 1 ligação robusta (reconecta sozinha) + 1 canal com `prefetch_count=1`, por réplica | Receber, confirmar e reencaminhar (C17/C18) |
| Scripts de demonstração | HTTP `http://localhost:15672/api/...` com Basic Auth | Sem ligação AMQP | Injetar duplicados e *poison pills*, contar mensagens na DLQ (C4) |
| Operador | Navegador em `http://localhost:15672` | — | Observar filas e mensagens (C20) |

Com tudo a funcionar, o separador *Connections* da interface de gestão mostra **4 ligações AMQP**. O `%2F` nos URLs da HTTP API é o nome do *virtual host* `/` codificado para URL. O *virtual host* é um espaço de nomes isolado dentro do broker, e o projeto usa só o que vem por omissão.

### 5.3 As peças do RabbitMQ

O RabbitMQ é um **intermediário de mensagens**: quem envia (produtor) não fala diretamente com quem recebe (consumidor). O produtor entrega a mensagem ao broker e segue com a sua vida; o broker guarda-a até um consumidor a ir buscar. O diagrama mostra as peças que uma mensagem atravessa, primeiro como numa central de correios e depois com os nomes reais do projeto. Cada peça de cima corresponde à peça de baixo na mesma posição.

```mermaid
flowchart LR
    subgraph REAL["O mesmo, com os nomes do projeto"]
        direction LR
        r1["<b>Outbox Relay</b><br/><i>produtor</i><br/>publica com a etiqueta<br/>incident.assigned"]:::svc --> r2{{"<b>campus.incidents</b><br/><i>exchange do tipo topic</i>"}}:::ex
        r2 -->|"<i>binding</i> incident.#"| r3[["<b>notifications.events.queue</b><br/><i>fila</i>"]]:::q
        r3 -->|"<i>deliver</i>"| r4["<b>notifications-service</b><br/><i>consumidor</i>"]:::svc
        r4 -.->|"<i>ack</i>"| r3
        r2 -.->|"<i>publisher confirm</i>"| r1
    end
    subgraph ANA["Analogia: uma central de correios"]
        direction LR
        a1["<b>Remetente</b><br/>escreve a carta e cola<br/>uma etiqueta com o assunto"]:::svc --> a2{{"<b>Balcão de triagem</b><br/>lê a etiqueta e decide<br/>em que caixa a carta fica"}}:::ex
        a2 -->|"regra da triagem:<br/>assunto começa por incident."| a3[["<b>Caixa de correio</b><br/>a carta espera aqui"]]:::q
        a3 -->|"o destinatário vai buscar"| a4["<b>Destinatário</b><br/>lê a carta e assina o recibo"]:::svc
        a4 -.->|"recibo assinado:<br/>a carta pode ser destruída"| a3
        a2 -.->|"aviso de receção"| a1
    end
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

| Peça | O que é | No projeto |
|---|---|---|
| **Ligação** (*connection*) | Uma ligação TCP ao broker, com utilizador e password | `amqp://campus:campus_pass@rabbitmq:5672/` |
| **Canal** (*channel*) | Uma "conversa" leve dentro da ligação; é no canal que se publica e consome | O relay abre o canal com *publisher confirms*; o consumidor define `prefetch_count=1` |
| **Exchange** | Recebe as mensagens e decide para que filas vão, conforme a *routing key*. **Não armazena** | `campus.incidents`, tipo `topic` |
| **Routing key** | Etiqueta da mensagem, escrita pelo produtor | O tipo do evento: `incident.created`, `incident.assigned`, … |
| **Binding** | Regra que liga uma exchange a uma fila com um padrão | `incident.#` liga a exchange à fila principal |
| **Fila** (*queue*) | Onde as mensagens **esperam** até alguém as consumir | `notifications.events.queue` (+ retry e DLQ) |
| **ACK** | Confirmação do consumidor: "processei, podes apagar" | Enviado só depois do `COMMIT` na `notifications-db` |

**Como a exchange `topic` decide.** A routing key é dividida em palavras separadas por pontos. No padrão do binding, `*` corresponde a exatamente uma palavra e `#` a zero ou mais palavras. O binding `incident.#` aceita qualquer routing key que comece por `incident.`:

| Routing key publicada | Corresponde a `incident.#`? | Resultado |
|---|---|---|
| `incident.created` | Sim | Vai para `notifications.events.queue` |
| `incident.status_updated` | Sim | Vai para `notifications.events.queue` |
| `user.created` | Não | Nenhuma fila recebe a mensagem e o broker descarta-a |

**Porque é que as mensagens não se perdem num reinício do broker.** São precisas três coisas ao mesmo tempo, e o projeto tem as três: a exchange e as filas são declaradas `durable` (a definição sobrevive), as mensagens são publicadas com `delivery_mode=PERSISTENT` (o conteúdo é escrito em disco) e a pasta de dados do RabbitMQ está no volume `rabbitmq_data`.

A secção 5.12 mostra onde ver cada uma destas peças na interface de gestão.

### 5.4 Inventário completo: 3 exchanges, 3 filas e os argumentos x-*

O projeto usa **três exchanges**, não duas. Duas são declaradas pelo código (`campus.incidents` e `campus.incidents.dlx`); a terceira é a **default exchange**, que existe sempre em qualquer RabbitMQ, não tem nome (`""`) e não precisa de ser declarada. Cada uma tem uma função diferente: a primeira recebe os eventos, a segunda recolhe as mensagens rejeitadas e a terceira serve para entregar uma mensagem diretamente numa fila pelo nome (é usada no retry).

```mermaid
flowchart LR
    E1{{"<b>campus.incidents</b><br/>distribuidor principal<br/>recebe todos os eventos"}}:::ex
    Q1[["<b>notifications.events.queue</b><br/>fila principal<br/>as 2 réplicas leem daqui"]]:::q
    E2{{"<b>campus.incidents.dlx</b><br/>distribuidor das<br/>mensagens mortas"}}:::ex
    Q3[["<b>notifications.dlq</b><br/>mensagens mortas<br/>ninguém lê daqui"]]:::dead
    E3{{"<b>default exchange</b><br/>não tem nome<br/>entrega direta: a etiqueta<br/>é o nome da fila"}}:::ex
    Q2[["<b>notifications.retry.queue</b><br/>sala de espera de 5 s<br/>ninguém lê daqui"]]:::wait

    E1 ==>|"1. eventos novos"| Q1
    Q1 -.->|"2. se uma mensagem<br/>morrer aqui, vai para"| E2
    E2 ==>|"3. guarda-a"| Q3
    E3 -->|"cópia para<br/>tentar outra vez"| Q2
    Q2 -.->|"passados 5 s,<br/>vai para"| E3
    E3 -->|"de volta à<br/>fila principal"| Q1
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler.** As setas grossas são as regras de triagem (*bindings*) escritas no código. As setas finas saem do distribuidor de entrega direta, que entrega numa fila pelo nome. As setas tracejadas mostram para onde vai uma mensagem quando **morre** numa fila: isso é configurado com os argumentos `x-dead-letter-*`, explicados logo a seguir.

#### Como ler os argumentos `x-dead-letter-exchange` e `x-dead-letter-routing-key`

Estas linhas parecem código, mas são só **duas instruções coladas na fila**. Lidas em conjunto, dizem: *"quando uma mensagem desta fila morrer, manda-a para aqui, com esta etiqueta"*. O diagrama separa cada pedaço do nome.

```mermaid
flowchart TB
    LINE["Na definição da <b>fila principal</b> está escrito:<br/><b>x-dead-letter-exchange = campus.incidents.dlx</b><br/><b>x-dead-letter-routing-key = dead</b>"]:::note
    LINE --> P1["<b>x-</b><br/>marca uma opção extra do RabbitMQ<br/>escrita na definição da fila"]:::svc
    LINE --> P2["<b>dead-letter</b><br/>mensagem morta:<br/>uma mensagem que esta fila<br/>deixou de querer"]:::dead
    LINE --> P3["<b>exchange = campus.incidents.dlx</b><br/>a que distribuidor<br/>a mensagem morta é entregue"]:::ex
    LINE --> P4["<b>routing-key = dead</b><br/>que etiqueta lhe é colada<br/>antes de ser entregue"]:::ex
    P1 --> TR
    P2 --> TR
    P3 --> TR
    P4 --> TR
    TR["<b>Em português:</b><br/>Se uma mensagem desta fila morrer,<br/>cola-lhe a etiqueta <b>dead</b><br/>e entrega-a ao distribuidor <b>campus.incidents.dlx</b>"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Quando é que uma mensagem "morre"?** Uma mensagem morta (*dead letter*) é uma mensagem que a fila deixou de querer. O RabbitMQ só olha para os argumentos `x-dead-letter-*` nesse momento. Se a fila não os tiver, a mensagem morta é simplesmente apagada.

```mermaid
flowchart LR
    subgraph CAUSAS["Uma mensagem morre quando..."]
        direction TB
        C1["o consumidor a rejeita<br/>e pede para não a devolver à fila<br/><i>nack com requeue=false</i>"]:::dead
        C2["acaba o prazo dela na fila<br/><i>x-message-ttl</i>"]:::wait
        C3["a fila está cheia<br/><i>x-max-length</i><br/>não é usado no projeto"]:::note
    end
    CAUSAS --> RULE{"A fila tem<br/>x-dead-letter-exchange?"}
    RULE -->|"não"| GONE["A mensagem é apagada<br/>e perde-se"]:::dead
    RULE -->|"sim"| SEND["O RabbitMQ reenvia-a sozinho:<br/>entrega-a ao distribuidor indicado<br/>com a etiqueta indicada"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Os dois sítios onde o projeto usa isto.** As duas filas usam o mesmo mecanismo, mas com objetivos opostos: na fila principal serve para **afastar** mensagens problemáticas; na fila de retry serve para **devolver** mensagens à fila principal depois de uma espera.

```mermaid
flowchart LR
    subgraph EX2["Exemplo 2: fila de retry (o prazo acaba)"]
        direction LR
        w1[["<b>fila de retry</b><br/>notifications.retry.queue<br/>prazo: 5000 ms"]]:::wait -->|"1. passam 5 s:<br/>a mensagem morre"| w2{{"<b>default exchange</b><br/>recebe-a com a etiqueta<br/>notifications.events.queue"}}:::ex
        w2 -->|"2. a etiqueta é o nome de uma fila:<br/>entrega direta"| w3[["<b>fila principal</b><br/>a mensagem é tentada outra vez"]]:::q
    end
    subgraph EX1["Exemplo 1: fila principal (uma mensagem é rejeitada)"]
        direction LR
        m1[["<b>fila principal</b><br/>notifications.events.queue"]]:::q -->|"1. o consumidor rejeita-a:<br/>a mensagem morre"| m2{{"<b>campus.incidents.dlx</b><br/>recebe-a com a etiqueta dead"}}:::ex
        m2 -->|"2. regra deste distribuidor:<br/>etiqueta dead vai para a DLQ"| m3[["<b>notifications.dlq</b><br/>fica guardada para análise"]]:::dead
    end
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

| Fila | O que está escrito | Em português |
|---|---|---|
| Fila principal | `x-dead-letter-exchange = campus.incidents.dlx` | Quando uma mensagem morrer aqui, entrega-a ao distribuidor `campus.incidents.dlx`. |
| | `x-dead-letter-routing-key = dead` | Cola-lhe a etiqueta `dead`. Esse distribuidor tem a regra "etiqueta `dead` vai para `notifications.dlq`", por isso a mensagem acaba na DLQ. |
| Fila de retry | `x-message-ttl = 5000` | Cada mensagem só pode ficar aqui 5000 milissegundos (5 s). Depois disso, morre. |
| | `x-dead-letter-exchange = ""` (vazio) | Quando morrer, entrega-a ao distribuidor sem nome, a *default exchange*, que entrega diretamente na fila cujo nome está na etiqueta. |
| | `x-dead-letter-routing-key = notifications.events.queue` | Cola-lhe a etiqueta `notifications.events.queue`, que é o nome da fila principal. Resultado: a mensagem volta à fila principal. |
| DLQ | (nenhum) | Não tem regras: as mensagens ficam lá até alguém as ver ou apagar. |

**Exchanges**

| Nome | Tipo | Declarada por | Quem publica nela | Para quê |
|---|---|---|---|---|
| `campus.incidents` | `topic`, durable | Outbox Relay (`_ensure_broker`) **e** `notifications-service` (`_setup_topology`) | Outbox Relay (C16); scripts de demo (C4) | Porta de entrada de todos os eventos de incidentes |
| `campus.incidents.dlx` | `direct`, durable | `notifications-service` | O próprio RabbitMQ, quando a fila principal rejeita uma mensagem | Encaminhar mensagens rejeitadas para a DLQ |
| `""` (default) | `direct`, pré-definida | Ninguém: existe sempre | `notifications-service` (cópias de retry); o RabbitMQ (quando o TTL da fila de retry expira) | Entregar numa fila pelo nome, sem binding explícito |

**Filas**

| Nome | Argumentos (ver tradução acima) | Consumidores | O que lá está |
|---|---|---|---|
| `notifications.events.queue` | `x-dead-letter-exchange = campus.incidents.dlx`, `x-dead-letter-routing-key = dead` | 2 (as duas réplicas) | Eventos à espera de serem processados |
| `notifications.retry.queue` | `x-message-ttl = 5000`, `x-dead-letter-exchange = ""`, `x-dead-letter-routing-key = notifications.events.queue` | 0, de propósito | Mensagens que falharam por erro transitório, à espera de nova tentativa |
| `notifications.dlq` | — | 0 | Mensagens que falharam definitivamente; análise manual |

**Bindings**

| Exchange | Fila | Chave | Origem |
|---|---|---|---|
| `campus.incidents` | `notifications.events.queue` | `incident.#` | `main_queue.bind(main_exchange, routing_key="incident.#")` |
| `campus.incidents.dlx` | `notifications.dlq` | `dead` | `dlq.bind(dlx, routing_key="dead")` |
| `""` (default) | cada uma das 3 filas | o nome da fila | Automático, feito pelo RabbitMQ |

**Porque é que o retry usa uma fila sem consumidores.** O RabbitMQ não tem uma operação "entrega daqui a 5 segundos". O projeto obtém esse atraso com dois mecanismos juntos: a fila de retry tem um **TTL** de 5 s e ninguém a consome, por isso as mensagens ficam lá até expirarem; quando expiram, o *dead-lettering* da fila envia-as pela default exchange de volta à fila principal. É um padrão conhecido (*TTL + DLX*) para implementar atrasos.

**Quem declara o quê, e porque é seguro declarar duas vezes.** Declarar uma exchange ou fila no RabbitMQ é **idempotente**: se já existir com os mesmos parâmetros, nada acontece. Por isso o relay e o consumidor podem ambos declarar `campus.incidents`, e as duas réplicas de notificações declaram as mesmas três filas sem conflito. Se os parâmetros fossem diferentes (por exemplo, uma réplica com outro TTL), o broker recusava a declaração com o erro `PRECONDITION_FAILED` e fechava o canal. O relay declara apenas a exchange; as filas e bindings são criados pelo `notifications-service` no arranque. Consequência: um evento publicado **antes** de o `notifications-service` alguma vez ter arrancado não teria fila de destino e seria descartado. Depois da primeira execução, a topologia fica guardada no volume do broker.

### 5.5 Porque há duas réplicas de notificações (Competing Consumers)

As duas réplicas existem pelos mesmos motivos das réplicas do `incidents-service` (secção 2.7): **mais capacidade** e **tolerância a falhas**. O ponto essencial é que **ambas consomem a mesma fila**. Isso não duplica nada: cada mensagem vai para **uma só** réplica.

```mermaid
flowchart LR
    subgraph NO["O que NÃO se quer aqui: 1 fila para cada réplica (publish/subscribe)"]
        direction LR
        EXb{{"campus.incidents"}}:::ex --> Qb1[["fila da réplica 1"]]:::q
        EXb --> Qb2[["fila da réplica 2"]]:::q
        Qb1 -->|"mensagens 1, 2, 3 ..."| Nb1["notifications-service-1"]:::svc
        Qb2 -->|"mensagens 1, 2, 3 ..."| Nb2["notifications-service-2"]:::svc
        Nb1 --> RB["Cada evento é tratado DUAS vezes:<br/>notificações em duplicado"]:::dead
        Nb2 --> RB
    end
    subgraph OK["O que o projeto faz: 1 fila partilhada pelas 2 réplicas (Competing Consumers)"]
        direction LR
        EXa{{"campus.incidents"}}:::ex --> Qa[["fila principal<br/>notifications.events.queue"]]:::q
        Qa -->|"mensagens 1, 3, 5 ..."| Na1["notifications-service-1"]:::svc
        Qa -->|"mensagens 2, 4, 6 ..."| Na2["notifications-service-2"]:::svc
        Na1 --> RA["Cada evento é tratado UMA vez<br/>e o trabalho é dividido"]:::q
        Na2 --> RA
    end
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como as duas réplicas acabam na mesma fila.** As duas correm o mesmo código e declaram a fila com o mesmo nome (`notifications.events.queue`). Como a declaração é idempotente, a segunda réplica não cria uma fila nova: junta-se como **segundo consumidor** da fila que já existe. Quem decide que mensagem vai para quem é o broker: distribui pelas réplicas que têm "espaço livre" segundo o `prefetch_count`.

**Quando é que o modelo de baixo estaria certo.** Uma fila por consumidor é o padrão *publish/subscribe*, usado quando **serviços diferentes** precisam todos do mesmo evento. Se amanhã existisse um `email-service`, ele teria a **sua própria fila** ligada a `campus.incidents`, e cada evento chegaria uma vez às notificações e uma vez aos emails. Dentro de cada serviço, as réplicas continuariam a competir pela fila desse serviço. É por isso que se usa uma exchange `topic` em vez de publicar diretamente numa fila: permite acrescentar destinatários sem mexer no produtor.

```mermaid
sequenceDiagram
    participant MQ as notifications.events.queue
    participant N1 as notifications-service-1
    participant N2 as notifications-service-2

    MQ->>N1: mensagem 1
    MQ->>N2: mensagem 2
    Note over N1,N2: prefetch_count = 1: cada réplica só recebe nova mensagem<br/>depois de confirmar (ack) a anterior
    N1->>MQ: ack 1
    MQ->>N1: mensagem 3
    N2->>MQ: ack 2
    MQ->>N2: mensagem 4
    Note over N2: se N2 for mais lenta, N1 recebe naturalmente mais mensagens
```

Cada notificação grava `processed_by_instance`, o que permite ver a distribuição em `GET /api/notifications/stats` (secção 5.15).

| Situação | Com 1 réplica | Com 2 réplicas (o projeto) |
|---|---|---|
| Ritmo de processamento | Uma mensagem de cada vez | Duas em paralelo |
| A réplica que está a processar morre | Nada é processado até ela voltar; as mensagens acumulam-se na fila | A outra continua; a mensagem em curso volta à fila e é processada pela outra (secção 5.9) |
| A mesma mensagem é entregue duas vezes | Absorvido por `UNIQUE(event_id)` | Igual: as duas réplicas gravam na mesma base, e a restrição vale para ambas |
| Acrescentar uma 3.ª réplica | — | Basta outro serviço no `docker-compose.yml` com outro `INSTANCE_ID`; no RabbitMQ não é preciso mudar nada (para o tráfego HTTP, é preciso acrescentá-la ao `upstream` do Nginx) |

### 5.6 A mensagem: routing key, propriedades, headers e corpo

Uma mensagem AMQP tem quatro partes, e cada uma é usada por alguém diferente:

```mermaid
flowchart LR
    subgraph MSG["Uma mensagem é como uma carta"]
        direction TB
        RK["<b>Etiqueta exterior</b> <i>routing key</i><br/>incident.assigned"]:::ex
        PR["<b>Dados do envelope</b> <i>propriedades</i><br/>número único da carta: message_id = event_id<br/>número do pedido original: correlation_id<br/>guardar em disco: delivery_mode = 2"]:::svc
        HD["<b>Carimbo</b> <i>header</i><br/>x-retry-count = 0"]:::wait
        BD["<b>A carta</b> <i>corpo</i><br/>JSON com os dados do incidente"]:::q
    end
    RK --> U1["O distribuidor só olha para isto<br/>para escolher a fila"]:::note
    PR --> U2["O RabbitMQ grava em disco;<br/>os logs seguem o pedido pelo correlation_id"]:::note
    HD --> U3["O notifications-service conta<br/>quantas vezes já tentou"]:::note
    BD --> U4["O notifications-service valida<br/>e guarda na base"]:::note
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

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

### 5.7 Topologia completa: todos os caminhos de uma mensagem

O diagrama junta todas as peças do inventário (secção 5.4) e mostra todos os caminhos que uma mensagem pode seguir. Cada seta tem a letra do caminho a que pertence (A a E), e a tabela descreve cada caminho passo a passo.

```mermaid
flowchart TB
    R["<b>Outbox Relay</b><br/>2 réplicas do incidents-service"]:::svc
    SCR["Scripts de demonstração"]:::svc
    EX{{"<b>Distribuidor principal</b><br/><i>campus.incidents</i>"}}:::ex
    LOST["<b>E. Descartada</b><br/>nenhuma fila quer esta etiqueta"]:::note
    Q[["<b>Fila principal</b><br/><i>notifications.events.queue</i>"]]:::q
    N["<b>notifications-service</b><br/>réplica 1 ou 2"]:::svc
    DB[("notifications-db")]:::note
    DEF{{"<b>Entrega direta</b><br/><i>default exchange</i>"}}:::ex
    RQ[["<b>Sala de espera de 5 s</b><br/><i>notifications.retry.queue</i>"]]:::wait
    DLX{{"<b>Distribuidor das mortas</b><br/><i>campus.incidents.dlx</i>"}}:::ex
    DLQ[["<b>Mensagens mortas</b><br/><i>notifications.dlq</i>"]]:::dead

    R -->|"publica com a etiqueta incident.*"| EX
    SCR -->|"mensagens de teste"| EX
    EX -->|"A. a etiqueta começa por incident."| Q
    EX -.->|"E. outra etiqueta,<br/>por exemplo user.created"| LOST
    Q -->|"entrega a uma réplica"| N
    N -->|"A. grava a notificação<br/>B. já existia: não grava"| DB
    N -->|"C. falhou, mas pode resultar mais tarde:<br/>envia uma cópia com tentativa + 1"| DEF
    DEF -->|"C. etiqueta = nome da sala de espera"| RQ
    RQ -->|"C. passados 5 s"| DEF
    DEF -->|"C. etiqueta = nome da fila principal"| Q
    N -->|"D. impossível, ou tentativas esgotadas:<br/>rejeita a mensagem"| Q
    Q -->|"D. a mensagem morre"| DLX
    DLX -->|"D. etiqueta dead"| DLQ
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```


| Caminho | Quando acontece | Percurso |
|---|---|---|
| **A. Normal** | Envelope válido e gravação bem-sucedida | `campus.incidents` → binding `incident.#` → `notifications.events.queue` → uma réplica → `INSERT` + `COMMIT` → `ack` → mensagem apagada |
| **B. Duplicado** | O `event_id` já está gravado | Igual ao normal, mas o `INSERT` viola `UNIQUE(event_id)` → `ack` sem gravar nada |
| **C. Retry** | Erro transitório (por exemplo, base em baixo) e `x-retry-count` menor que 3 | A réplica publica uma **cópia** com `x-retry-count + 1` na default exchange, com chave `notifications.retry.queue`, e faz `ack` do original → espera 5 s → o TTL expira → *dead-letter* pela default exchange com chave `notifications.events.queue` → de volta à fila principal |
| **D. Morte (DLQ)** | *Poison pill* (JSON inválido ou fora do esquema) ou `x-retry-count` já igual a 3 | A réplica faz `nack(requeue=false)` → *dead-letter* da fila principal para `campus.incidents.dlx` com chave `dead` → `notifications.dlq` |
| **E. Descartada** | A routing key não corresponde a nenhum binding (por exemplo `user.created`) | A exchange não encontra fila e a mensagem desaparece sem erro |

### 5.8 Ciclo de vida de uma mensagem no consumidor

```mermaid
sequenceDiagram
    autonumber
    participant MQ as Fila principal
    participant NS as notifications-service<br/>(réplica 1 ou 2)
    participant NDB as notifications-db
    participant RQ as Sala de espera<br/>(fila de retry)
    participant DLQ as Mensagens mortas<br/>(DLQ)

    MQ->>NS: entrega uma mensagem (uma de cada vez)
    NS->>NS: lê o JSON e verifica se tem o formato esperado

    alt Formato inválido (poison pill)
        NS->>MQ: rejeita sem devolver à fila (nack)
        MQ->>DLQ: vai logo para as mensagens mortas
    else Formato válido
        NS->>NDB: grava a notificação
        alt Gravou
            NDB-->>NS: OK
            NS->>MQ: confirma (ack): já pode apagar
        else Já existia uma com o mesmo event_id
            NDB-->>NS: duplicado
            Note over NS: não grava outra vez
            NS->>MQ: confirma (ack) na mesma
        else A base falhou e ainda há tentativas (menos de 3)
            NDB-->>NS: erro
            NS->>RQ: envia uma cópia com tentativa + 1
            NS->>MQ: confirma (ack) o original
            Note over RQ: espera 5 s
            RQ->>MQ: volta à fila principal
        else A base falhou e já não há tentativas
            NS->>MQ: rejeita sem devolver à fila (nack)
            MQ->>DLQ: vai para as mensagens mortas
        end
    end
```

### 5.9 ACK manual: o que acontece se uma réplica morrer a meio

O consumidor usa `no_ack=False`: a mensagem **só é apagada da fila quando o consumidor diz explicitamente que a processou**. Enquanto isso não acontece, o RabbitMQ guarda-a no estado *unacked* e associa-a à ligação de quem a recebeu.

```mermaid
sequenceDiagram
    autonumber
    participant Q as Fila principal
    participant N1 as notifications-service-1
    participant N2 as notifications-service-2
    participant DB as notifications-db

    Q->>N1: entrega a mensagem M (fica "em mãos" de N1: unacked)
    Note over Q,N1: N1 não recebe mais nada até responder (prefetch 1)
    N1->>DB: começa a gravar
    Note over N1: o contentor morre antes de confirmar
    N1--xQ: a ligação cai
    Q->>Q: M volta à fila, marcada como "reentregue"
    Q->>N2: entrega a mensagem M
    N2->>DB: grava a notificação
    DB-->>N2: OK
    N2->>Q: confirma (ack): M é finalmente apagada
    Note over N1,DB: Se N1 já tivesse gravado antes de morrer,<br/>N2 via que o event_id já existia e só confirmava.<br/>Resultado: exatamente uma notificação em qualquer caso.
```

**Porque é que o ACK é enviado depois do `COMMIT` e não antes.** Se o consumidor confirmasse logo ao receber (*auto-ack*) e morresse antes de gravar, a mensagem já tinha sido apagada e a notificação perdia-se para sempre. Confirmando só depois de gravar, o pior caso passa a ser **receber duas vezes** (semântica *at-least-once*), e esse caso é resolvido pela restrição `UNIQUE(event_id)`. Juntas, as duas técnicas dão o efeito de "processar exatamente uma vez".

**Porque é que `prefetch_count=1`.** Sem limite, o RabbitMQ empurrava logo todas as mensagens disponíveis para a primeira réplica que se ligasse, e a outra ficava parada. Com `prefetch=1`, cada réplica só tem uma mensagem em mãos de cada vez, e a próxima mensagem vai para quem acabar primeiro. Uma réplica mais rápida processa naturalmente mais mensagens.

### 5.10 Linha temporal de um erro transitório: retry até à DLQ

Quando gravar na base falha por um motivo que pode passar sozinho (base momentaneamente em baixo), o consumidor não desiste logo: reenvia a mensagem para a fila de retry, onde ela espera 5 segundos e depois volta à fila principal. O cabeçalho `x-retry-count` conta as tentativas. Com `NOTIFICATION_MAX_RETRIES=3`, há **4 tentativas no total** ao longo de cerca de 15 segundos.

```mermaid
sequenceDiagram
    autonumber
    participant Q as Fila principal
    participant N as notifications-service
    participant DB as notifications-db
    participant RQ as Fila de retry<br/>TTL 5 s
    participant DLQ as notifications.dlq

    Note over Q,DLQ: t = 0 s, x-retry-count = 0
    Q->>N: entrega
    N->>DB: INSERT
    DB--xN: erro (base indisponível)
    N->>RQ: publica cópia com x-retry-count = 1
    N->>Q: ack do original
    Note over RQ: espera 5 s, o TTL expira
    RQ->>Q: dead-letter de volta à fila principal
    Note over Q,DLQ: t ≈ 5 s, x-retry-count = 1
    Q->>N: entrega
    N->>DB: INSERT
    DB--xN: erro
    N->>RQ: cópia com x-retry-count = 2
    Note over Q,DLQ: t ≈ 10 s, x-retry-count = 2, nova falha, cópia com 3
    RQ->>Q: volta passados 5 s
    Note over Q,DLQ: t ≈ 15 s, x-retry-count = 3
    Q->>N: entrega
    N->>DB: INSERT
    DB--xN: erro
    N->>Q: nack(requeue=false), retries esgotados
    Q->>DLQ: dead-letter (routing key dead)
    Note over DLQ: fica guardada para análise manual
```

Se a base recuperar a meio (por exemplo antes da 3.ª tentativa), o `INSERT` tem sucesso, é feito o ACK e a mensagem sai do ciclo normalmente. Uma **poison pill** (mensagem com JSON inválido ou que não respeita o esquema do envelope) não passa por este ciclo: como nunca vai ficar válida por mais que se tente, vai **diretamente** para a DLQ na primeira entrega. Para ver o que está na DLQ: interface de gestão, *Queues*, `notifications.dlq`, *Get messages*.

### 5.11 Ligação e recuperação

```mermaid
stateDiagram-v2
    state "Consumidor do notifications-service: religa sozinho" as CONS {
        state "A ligar ao RabbitMQ" as Lig
        state "Espera 3 s" as Esp
        state "A receber mensagens" as Rec
        state "A religar (feito pela biblioteca)" as Rel
        [*] --> Lig
        Lig --> Rec : ligou, criou as filas e começou a ouvir
        Lig --> Esp : o RabbitMQ não responde
        Esp --> Lig
        Rec --> Rel : o RabbitMQ caiu
        Rel --> Rec : o RabbitMQ voltou
    }
```

```mermaid
stateDiagram-v2
    state "Outbox Relay do incidents-service" as REL {
        state "Ligado: publica os eventos" as On
        state "Desligado: os eventos esperam na base (PENDING)" as Off
        [*] --> On : RabbitMQ disponível no arranque
        [*] --> Off : RabbitMQ indisponível no arranque
        On --> Off : erro ao publicar
        Off --> Off : tenta de novo a cada 0,5 s
        Off --> On : conseguiu ligar
    }
```

| Componente | Comportamento em falha do broker | Probe |
| :--- | :--- | :--- |
| Outbox Relay (C16) | Os eventos ficam `PENDING` na BD; nova tentativa de ligação a cada ciclo (0,5 s) | `incidents /health/ready` devolve `200` com `status=degraded` |
| Consumidor (C17/C18) | Reconexão automática da biblioteca; se a ligação inicial falhar, nova tentativa a cada 3 s | `notifications /health/ready` devolve `503`; `/health/live` mantém `200` |

### 5.12 Ver tudo na interface de gestão

Tudo o que este capítulo descreve pode ser observado ao vivo em `http://localhost:15672` (utilizador `campus`, password `campus_pass`). É a forma mais convincente de o mostrar numa defesa.

```mermaid
flowchart TB
    UI["http://localhost:15672<br/>login campus / campus_pass"] --> OV["Overview<br/>total de mensagens Ready / Unacked<br/>e taxas de publicação e entrega por segundo"]
    UI --> CN["Connections<br/>4 ligações AMQP:<br/>2 Outbox Relays + 2 consumidores"]
    UI --> CH["Channels<br/>consumidores com prefetch 1,<br/>relays em modo confirm"]
    UI --> EXT["Exchanges<br/>campus.incidents e campus.incidents.dlx<br/>(e as amq.* que o RabbitMQ cria sempre)"]
    UI --> QT["Queues<br/>as 3 filas do projeto"]
    EXT --> ED["Detalhe de uma exchange<br/>bindings e Publish message"]
    QT --> QD["Detalhe de uma fila<br/>Ready, Unacked, Total, Consumers,<br/>argumentos x-*, bindings,<br/>Get messages"]
```

| Experiência | Onde olhar | O que se deve ver |
|---|---|---|
| Sistema parado, sem tráfego | *Queues* | `notifications.events.queue` com 0 mensagens e **2 consumidores**; as outras duas filas com 0 consumidores |
| Criar vários incidentes | *Overview* | Picos nos gráficos de *Publish* e *Deliver*; a fila volta logo a 0 |
| Parar as duas réplicas de notificações (`docker compose stop notifications-service-1 notifications-service-2`) e criar incidentes | *Queues* | A fila principal acumula mensagens *Ready* e fica com 0 consumidores; ao reiniciar as réplicas, esvazia |
| Poison pill (`demo_fault_tolerance.py`, cenário C) | *Queues* → `notifications.dlq` → *Get messages* | Uma mensagem com o corpo inválido |
| Retry | *Queues* → `notifications.retry.queue` | Uma mensagem durante cerca de 5 s de cada vez |
| Ver argumentos e bindings | Detalhe de `notifications.events.queue` | `x-dead-letter-exchange`, `x-dead-letter-routing-key` e o binding `incident.#` |

Os scripts de demonstração usam a mesma interface, mas pela **HTTP API** (C4): `rmq_publish` faz `POST /api/exchanges/%2F/campus.incidents/publish` e verifica o campo `routed: true` da resposta (prova de que a exchange encontrou uma fila); `rmq_queue_messages` faz `GET /api/queues/%2F/notifications.dlq` e lê o número de mensagens.

### 5.13 Por dentro do notifications-service

Cada réplica é **um só processo** (`uvicorn`) com um *event loop* `asyncio`. Dentro dele correm em paralelo duas coisas independentes que partilham o mesmo pool de ligações à base: o **consumidor AMQP** (escreve notificações) e a **API HTTP** (lê notificações).

```mermaid
flowchart TB
    subgraph CT["Uma réplica do notifications-service: 1 programa a fazer 2 trabalhos ao mesmo tempo"]
        LS["<b>Arranque</b> <i>lifespan em main.py</i><br/>1. cria a tabela notifications, se não existir<br/>2. vai buscar a chave pública para validar tokens<br/>3. põe o consumidor a correr em segundo plano"]:::note
        subgraph W["Trabalho 1: receber eventos e gravar notificações (consumer.py)"]
            T["Ouve a fila principal<br/>e religa sozinho se o RabbitMQ cair"]:::svc
            H["Para cada mensagem:<br/>valida, escreve a frase, grava<br/>e depois confirma, reenvia ou rejeita"]:::svc
            T --> H
        end
        subgraph R["Trabalho 2: responder a pedidos HTTP (routes.py)"]
            A["Verifica o token<br/>assinatura RS256"]:::svc
            E1["GET /<br/>lista de notificações"]:::svc
            E2["GET /{id}<br/>uma notificação"]:::svc
            E3["GET /stats<br/>contadores, só ADMIN e TECHNICIAN"]:::svc
            E4["GET /health/live e /health/ready<br/>estou vivo? estou pronto?"]:::svc
            A --> E1
            A --> E2
            A --> E3
        end
        POOL["Ligações à base, partilhadas<br/>pelos dois trabalhos"]:::note
        LS --> T
        H --> POOL
        E1 --> POOL
        E2 --> POOL
        E3 --> POOL
    end
    MQ[["RabbitMQ<br/>fila principal"]]:::q -->|"C17 entrega mensagens"| T
    H -->|"C18 ack, retry ou DLQ"| MQ
    NG["Nginx<br/>pedidos dos utilizadores"]:::svc -->|"C9"| A
    NG -->|"C9"| E4
    POOL -->|"C15"| NDB[("notifications-db")]:::note
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** No arranque, o `lifespan` prepara a base, tenta carregar a chave pública do `users-service` e lança o consumidor como **tarefa em segundo plano**. A partir daí, a tarefa do consumidor vive de forma independente: se o RabbitMQ cair, ela tenta religar a cada 3 segundos, enquanto a API HTTP continua a responder com o que já está na base. É por isso que existem duas sondas de saúde: `/health/live` diz "o processo está vivo" (o Docker só o reinicia se isto falhar) e `/health/ready` diz "estou ligado à base e ao broker" (devolve `503` se o consumidor estiver desligado).

**O serviço não envia emails.** Cada notificação é registada na base com `channel = SYSTEM_LOG`. Num sistema real, seria aqui que se ligaria um envio de email ou *push*; a arquitetura (evento, fila, consumidor idempotente) mantinha-se igual.

### 5.14 Do evento à notificação gravada

```mermaid
flowchart LR
    EV["Envelope validado<br/>IncidentEventEnvelope"] --> T{"event_type"}
    T -->|"incident.created"| A["Destinatário: reporter_id<br/>papel CAMPUS_USER<br/>Texto: [prioridade] Novo incidente<br/>registado em local: título"]
    T -->|"incident.assigned"| B["Destinatário: assigned_technician_id<br/>papel TECHNICIAN<br/>Texto: Incidente atribuído ao técnico<br/>por papel do ator"]
    T -->|"incident.status_updated"| C["Destinatário: reporter_id<br/>Texto: atualizado de estado anterior<br/>para estado novo (versão n)"]
    T -->|"incident.closed"| D["Destinatário: reporter_id<br/>Texto: foi ENCERRADO<br/>+ notas de resolução"]
    A --> ROW
    B --> ROW
    C --> ROW
    D --> ROW
    ROW["Linha na tabela notifications<br/>event_id UNIQUE, incident_id, incident_version,<br/>event_type, recipient_id, recipient_role,<br/>channel SYSTEM_LOG, message, payload JSONB,<br/>correlation_id, processed_by_instance,<br/>occurred_at, processed_at"]
```

A função `_format_notification` decide **quem** deve ser avisado e escreve uma frase legível. Quem reportou o incidente é avisado da criação, das mudanças de estado e do fecho; o técnico é avisado quando lhe atribuem um incidente. Algumas colunas merecem destaque:

| Coluna | Para que serve |
|---|---|
| `event_id` (UNIQUE) | Chave de idempotência: o mesmo evento nunca gera duas linhas |
| `incident_version` | Permite reconstruir a ordem lógica dos acontecimentos, mesmo que as mensagens cheguem fora de ordem |
| `payload` (JSONB) | O envelope original completo, para auditoria e para filtrar por `reporter_id` |
| `correlation_id` | O mesmo ID do pedido HTTP que originou o evento: liga a notificação aos logs do Nginx e do `incidents-service` |
| `processed_by_instance` | Que réplica processou o evento: é a prova da distribuição *Competing Consumers* |
| `occurred_at` / `processed_at` | Quando o evento aconteceu e quando foi processado: a diferença é a latência assíncrona |

### 5.15 Consultar notificações: quem vê o quê

```mermaid
flowchart TB
    REQ["GET /api/notifications<br/>parâmetros opcionais: incident_id, event_type,<br/>processed_by_instance, limit, offset"] --> AUTH{"Token válido?"}
    AUTH -->|"não"| E401["401 MISSING_AUTH_TOKEN,<br/>INVALID_TOKEN ou TOKEN_EXPIRED"]
    AUTH -->|"sim"| ROLE{"Papel no token"}
    ROLE -->|"CAMPUS_USER"| F1["Filtro SQL obrigatório:<br/>recipient_id = o próprio utilizador<br/>OU payload.data.reporter_id = o próprio"]
    ROLE -->|"TECHNICIAN ou ADMIN"| F2["Sem filtro de dono:<br/>vê todo o campus"]
    F1 --> OPT["Junta os filtros opcionais pedidos"]
    F2 --> OPT
    OPT --> ORD{"incident_id indicado?"}
    ORD -->|"sim"| O1["ORDER BY incident_version, occurred_at<br/>história do incidente pela ordem lógica"]
    ORD -->|"não"| O2["ORDER BY processed_at DESC<br/>mais recentes primeiro"]
    O1 --> PAG["SELECT count(*) para o total<br/>+ OFFSET e LIMIT (máximo 500)"]
    O2 --> PAG
    PAG --> RES["200 com items, total, limit, offset"]
```

O filtro por papel é aplicado **na própria consulta SQL**, não depois de ler os dados: um `CAMPUS_USER` nunca recebe linhas de outras pessoas, mesmo que tente passar outro `incident_id`. O endpoint `GET /api/notifications/stats` (só `ADMIN` e `TECHNICIAN`) agrega a tabela inteira por réplica e por tipo de evento e junta contadores da réplica que respondeu. É o endpoint usado na demonstração de escalabilidade:

```json
{
  "total_notifications": 100,
  "by_instance": { "notifications-service-1": 51, "notifications-service-2": 49 },
  "by_event_type": { "incident.created": 40, "incident.assigned": 30, "incident.status_updated": 20, "incident.closed": 10 },
  "this_instance_runtime": {
    "instance_id": "notifications-service-2",
    "consumer_connected": true,
    "processed_since_start": 49,
    "duplicates_ignored": 0,
    "retried_count": 0,
    "dlq_routed_count": 0
  }
}
```

Os números acima são um exemplo. `by_instance` vem da base (todas as réplicas, desde sempre); `this_instance_runtime` vem da memória da réplica que respondeu e volta a zero quando ela reinicia.

### 5.16 Garantias e notas para a defesa

| Garantia | Como é obtida |
|---|---|
| Uma mensagem aceite pelo broker não se perde se ele reiniciar | Exchange e filas `durable`, mensagens `PERSISTENT`, volume `rabbitmq_data` |
| O produtor sabe que o broker guardou a mensagem | *Publisher confirms* no canal do Outbox Relay |
| Uma mensagem não se perde se o consumidor morrer | ACK manual, enviado só depois do `COMMIT` |
| Não há notificações duplicadas | `UNIQUE(event_id)` na `notifications-db` |
| Erros temporários resolvem-se sozinhos | Fila de retry com TTL de 5 s, até 3 retries |
| Uma mensagem impossível de processar não bloqueia a fila | `nack(requeue=false)` para a DLQ |
| O trabalho é dividido entre réplicas | Fila partilhada, `prefetch_count=1` |

**Notas para a defesa:**
- A semântica de entrega é **at-least-once**: pode haver duplicados (por exemplo, se o relay publicar e falhar antes do `COMMIT`), que são absorvidos pelo `UNIQUE(event_id)`.
- A **ordem de entrega não é garantida** (2 relays, 2 consumidores e a fila de retry). A ordem lógica é reconstruída na leitura: `GET /api/notifications?incident_id=…` ordena por `incident_version`.
- Como as filas são declaradas pelo consumidor, um evento publicado antes de o `notifications-service` ter arrancado pela primeira vez não teria fila de destino. Depois da primeira execução, a topologia persiste no volume do broker.

---

## 6. Transactional Outbox e ciclo de vida do incidente

O padrão **Transactional Outbox** resolve o problema do *dual write* (gravar na BD **e** publicar no broker não é atómico). O `incidents-service` grava a mutação e o evento na **mesma transação** (C14). Um processo em segundo plano, o **Outbox Relay** (que corre dentro de cada réplica), lê os eventos pendentes e publica-os no RabbitMQ (C16).

### 6.0 Apresentação: porquê, comunicações e escolhas

**Porque existe o Outbox.** Quando um incidente muda, o `incidents-service` tem de fazer **duas** coisas: gravar a mudança na `incidents-db` e publicar o evento no RabbitMQ. São dois sistemas diferentes e não há uma transação que cubra ambos. Se a segunda falhar depois da primeira, alguém fica sem notificação. O padrão **Transactional Outbox** resolve isto: o evento é gravado **na mesma base e na mesma transação** que a mudança, e um processo separado (o Outbox Relay) entrega-o ao broker depois.

```mermaid
flowchart LR
    P1["Gravar na base e publicar no broker<br/>não é atómico: um pode falhar sem o outro"]:::dead -->|"escolha"| E1["<b>Transactional Outbox</b><br/>incidente + evento na mesma transação<br/><i>C14</i>"]:::ex -->|"resultado"| R1["Ou ficam gravados os dois,<br/>ou nenhum"]:::q
    P2["O broker pode estar em baixo<br/>no momento da mudança"]:::dead -->|"escolha"| E2["<b>Outbox Relay</b> em segundo plano<br/>publica a cada 0,5 s<br/><i>C16</i>"]:::ex -->|"resultado"| R2["O pedido do utilizador nunca espera<br/>pelo broker e nada se perde"]:::q
    P3["Duas réplicas do relay podem pegar<br/>no mesmo evento"]:::dead -->|"escolha"| E3["<b>SELECT ... FOR UPDATE SKIP LOCKED</b>"]:::ex -->|"resultado"| R3["Cada evento é publicado<br/>por uma só réplica"]:::q
    P4["Saber se o broker guardou mesmo<br/>a mensagem"]:::dead -->|"escolha"| E4["<b>Publisher confirms</b><br/>só depois se marca PUBLISHED"]:::ex -->|"resultado"| R4["Um evento só sai do Outbox<br/>quando o broker confirma"]:::q
    P5["Um incidente não pode saltar estados<br/>nem ser alterado por duas pessoas ao mesmo tempo"]:::dead -->|"escolha"| E5["<b>Máquina de estados + versão</b><br/>OPEN, ASSIGNED, IN_PROGRESS, RESOLVED, CLOSED"]:::ex -->|"resultado"| R5["Só transições válidas;<br/>conflitos dão 409"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** O requisito funcional 9 exige um evento por cada criação, atribuição, atualização e encerramento. O Outbox garante que esse evento **existe sempre** que a mudança existe. Os requisitos funcionais 6 a 8 (atribuir, atualizar e encerrar) são as transições da máquina de estados. O requisito 4.2.5 (coordenação) é cumprido pelo controlo de versões; o 4.2.6 (tolerância a falhas) pelo reenvio automático dos eventos pendentes.

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C2 + C8 | Navegador → Nginx → `incidents-service` | Pedir a mudança (`POST`, `PATCH` com `If-Match`) |
| C14 | `incidents-service` → `incidents-db` | Gravar o incidente e a linha em `outbox_events` na mesma transação; o relay lê as linhas `PENDING` |
| C16 | Outbox Relay → RabbitMQ | Publicar o evento com confirmação |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| Transactional Outbox | Publicar logo a seguir ao `COMMIT`; transações distribuídas (2PC) | Publicar a seguir ao `COMMIT` perde o evento se o processo morrer entre os dois passos. O 2PC não é suportado pelo RabbitMQ e bloquearia os dois sistemas |
| Relay dentro de cada réplica (sondagem a cada 0,5 s) | Um serviço relay à parte; *Change Data Capture* (Debezium) | Não há mais nenhum contentor para gerir. Com `SKIP LOCKED`, as duas réplicas partilham o trabalho. O CDC exigiria Kafka Connect |
| Entrega *at-least-once* + idempotência no consumidor | Tentar *exactly-once* | O *exactly-once* entre base e broker não é possível de forma simples. Um duplicado ocasional é absorvido pelo `UNIQUE(event_id)` |
| Controlo otimista com `If-Match` | Último a escrever ganha | O último a escrever apagaria em silêncio a decisão do outro. Com versões, o segundo recebe `409` e vê o estado atual |

**O que acontece quando algo falha.** Com o RabbitMQ em baixo, os eventos ficam `PENDING` e o `attempts` vai aumentando. Quando o broker volta, são publicados (experiência na secção 6.8). Se o relay morrer depois de publicar mas antes de marcar `PUBLISHED`, o evento é publicado outra vez, e o consumidor ignora a cópia.

**Onde está no código.** `services/incidents_service/app/routes.py` (mutação e evento na mesma transação), `models.py` (tabelas `incidents` e `outbox_events`), `outbox_relay.py` (ciclo de publicação) e `state_machine.py` (transições).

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

### 6.6 Porque não publicar diretamente? O problema do *dual write*

O `incidents-service` tem de fazer duas coisas quando um incidente muda: **gravar na base** e **avisar o RabbitMQ**. São dois sistemas diferentes, e não existe uma transação que abranja os dois. O diagrama compara o que pode correr mal sem Outbox com o que acontece com Outbox.

```mermaid
flowchart TB
    subgraph SEM["Sem Outbox: duas operações separadas"]
        direction TB
        A1["1. UPDATE incidents + COMMIT"] --> A2["2. publish no RabbitMQ"]
        A2 -.->|"o broker está em baixo<br/>ou o contentor morre aqui"| X1["Incidente mudou,<br/>mas ninguém é notificado:<br/>evento PERDIDO"]
        B1["1. publish no RabbitMQ"] --> B2["2. UPDATE incidents + COMMIT"]
        B2 -.->|"o COMMIT falha<br/>(por exemplo conflito de versão)"| X2["Notificação de uma mudança<br/>que nunca aconteceu:<br/>evento FANTASMA"]
    end

    subgraph COM["Com Outbox: uma transação + relay"]
        direction TB
        C1["BEGIN"] --> C2["UPDATE incidents"] --> C3["INSERT outbox_events<br/>status PENDING"] --> C4["COMMIT<br/>tudo ou nada"]
        C4 --> C5["Outbox Relay lê o PENDING,<br/>publica e marca PUBLISHED"]
        C4 -.->|"o broker está em baixo"| C6["O evento espera PENDING na base<br/>e é publicado quando o broker voltar"]
    end
```

**A ideia central.** Em vez de falar com o RabbitMQ durante o pedido, o serviço escreve o evento **numa tabela da sua própria base** (`outbox_events`), **dentro da mesma transação** que altera o incidente. O PostgreSQL garante que ou ficam gravados os dois, ou nenhum. Assim deixa de ser possível ter um incidente alterado sem evento, ou um evento sem alteração. A publicação no RabbitMQ passa a ser um trabalho separado, feito em segundo plano pelo **Outbox Relay**, que pode tentar as vezes que forem precisas.

**O que o cliente ganha.** O pedido HTTP responde assim que o `COMMIT` termina, sem esperar pelo RabbitMQ. Se o broker estiver em baixo, o cliente nem dá por isso: recebe `200` e a notificação aparece mais tarde, quando o broker voltar.

### 6.7 O ciclo interno do Outbox Relay

Cada réplica do `incidents-service` corre o seu próprio relay, como **tarefa asyncio em segundo plano** lançada no arranque (`outbox_relay.start()` no `lifespan`). O diagrama mostra o que essa tarefa faz em ciclo, até o serviço ser parado.

```mermaid
flowchart TB
    S["lifespan arranca outbox_relay.start()<br/>tarefa asyncio em cada réplica"] --> E0["Tenta ligar ao RabbitMQ<br/>se falhar, regista aviso e continua"]
    E0 --> L{"Foi pedida paragem?"}
    L -->|"sim"| END["Fecha a ligação e termina"]
    L -->|"não"| SEL

    subgraph TX["_process_batch: tudo dentro de uma transação"]
        SEL["SELECT eventos PENDING ORDER BY id LIMIT 20<br/>FOR UPDATE SKIP LOCKED"] --> HAS{"Encontrou eventos?"}
        HAS -->|"não"| R0["devolve 0"]
        HAS -->|"sim"| EB{"_ensure_broker:<br/>ligação ao broker OK?"}
        EB -->|"não"| FAIL["attempts + 1, last_error<br/>COMMIT, eventos continuam PENDING"]
        EB -->|"sim"| PUB["Para cada evento, por ordem de id:<br/>publish persistente e espera<br/>o confirm do broker (até 5 s)"]
        PUB -->|"confirm recebido"| OK["status PUBLISHED<br/>published_at = agora"]
        OK -->|"próximo evento"| PUB
        PUB -->|"erro"| ERR["last_error, fecha a ligação,<br/>interrompe o lote"]
        OK -->|"lote terminado"| CM["COMMIT<br/>liberta os locks das linhas"]
        ERR --> CM
    end

    R0 --> PR
    FAIL --> PR
    CM --> PR{"Passaram 300 s<br/>desde a última limpeza?"}
    PR -->|"sim"| DEL["DELETE dos PUBLISHED<br/>com mais de 24 h"]
    PR -->|"não"| ZZ
    DEL --> ZZ{"Publicou algum evento<br/>neste ciclo?"}
    ZZ -->|"sim: pode haver mais"| L
    ZZ -->|"não"| SL["Dorme 0,5 s<br/>e tenta religar se a ligação caiu"]
    SL --> L
```

**Detalhes que explicam o comportamento:**

- **Lote de 20 com `FOR UPDATE SKIP LOCKED`.** O `SELECT` bloqueia as linhas que leu até ao `COMMIT`. Se a outra réplica fizer o mesmo `SELECT` ao mesmo tempo, o `SKIP LOCKED` faz com que ela **salte** essas linhas e apanhe as 20 seguintes, em vez de ficar à espera. Os dois relays trabalham em paralelo sem nunca publicar o mesmo evento ao mesmo tempo.
- **O estado só muda depois do *publisher confirm*.** O relay só marca `PUBLISHED` quando o RabbitMQ confirma que guardou a mensagem. Se o broker não confirmar, o evento fica `PENDING` e será tentado no ciclo seguinte.
- **Um erro interrompe o lote.** Os eventos seguintes não são tentados nesse ciclo, para não os publicar fora de ordem nem insistir num broker que acabou de falhar.
- **Latência.** Sem eventos pendentes, o relay dorme 0,5 s entre verificações; por isso um evento novo é publicado, no máximo, cerca de meio segundo depois do `COMMIT`. Quando há muitos eventos, os ciclos encadeiam-se sem pausa.
- **Limpeza.** De 5 em 5 minutos, os eventos `PUBLISHED` com mais de 24 horas são apagados, para a tabela não crescer sem limite.

### 6.8 Experiência: ver o Outbox a segurar eventos com o broker em baixo

Esta experiência mostra o Outbox a funcionar e pode ser feita na defesa com os comandos da secção 3.11.

```mermaid
sequenceDiagram
    autonumber
    actor D as Você
    participant MQ as campus-rabbitmq
    participant API as Nginx + incidents-service
    participant IDB as incidents-db (psql)
    participant NS as notifications-service

    D->>MQ: docker stop campus-rabbitmq
    D->>API: POST /api/incidents (criar incidente)
    API-->>D: 201 Created (o cliente não sente a falha)
    D->>IDB: SELECT status, count(*) FROM outbox_events GROUP BY status
    IDB-->>D: PENDING = 1 (attempts e last_error a crescer)
    Note over API: o relay tenta a cada 0,5 s e falha
    D->>MQ: docker start campus-rabbitmq
    Note over API,MQ: no ciclo seguinte o relay religa e publica
    API->>MQ: publish + confirm
    MQ->>NS: entrega a mensagem
    D->>IDB: a mesma consulta
    IDB-->>D: PUBLISHED = 1, PENDING = 0
    D->>API: GET /api/notifications?incident_id=...
    API-->>D: a notificação aparece (com atraso, mas sem perda)
```

O que a experiência prova: durante a falha do broker **nenhum pedido falhou e nenhum evento se perdeu**. Os eventos ficaram guardados na base, e o campo `attempts` mostra quantas vezes o relay tentou. Quando o broker voltou, tudo foi entregue.

### 6.9 Visão completa: Outbox + RabbitMQ, do pedido à notificação

Este diagrama junta num só fluxo tudo o que as secções 5 e 6 explicam em separado. Segue **um único evento** (`A1`, a atribuição do incidente 42 ao técnico T7) desde o clique do administrador até à notificação gravada, e mostra o estado das tabelas e da fila em cada momento. As três cores correspondem às três fases, que acontecem em **momentos diferentes** e são feitas por **processos diferentes**.

```mermaid
sequenceDiagram
    autonumber
    actor C as Admin
    participant N as Nginx
    participant I as incidents-service-2<br/>(API)
    participant IDB as incidents-db<br/>incidents + outbox_events
    participant R as Outbox Relay<br/>(incidents-service-1)
    participant EX as Exchange<br/>campus.incidents
    participant Q as Fila<br/>notifications.events.queue
    participant NS as notifications-service-1
    participant NDB as notifications-db

    rect rgba(127,182,200,0.18)
    Note over C,IDB: FASE 1 · pedido HTTP e transação atómica (síncrona: o cliente espera)
    C->>N: POST /api/incidents/42/assign<br/>If-Match "1", technician_id T7
    N->>I: Round-Robin escolhe a réplica 2
    I->>IDB: BEGIN
    I->>IDB: UPDATE incidents SET status ASSIGNED, version 2<br/>WHERE id 42 AND version 1
    IDB-->>I: 1 linha alterada (ainda invisível para os outros)
    I->>IDB: INSERT outbox_events<br/>event_id A1, incident.assigned, payload JSONB, PENDING
    I->>IDB: COMMIT
    Note over IDB: incidents 42 = ASSIGNED v2<br/>outbox A1 = PENDING, attempts 0
    I-->>N: 200 + ETag "2"
    N-->>C: 200 (o RabbitMQ ainda nem foi contactado)
    end

    rect rgba(168,85,27,0.12)
    Note over IDB,Q: FASE 2 · Outbox Relay (assíncrona, até 0,5 s depois, noutra réplica)
    R->>IDB: BEGIN, SELECT PENDING ORDER BY id LIMIT 20<br/>FOR UPDATE SKIP LOCKED
    IDB-->>R: A1 (linha bloqueada por este relay)
    R->>EX: basic.publish, routing key incident.assigned<br/>persistent, message_id A1, x-retry-count 0
    EX->>Q: o binding incident.# corresponde: copia para a fila
    Note over Q: A1 gravada em disco, estado ready
    EX-->>R: publisher confirm
    R->>IDB: UPDATE A1 SET PUBLISHED, published_at, attempts 1
    R->>IDB: COMMIT (liberta o lock da linha)
    end

    rect rgba(214,18,126,0.08)
    Note over Q,NDB: FASE 3 · consumo (Competing Consumers, prefetch 1, ACK manual)
    Q->>NS: deliver A1 (estado unacked, preso a esta ligação)
    NS->>NS: json.loads + validação Pydantic do envelope
    NS->>NS: _format_notification: destinatário T7 (TECHNICIAN)
    NS->>NDB: INSERT notifications<br/>event_id A1 UNIQUE, processed_by_instance notifications-service-1
    NS->>NDB: COMMIT
    NS->>Q: basic.ack
    Note over Q: A1 apagada da fila
    end

    Note over IDB: 24 h depois, a limpeza periódica do relay apaga A1 de outbox_events
```

**As três fases, e porque estão separadas:**

1. **Fase 1, transação (passos 1 a 10).** É a única parte por que o cliente espera. O incidente e o evento são gravados **juntos** na `incidents-db`. Se o contentor morrer antes do `COMMIT`, o PostgreSQL desfaz as duas escritas; se morrer depois, ficam as duas. Nunca fica uma sem a outra.
2. **Fase 2, relay (passos 11 a 17).** Corre em segundo plano, em qualquer uma das réplicas: aqui foi a réplica 1 que apanhou o evento gravado pela réplica 2, porque ambas leem a mesma base. O relay só marca `PUBLISHED` depois de o RabbitMQ confirmar que guardou a mensagem em disco.
3. **Fase 3, consumo (passos 18 a 24).** Também em segundo plano, noutro serviço. A mensagem só desaparece da fila depois de a notificação estar gravada (`ack` depois do `COMMIT`).

**O que liga as fases é sempre algo guardado em disco:** entre a fase 1 e a 2 é a linha `PENDING` na tabela `outbox_events`; entre a fase 2 e a 3 é a mensagem persistente na fila. Por isso qualquer componente pode morrer entre fases sem se perder o evento: quem retoma o trabalho encontra-o onde ficou.

### 6.10 Todos os estados por onde passa um evento

O mesmo evento existe primeiro como **linha na base** (`outbox_events`) e depois como **mensagem no broker**. O diagrama mostra todos os estados possíveis de cada um, incluindo os caminhos de falha.

```mermaid
stateDiagram-v2
    direction LR
    state "Linha em outbox_events (incidents-db)" as DBS {
        [*] --> PENDING : INSERT na transação do pedido
        PENDING --> PENDING : broker em baixo, attempts+1 e last_error
        PENDING --> PUBLISHED : confirm do broker + COMMIT do relay
        PUBLISHED --> Apagada : limpeza após 24 h
    }
    state "Mensagem no RabbitMQ" as MQS {
        state "Na exchange campus.incidents" as EXS
        state "Descartada" as DROP
        state "Ready na fila principal" as READY
        state "Unacked (entregue a uma réplica)" as UNACK
        state "Consumida e apagada" as DONE
        state "Na fila de retry (TTL 5 s)" as RETRY
        state "Na DLQ notifications.dlq" as DLQS
        EXS --> DROP : nenhum binding corresponde
        EXS --> READY : binding incident.#
        READY --> UNACK : deliver (prefetch 1)
        UNACK --> DONE : ack depois do COMMIT ou duplicado ignorado
        UNACK --> READY : a réplica morre sem ack (redelivered)
        UNACK --> RETRY : erro transitório, x-retry-count menor que 3
        RETRY --> READY : o TTL expira (dead-letter)
        UNACK --> DLQS : poison pill ou retries esgotados
    }
    DBS --> MQS : publish do Outbox Relay
```

**Como ler.** À esquerda, a vida da linha no Outbox: nasce `PENDING`, pode ficar `PENDING` muitas vezes (cada tentativa falhada aumenta `attempts`) e passa a `PUBLISHED` quando o broker confirma. À direita, a vida da mensagem: a exchange encaminha-a para a fila; daí vai para uma réplica (*unacked*) e acaba **consumida**, **de volta à fila** (se a réplica morreu), **na fila de retry** (erro temporário) ou **na DLQ** (erro definitivo). Repare que a responsabilidade do Outbox termina quando o broker confirma: se depois a mensagem acabar na DLQ, a linha no Outbox continua `PUBLISHED`, porque essa falha já não é do produtor.

**Um caso subtil: o duplicado.** Se o relay receber o *confirm* mas a réplica morrer **antes** do seu `COMMIT`, a base desfaz a marcação `PUBLISHED` e a linha volta a ser `PENDING`, apesar de a mensagem já estar na fila. Um relay voltará a publicá-la, e a fila terá duas cópias com o mesmo `event_id`. A segunda é absorvida pela restrição `UNIQUE(event_id)` da `notifications-db` (cenário 4 do simulador abaixo).

### 6.11 Simulador passo a passo

A versão web deste relatório (`docs/relatorio-comunicacao.html`) tem nesta secção um **simulador interativo**: avança-se passo a passo e, em cada passo, vê-se o conteúdo das tabelas `incidents`, `outbox_events` e `notifications`, as mensagens em cada fila do RabbitMQ (com o estado *ready* / *unacked* e o `x-retry-count`) e o que cada réplica está a fazer. Os painéis que mudam em cada passo ficam assinalados. Tem cinco cenários:

1. **Caminho normal**: do pedido HTTP à notificação gravada (11 passos).
2. **RabbitMQ em baixo**: o evento fica `PENDING`, `attempts` sobe e tudo é entregue quando o broker volta.
3. **Uma réplica de notificações morre a meio**: a mensagem *unacked* volta à fila e outra réplica processa-a.
4. **Evento duplicado**: o relay morre entre o *confirm* e o `COMMIT`; a segunda cópia é ignorada por `UNIQUE(event_id)`.
5. **Base de notificações em baixo**: três passagens pela fila de retry e depois a DLQ.

---

## 7. Nginx — API Gateway e Load Balancer

O Nginx é o **ponto de entrada único** (porta `8080` no anfitrião). Serve o frontend, encaminha os pedidos `/api/*` para os serviços, faz balanceamento Round-Robin e *failover* entre réplicas, limita tentativas de login e gera/propaga o `X-Correlation-ID`.

### 7.0 Apresentação: porquê, comunicações e escolhas

**Porque existe um gateway.** Há cinco processos de serviço (1 de users, 2 de incidents e 2 de notifications) e um frontend. Sem gateway, o navegador teria de conhecer o endereço de cada um, escolher a réplica e lidar com réplicas em baixo. O Nginx é a **única porta de entrada** (`localhost:8080`): serve o frontend, encaminha `/api/...` para o serviço certo, distribui a carga pelas réplicas, salta as que falham e acrescenta a cada pedido um identificador para os logs.

```mermaid
flowchart LR
    P1["O cliente teria de conhecer<br/>5 endereços de serviço"]:::dead -->|"escolha"| E1["<b>API Gateway</b><br/>/api/users, /api/incidents, /api/notifications<br/><i>C2, C7, C8, C9</i>"]:::ex -->|"resultado"| R1["Um só endereço e<br/>nenhum problema de CORS"]:::q
    P2["Uma réplica sozinha recebe<br/>todos os pedidos"]:::dead -->|"escolha"| E2["<b>Balanceamento Round-Robin</b>"]:::ex -->|"resultado"| R2["Os pedidos alternam entre as réplicas"]:::q
    P3["Uma réplica em baixo daria erros<br/>ao utilizador"]:::dead -->|"escolha"| E3["<b>Failover</b><br/>max_fails=2, fail_timeout=5s<br/>proxy_next_upstream"]:::ex -->|"resultado"| R3["O pedido é repetido na outra réplica,<br/>sem o utilizador notar"]:::q
    P4["Uma réplica que reinicia muda de IP"]:::dead -->|"escolha"| E4["<b>DNS dinâmico</b><br/>resolver 127.0.0.11 valid=5s<br/><i>C6</i>"]:::ex -->|"resultado"| R4["O Nginx encontra o novo IP<br/>em segundos"]:::q
    P5["Força bruta no login"]:::dead -->|"escolha"| E5["<b>limit_req</b><br/>30 por minuto, rajada de 15"]:::ex -->|"resultado"| R5["Tentativas em excesso recebem 429"]:::q
    P6["Seguir um pedido entre<br/>vários serviços é difícil"]:::dead -->|"escolha"| E6["<b>X-Correlation-ID</b> gerado ou propagado"]:::ex -->|"resultado"| R6["O mesmo ID aparece em todos os logs"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** O requisito 4.2.7 dá como exemplo de escalabilidade "duplicar uma instância de um serviço REST" e "utilizar um balanceador de carga simples". O Nginx é esse balanceador, à frente de duas réplicas de `incidents` e duas de `notifications`. O *failover* conta como mecanismo de tolerância a falhas (4.2.6).

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C1 | Navegador → Nginx | Ficheiros do frontend (`/`, `app.js`, `styles.css`) |
| C2 / C3 | Navegador, Swagger e scripts → Nginx | Pedidos à API |
| C7 | Nginx → `users-service` | `/api/users/*`, com limite de pedidos no login |
| C8 | Nginx → `incidents-service-1/2` | `/api/incidents/*`, com Round-Robin e *failover* |
| C9 | Nginx → `notifications-service-1/2` | `/api/notifications/*`, idem |
| C6 | Nginx → DNS do Docker | Resolver os nomes das réplicas a cada 5 s |
| C21 | Nginx → Docker | Logs de acesso em JSON |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| Nginx | Traefik, HAProxy, Kong, um gateway escrito em Python | Leve, muito usado e configurado num só ficheiro. Serve ficheiros estáticos e faz *proxy*, balanceamento e limite de pedidos sem plugins |
| Round-Robin | *Least connections*, *IP hash* | As réplicas são iguais e não guardam estado (o estado está na base), por isso qualquer uma pode tratar qualquer pedido |
| Frontend servido pelo mesmo Nginx | Um servidor à parte para o frontend | A mesma origem para a página e para a API: não é preciso configurar CORS |
| `resolve` + `zone` nos upstreams | Resolver os nomes só no arranque | Sem isto, uma réplica recriada com outro IP ficava inacessível até reiniciar o Nginx (secção 7.7) |

**O que acontece quando algo falha.** Se uma réplica falhar, o pedido é repetido na outra e a réplica fica de fora durante 5 s. Se as duas falharem, o cliente recebe `502`/`503`. Se o próprio Nginx cair, o Docker reinicia-o (`restart: unless-stopped`). É o único ponto de entrada, o que é aceitável neste contexto; em produção haveria dois gateways atrás de um IP partilhado.

**Onde está no código.** `gateway/nginx.conf` e o serviço `api-gateway` no `docker-compose.yml`.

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

### 7.5 Por dentro do Nginx: processos e memória partilhada

O Nginx não cria uma *thread* por pedido. Tem um **processo master**, que lê a configuração e abre a porta, e vários **processos worker**, que tratam os pedidos. Cada worker usa um ciclo de eventos (`epoll`) e consegue gerir muitas ligações ao mesmo tempo sem bloquear.

```mermaid
flowchart TB
    CONF["/etc/nginx/nginx.conf<br/>montado de gateway/nginx.conf, só leitura"] --> M["Processo master<br/>lê a configuração, abre a porta 80,<br/>cria e vigia os workers"]
    M --> W1["worker 1"]
    M --> W2["worker 2"]
    M --> WN["worker N<br/>worker_processes auto:<br/>um por núcleo de CPU"]

    subgraph SHM["Memória partilhada entre todos os workers"]
        Z1["zone login_limit, 10 MB<br/>contadores do rate limit por IP"]
        Z2["zones users_backend, incidents_backend,<br/>notifications_backend, 64 KB cada<br/>estado de cada servidor: falhas e IP resolvido"]
    end

    W1 <--> SHM
    W2 <--> SHM
    WN <--> SHM
    CL["Clientes"] -->|"até 1024 ligações<br/>simultâneas por worker"| W1
    CL --> W2
    CL --> WN
```

**Porque é que as *zones* são importantes.** Sem memória partilhada, cada worker teria os seus próprios contadores. Um atacante podia fazer 30 tentativas de login por minuto **em cada worker**, e uma réplica marcada como em baixo por um worker continuava a receber pedidos dos outros. Com as `zone`, todos os workers veem o mesmo contador de tentativas por IP e o mesmo estado de cada servidor. A `zone` nos `upstream` é também obrigatória para usar `resolve` (secção 7.7).

### 7.6 O percurso de um pedido dentro do Nginx

Exemplo concreto: `PATCH /api/incidents/abc/status` enviado sem cabeçalho `X-Correlation-ID`.

```mermaid
flowchart TB
    A["1. Aceitar a ligação<br/>um worker livre faz accept na porta 80"] --> B["2. Ler o pedido<br/>PATCH /api/incidents/abc/status"]
    B --> C["3. map: o cliente não enviou X-Correlation-ID,<br/>por isso correlation_id = request_id<br/>32 caracteres hex gerados pelo Nginx"]
    C --> D["4. Escolher o location<br/>primeiro os exatos (=), depois as regex por ordem<br/>ganha ~ ^/api/incidents(/.*)?$"]
    D --> E["5. rewrite ... break<br/>a URI passa a /abc/status"]
    E --> F["6. Escolher o servidor em incidents_backend<br/>Round-Robin, saltando servidores<br/>marcados em falha (max_fails / fail_timeout)"]
    F --> G["7. proxy_pass: abre ligação HTTP ao contentor<br/>e acrescenta Host, X-Real-IP, X-Forwarded-For,<br/>X-Forwarded-Proto e X-Correlation-ID"]
    G --> H{"8. Resposta do servidor"}
    H -->|"erro de ligação, timeout,<br/>502, 503 ou 504"| I["proxy_next_upstream: tenta o outro servidor<br/>PATCH e POST só são repetidos se o pedido<br/>ainda não tinha chegado ao primeiro"]
    I --> G
    H -->|"resposta normal (2xx, 4xx)"| J["9. add_header X-Correlation-ID<br/>e envia a resposta ao cliente"]
    J --> K["10. access_log em JSON para o stdout<br/>correlation_id, upstream_addr,<br/>upstream_status, request_time"]
```

**O que cada fase faz:**

1. **Aceitar.** O sistema operativo entrega a ligação a um dos workers.
2. **Ler.** O worker lê o método, o caminho e os cabeçalhos.
3. **`map`.** Calcula a variável `$correlation_id`: usa o valor enviado pelo cliente ou, se não houver, o `$request_id` único que o Nginx gera para cada pedido. A partir daqui, este ID acompanha o pedido por todo o sistema (secção 9.1).
4. **Escolher o `location`.** O Nginx testa primeiro as correspondências exatas (`= /health`, `= /api/users/login`), depois as expressões regulares pela ordem do ficheiro, e por fim o prefixo `/` (ficheiros do frontend).
5. **`rewrite`.** Retira o prefixo `/api/incidents`, porque o serviço não sabe que está atrás de um gateway. O `break` impede que o pedido volte a procurar outro `location`.
6. **Escolher o servidor.** O Round-Robin alterna entre `incidents-service-1` e `incidents-service-2`. Um servidor que falhou 2 vezes em 5 segundos fica fora da rotação durante 5 segundos.
7. **`proxy_pass`.** O Nginx age como cliente HTTP do serviço, com tempos limite de 3 s para ligar, 10 s para enviar e 15 s para ler.
8. **Falha?** Se a ligação falhar ou o servidor devolver `502`/`503`/`504`, o pedido é tentado no outro servidor. Para `POST` e `PATCH`, que não são idempotentes, o Nginx só repete se o pedido ainda não tinha sido entregue ao primeiro servidor, para não executar a mesma alteração duas vezes.
9. **Responder.** O Nginx acrescenta o `X-Correlation-ID` à resposta, para o cliente poder citar o ID ao reportar um erro.
10. **Registar.** Uma linha JSON por pedido vai para o stdout e aparece em `docker compose logs api-gateway`. O campo `upstream_addr` mostra que réplica respondeu (com dois endereços se houve *failover*).

### 7.7 DNS dinâmico: quando uma réplica reinicia com outro IP

Dentro da rede Docker, cada contentor recebe um IP que **pode mudar** quando é recriado. Por omissão, o Nginx resolve os nomes dos `upstream` **uma só vez**, no arranque, e guarda os IPs para sempre. O projeto usa `resolver 127.0.0.11 valid=5s` e o parâmetro `resolve` em cada `server` para evitar isso.

```mermaid
sequenceDiagram
    autonumber
    participant N as Nginx<br/>upstream com zone + resolve
    participant DNS as DNS interno do Docker<br/>127.0.0.11
    participant I1 as incidents-service-1

    N->>DNS: que IP tem incidents-service-1?
    DNS-->>N: 172.18.0.7 (válido 5 s)
    N->>I1: pedidos enviados para 172.18.0.7
    Note over I1: docker compose up --force-recreate<br/>o contentor volta com outro IP
    N->>DNS: nova resolução passados 5 s
    DNS-->>N: 172.18.0.9
    N->>I1: pedidos passam a ir para 172.18.0.9
    Note over N: Sem resolve, o Nginx continuava a usar 172.18.0.7<br/>até ser reiniciado: todos os pedidos para esta réplica falhavam.
```

Os IPs do diagrama são ilustrativos. Há um segundo benefício: com `resolve`, o Nginx **arranca mesmo que uma réplica ainda não exista** (o nome ainda não resolve). Sem isso, o Nginx recusava arrancar com o erro *host not found in upstream*.

---

## 8. Frontend Campus Sentinel

A interface web é uma aplicação estática (HTML, CSS e JavaScript sem framework) servida pelo Nginx (C1). Todas as chamadas à API passam pelo mesmo gateway (C2), por isso não há pedidos entre origens diferentes (CORS).

### 8.0 Apresentação: porquê, comunicações e escolhas

**Porque existe um frontend.** O enunciado só exige APIs REST, mas uma interface torna a demonstração muito mais clara: cada papel vê o sistema de forma diferente, as notificações aparecem a cada 5 segundos e o painel mostra que réplica respondeu e se o sistema está em modo degradado. O *Campus Sentinel* é uma aplicação estática (HTML, CSS e JavaScript) que usa **exatamente a mesma API** que os scripts e o Swagger.

```mermaid
flowchart LR
    P1["Demonstrar só com pedidos REST<br/>é difícil de seguir"]:::dead -->|"escolha"| E1["<b>Interface web Campus Sentinel</b><br/>servida pelo Nginx<br/><i>C1</i>"]:::ex -->|"resultado"| R1["Cada funcionalidade pode ser<br/>mostrada com um clique"]:::q
    P2["Cada papel tem permissões diferentes"]:::dead -->|"escolha"| E2["<b>Vistas adaptadas ao papel</b><br/>do token JWT"]:::ex -->|"resultado"| R2["O utilizador só vê as ações<br/>que pode fazer"]:::q
    P3["As notificações são geradas de forma<br/>assíncrona, depois do pedido"]:::dead -->|"escolha"| E3["<b>Atualização a cada 5 s</b><br/><i>C2</i>"]:::ex -->|"resultado"| R3["A notificação aparece sozinha,<br/>segundos depois da ação"]:::q
    P4["Dois técnicos alteram<br/>o mesmo incidente"]:::dead -->|"escolha"| E4["<b>If-Match</b> com a versão atual"]:::ex -->|"resultado"| R4["Quem chega depois recebe 409<br/>e a lista é recarregada"]:::q
    P5["Mostrar a distribuição e as falhas<br/>é abstrato"]:::dead -->|"escolha"| E5["<b>Painel de estado</b><br/>X-Instance-Id, X-Degraded-Mode, health"]:::ex -->|"resultado"| R5["Vê-se que réplica respondeu<br/>e o estado de cada serviço"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** Não é um requisito obrigatório. Serve os requisitos funcionais 1 a 8 e 11 (todas as operações e o histórico de notificações ficam acessíveis pela interface) e a secção 6 do enunciado, que pede cenários para demonstrar as principais funcionalidades.

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C1 | Navegador → Nginx | Descarregar `index.html`, `app.js`, `styles.css` e `assets/` |
| C2 | Navegador → Nginx → serviços | Todas as chamadas à API, com `Authorization: Bearer` e `If-Match` |
| — | `app.js` → `localStorage` do navegador | Guardar o token, o utilizador, as notificações lidas e o tema |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| JavaScript sem framework | React, Vue, Angular | Não há passo de compilação nem `node_modules`: o Nginx serve os ficheiros tal como estão. O foco do trabalho são os serviços, não o frontend |
| Sondagem a cada 5 s | WebSockets, Server-Sent Events | Não exige mais nenhum canal nem estado no servidor, e 5 s chega para uma demonstração |
| Token no `localStorage` | Cookie `HttpOnly` | É simples e funciona com o modelo JWT *Bearer*. Para um sistema real, o cookie `HttpOnly` protegeria melhor contra XSS |

**O que acontece quando algo falha.** Uma resposta `401` (token em falta, inválido ou expirado) apaga a sessão e volta ao ecrã de login. Uma resposta `409` recarrega os dados. Com `X-Degraded-Mode: true`, a interface mostra um aviso. O painel de estado mostra a vermelho os serviços cujo `/health/ready` falha.

**Onde está no código.** `frontend/index.html`, `frontend/app.js` e `frontend/styles.css`.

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

### 9.0 Apresentação: porquê, comunicações e escolhas

**Porque existe observabilidade.** Num sistema distribuído, um único clique passa pelo Nginx, por uma de duas réplicas de incidents, pela base, pelo Outbox, pelo RabbitMQ e por uma de duas réplicas de notificações. Quando algo corre mal, é preciso saber **por onde o pedido passou**. O projeto resolve isso com um identificador comum (`X-Correlation-ID`), logs em JSON e erros com um formato fixo.

```mermaid
flowchart LR
    P1["Um pedido deixa rasto em vários contentores,<br/>sem ligação entre eles"]:::dead -->|"escolha"| E1["<b>X-Correlation-ID</b><br/>criado no Nginx e passado por HTTP,<br/>Outbox e AMQP"]:::ex -->|"resultado"| R1["Um só ID liga todas as linhas<br/>de log do mesmo pedido"]:::q
    P2["Logs em texto livre são difíceis<br/>de filtrar"]:::dead -->|"escolha"| E2["<b>Logs JSON</b><br/>service, instance_id, correlation_id<br/><i>C21</i>"]:::ex -->|"resultado"| R2["Filtra-se por serviço, réplica<br/>ou pedido"]:::q
    P3["Cada serviço responderia aos erros<br/>de forma diferente"]:::dead -->|"escolha"| E3["<b>Erro estruturado</b><br/>code, message, correlation_id, instance_id"]:::ex -->|"resultado"| R3["O cliente sabe o que falhou<br/>e onde procurar"]:::q
    P4["Não se sabe que réplica<br/>tratou o pedido"]:::dead -->|"escolha"| E4["<b>X-Instance-Id</b> nas respostas<br/>processed_by_instance nas notificações"]:::ex -->|"resultado"| R4["A distribuição de carga<br/>fica visível"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.** O requisito 4.2.6 dá como exemplos de tolerância a falhas o "tratamento estruturado de erros" e o "registo de falhas": são exatamente os erros JSON e os logs estruturados. O erro `MISSING_AUTH_TOKEN` que aparece sem token é um exemplo deste formato.

**Comunicações envolvidas.**

| Canal | De → Para | O que leva |
|---|---|---|
| C2 → C8 | Cliente → Nginx → serviço | O header `X-Correlation-ID` (o do cliente ou um gerado pelo Nginx) |
| C10 | `incidents` → `users` | O mesmo `X-Correlation-ID` |
| C14 → C16 → C17 | Outbox → RabbitMQ → consumidor | O `correlation_id` dentro do evento e nas propriedades da mensagem |
| C21 | Todos os contentores → Docker | Os logs JSON |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| Correlation ID próprio | OpenTelemetry com Jaeger ou Zipkin | Cumpre o objetivo (seguir um pedido) sem mais contentores. O OpenTelemetry seria a evolução natural |
| Logs JSON para stdout | Ficheiros de log em cada contentor; ELK ou Loki | O Docker recolhe stdout sem configuração (`docker compose logs`) e o CI mostra-os em caso de falha. Uma pilha ELK seria demasiado pesada aqui |
| Formato de erro único (`shared/`) | Os erros por omissão do FastAPI | Todos os serviços respondem da mesma maneira, sempre com o `correlation_id` |

**Onde está no código.** `shared/observability.py` (`ObservabilityMiddleware`, `JsonLogFormatter` e `ServiceError`), o `map` e o `log_format gateway_json` em `gateway/nginx.conf`.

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

### 10.0 Apresentação: porquê, comunicações e escolhas

**Porque existem demonstrações automáticas e CI.** O enunciado pede que o grupo **demonstre** coordenação, tolerância a falhas e escalabilidade, e que entregue cenários de teste. Fazer isso à mão na defesa é arriscado. Os scripts em `scripts/` reproduzem cada cenário sempre da mesma forma e verificam o resultado. O GitHub Actions corre-os a cada *push*, provando que o sistema inteiro arranca e funciona numa máquina limpa.

```mermaid
flowchart LR
    P1["Demonstrar à mão na defesa<br/>é lento e pode falhar"]:::dead -->|"escolha"| E1["<b>Scripts de demonstração</b><br/>só com a biblioteca padrão do Python<br/><i>C3</i>"]:::ex -->|"resultado"| R1["Cada cenário corre com um comando<br/>e verifica o resultado"]:::q
    P2["Mostrar duplicados e mensagens inválidas<br/>exige injetá-los no broker"]:::dead -->|"escolha"| E2["<b>API de gestão do RabbitMQ</b><br/><i>C4</i>"]:::ex -->|"resultado"| R2["Vê-se a idempotência<br/>e a DLQ a funcionar"]:::q
    P3["Mostrar falhas exige<br/>desligar componentes"]:::dead -->|"escolha"| E3["<b>docker compose stop / start</b><br/><i>C5</i>"]:::ex -->|"resultado"| R3["Vê-se a cache de recurso<br/>e o Outbox a segurar eventos"]:::q
    P4["Uma alteração pode estragar algo<br/>sem ninguém notar"]:::dead -->|"escolha"| E4["<b>GitHub Actions</b><br/>testes unitários + sistema inteiro"]:::ex -->|"resultado"| R4["Cada push prova que<br/>tudo ainda funciona"]:::q
    classDef svc fill:#eaf6fa,stroke:#2f7f99,color:#13242e
    classDef ex fill:#fde9d4,stroke:#a8551b,color:#3d2410
    classDef q fill:#e3f3e1,stroke:#3e7d3a,color:#1a3318
    classDef wait fill:#fff6d6,stroke:#a88a1b,color:#3a300a
    classDef dead fill:#fbe3e3,stroke:#b03a3a,color:#3d1212
    classDef note fill:#f4f4f4,stroke:#888888,color:#333333
```

**Como ler o diagrama.** Cada linha lê-se da esquerda para a direita: a caixa vermelha é o **problema** que teria de ser resolvido, a laranja é a **escolha** feita no projeto (com os canais de comunicação envolvidos) e a verde é o **resultado** que essa escolha garante.

**Que requisitos do enunciado cumpre.**

| Requisito do enunciado | Script que o demonstra |
|---|---|
| Requisitos funcionais 1 a 11 | `demo_e2e.py` |
| 4.2.5 Coordenação | `demo_concurrency.py` (409 entre réplicas e evento duplicado ignorado) |
| 4.2.6 Tolerância a falhas | `demo_fault_tolerance.py` (users em baixo, broker em baixo, *poison pill*, probes) |
| 4.2.7 Escalabilidade | `demo_scalability.py` (pedidos em paralelo distribuídos pelas 2 réplicas REST e pelos 2 consumidores) |
| Secção 6: exemplos de pedidos e cenários de teste | Os scripts, o `seed_campus.py` e os pedidos REST de exemplo em `docs/requests.http` |

**Comunicações envolvidas.**

| Canal | De → Para | Para quê |
|---|---|---|
| C3 | Scripts → Nginx | Usar a API como um cliente real |
| C4 | Scripts → API de gestão do RabbitMQ | Publicar mensagens de teste e contar a DLQ |
| C5 | Scripts → Docker Engine | Parar e arrancar o `users-service` e o `rabbitmq` |
| C21 | CI → logs dos contentores | Mostrar os últimos logs quando um passo falha |

**Porque foi escolhido assim.**

| Decisão | Alternativas | Porque esta |
|---|---|---|
| Scripts Python só com a biblioteca padrão (`urllib`) | Postman, `pytest` com `requests`, k6 | Correm em qualquer máquina com Python, sem `pip install`, e no CI sem preparação |
| Testar através do gateway | Chamar cada serviço diretamente | Testa o caminho real, incluindo o balanceamento e o *failover* |
| GitHub Actions com 2 jobs | Correr só os testes unitários | Os unitários (31 testes) são rápidos e correm primeiro; o segundo job sobe o `docker compose` completo e corre as 4 demonstrações |

**Onde está no código.** `scripts/` (`_common.py` e os `demo_*.py`), `tests/` (testes unitários) e `.github/workflows/ci.yml`.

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
