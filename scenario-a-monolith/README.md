# Cenário A: Monólito Modular com Lock Pessimista

## 1. Visão geral

O Cenário A implementa o sistema de reserva e venda de ingressos utilizando uma arquitetura monolítica modular com controle de concorrência por bloqueio pessimista no PostgreSQL.

Este cenário constitui o baseline da comparação experimental entre as três arquiteturas do projeto.

As regras de negócio, os contratos da API, a simulação de pagamentos e os parâmetros experimentais são compartilhados entre os cenários, permitindo avaliar os efeitos das diferentes estratégias arquiteturais.

## 2. Arquitetura

A aplicação é organizada em três módulos de negócio:

- **Reservation:** gerenciamento de eventos, reservas, disponibilidade de estoque, cancelamento e expiração.
- **Payment:** processamento e registro dos pagamentos simulados.
- **Ticket:** emissão e consulta dos ingressos.

Cada módulo possui quatro camadas:

- **Presentation:** endpoints HTTP e integração com os contratos da API.
- **Application:** casos de uso e coordenação das operações.
- **Domain:** entidades, regras de negócio e interfaces.
- **Infrastructure:** implementações de persistência e acesso aos recursos externos.

A comunicação entre os módulos ocorre por chamadas diretas, sem comunicação HTTP interna ou mensageria.

O PostgreSQL é a fonte de verdade do sistema. O cenário não utiliza Redis ou RabbitMQ.

A aplicação utiliza quatro workers Uvicorn, cada um com sua própria engine SQLAlchemy e tarefa de expiração de reservas.

Os componentes comuns aos três cenários são disponibilizados pelo pacote `shared`, incluindo esquemas da API, tratamento de erros, idempotência, validações de domínio, simulador de pagamento, geração de códigos de ingresso e observabilidade.

## 3. Tecnologias

| Tecnologia | Responsabilidade |
|---|---|
| Python 3.12 | Linguagem de programação |
| FastAPI | API REST |
| Uvicorn | Servidor ASGI |
| PostgreSQL 17 | Persistência e controle de concorrência |
| SQLAlchemy 2.x | ORM e gerenciamento de transações |
| Psycopg 3 | Driver PostgreSQL |
| Alembic | Migrações do banco de dados |
| Pydantic | Validação e configuração |
| Docker | Conteinerização |
| Docker Compose | Gerenciamento do ambiente |
| Pytest | Testes automatizados |
| HTTPX | Cliente HTTP dos testes |
| PyYAML | Leitura das configurações dos testes |
| python-dotenv | Leitura dos parâmetros experimentais |

As versões das dependências são centralizadas no arquivo `constraints.txt`, localizado na raiz do repositório.

## 4. Estrutura do projeto

```text
ticket-reservation-system/
├── shared/
├── ops/
│   ├── common.py
│   ├── reset_environment.py
│   ├── seed_data.py
│   └── verify_invariants.py
├── infrastructure/
├── tests/
│   ├── config/
│   ├── client/
│   ├── functional/
│   ├── unit/
│   ├── pytest.ini
│   └── requirements.txt
├── common.env
├── constraints.txt
└── scenario-a-monolith/
    ├── app/
    │   ├── api/
    │   ├── infrastructure/
    │   │   └── database/
    │   ├── modules/
    │   │   ├── reservation/
    │   │   ├── payment/
    │   │   └── ticket/
    │   ├── workers/
    │   │   └── expirer.py
    │   ├── config.py
    │   ├── dependencies.py
    │   └── main.py
    ├── migrations/
    ├── alembic.ini
    ├── docker-compose.yml
    ├── Dockerfile
    ├── requirements.txt
    └── README.md
```

Os diretórios `shared`, `ops`, `infrastructure` e `tests` concentram os componentes compartilhados ou utilizados na preparação e avaliação dos ambientes experimentais.

O diretório `scenario-a-monolith` contém a implementação específica do Cenário A.

## 5. Banco de dados

O PostgreSQL utiliza o esquema lógico estabelecido pelo Contrato Técnico Comum.

### 5.1. Tabelas

| Tabela | Responsabilidade |
|---|---|
| `events` | Eventos, preços e disponibilidade |
| `reservations` | Reservas e seus estados |
| `idempotency_keys` | Chaves e hashes das requisições |
| `payments` | Pagamentos simulados |
| `tickets` | Ingressos emitidos |
| `test_payment_fault` | Configuração de falhas do simulador |
| `alembic_version` | Controle das migrações |

### 5.2. Integridade

O banco utiliza:

- Identificadores UUID.
- Valores monetários em `NUMERIC(12,2)`.
- Timestamps com fuso horário e configuração UTC.
- Chaves primárias e estrangeiras.
- Constraints de unicidade e validação.
- Índices para consultas e processamento das reservas.

Entre as principais restrições estão:

- Disponibilidade entre zero e a capacidade do evento.
- Quantidade válida de ingressos por reserva.
- Uma chave de idempotência por reserva.
- Um pagamento por reserva.
- Códigos de validação dos ingressos únicos.
- Sequências de ingressos únicas por reserva.
- Compatibilidade entre o estado da reserva e seu motivo de cancelamento.

O isolamento das transações de negócio é `READ COMMITTED`.

O verificador de invariantes utiliza `REPEATABLE READ READ ONLY`, permitindo avaliar os registros a partir de um snapshot consistente.

### 5.3. Conexão local

| Parâmetro | Valor |
|---|---|
| Host | 127.0.0.1 |
| Porta externa | 5433 |
| Porta interna | 5432 |
| Banco | ticket |
| Usuário | ticket |
| Senha | ticket_local |

As credenciais destinam-se exclusivamente ao ambiente experimental local.

As migrações são gerenciadas pelo Alembic.

## 6. Controle de concorrência

### 6.1. Bloqueio pessimista

O estoque é protegido por bloqueios pessimistas nas linhas dos eventos, utilizando `SELECT ... FOR UPDATE`.

Durante a criação de uma reserva, o sistema bloqueia o evento, verifica a disponibilidade e realiza a atualização do estoque dentro da mesma transação.

Caso a quantidade solicitada seja superior à disponibilidade, a operação é rejeitada sem persistir uma nova reserva ou chave de idempotência.

### 6.2. Idempotência

O identificador da reserva é derivado deterministicamente da chave de idempotência utilizando UUIDv5.

O PostgreSQL utiliza advisory locks transacionais para impedir o processamento concorrente indevido da mesma chave.

Uma requisição repetida com a mesma chave e o mesmo payload retorna o estado atual da reserva, sem produzir novos efeitos de negócio.

A reutilização da chave com um payload diferente é rejeitada.

### 6.3. Processamento de pagamentos

O fluxo de compra é síncrono, dividido em duas transações de negócio:

1. Criação da reserva e comprometimento do estoque.
2. Conclusão do pagamento e atualização do estado da reserva.

A simulação do pagamento ocorre fora das transações, sem manter conexões ou bloqueios associados ao processamento da reserva durante a espera.

Quando o pagamento é aprovado dentro do prazo, a confirmação da reserva, o registro do pagamento e a emissão dos ingressos são realizados atomicamente.

Quando o pagamento é rejeitado ou apresenta uma falha técnica, a reserva é cancelada e o estoque é liberado.

### 6.4. Cancelamento e expiração

As transições de estado utilizam operações condicionais para impedir confirmações, cancelamentos ou devoluções duplicadas de estoque.

A liberação do estoque é realizada exclusivamente pela transação responsável pela transição da reserva para `CANCELLED`.

A validade da reserva durante a conclusão do pagamento é verificada utilizando o relógio do PostgreSQL após a obtenção do bloqueio da reserva.

O expirador seleciona reservas pendentes vencidas em lotes, utilizando `FOR UPDATE SKIP LOCKED`.

A folga de expiração é aplicada ao processamento do expirador, sem prolongar o prazo comercial de aprovação do pagamento.

### 6.5. Parâmetros de concorrência

| Parâmetro | Valor normal |
|---|---:|
| Workers Uvicorn | 4 |
| Pool de conexões por worker | 5 |
| Overflow do pool por worker | 5 |
| Pool timeout | 2 s |
| Lock timeout | 3 s |
| Statement timeout | 5 s |
| TTL da reserva | 60 s |
| Folga de expiração | 10 s |
| Intervalo do expirador | 5 s |
| Tamanho do lote de expiração | 100 |
| Timeout do pagamento | 2 s |

Os parâmetros experimentais comuns são definidos em `common.env`.

Falhas de infraestrutura são retornadas conforme o modelo de erros compartilhado, sem retries automáticos no servidor.

## 7. Execução do ambiente

Todos os comandos devem ser executados na raiz do repositório, preferencialmente no WSL2, com o Docker Engine disponível.

### 7.1. Preparação inicial

Criar e ativar o ambiente virtual:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
```

Instalar as dependências:

```bash
python -m pip install \
    -c constraints.txt \
    -r scenario-a-monolith/requirements.txt \
    -r tests/requirements.txt
```

Preparar os containers:

```bash
export COMPOSE_FILE=scenario-a-monolith/docker-compose.yml

docker compose pull postgres
docker compose build app
docker compose up -d --wait postgres
```

Aplicar as migrações:

```bash
docker compose run --rm --no-deps app alembic upgrade head
```

Inicializar a aplicação:

```bash
docker compose up -d --wait
```

### 7.2. Inicialização diária

```bash
cd ~/ticket-reservation-system

source .venv/bin/activate

export COMPOSE_FILE=scenario-a-monolith/docker-compose.yml

docker compose up -d --wait

docker compose ps

curl -i http://127.0.0.1:8000/health
```

Resposta esperada:

```json
{"status":"healthy"}
```

### 7.3. Endereços

| Recurso | Endereço |
|---|---|
| API | http://127.0.0.1:8000 |
| Swagger UI | http://127.0.0.1:8000/docs |
| OpenAPI | http://127.0.0.1:8000/openapi.json |
| Healthcheck | http://127.0.0.1:8000/health |
| PostgreSQL | 127.0.0.1:5433 |

### 7.4. Recursos computacionais

| Componente | CPUs | Memória |
|---|---:|---:|
| Aplicação | 5 | 12 GB |
| PostgreSQL | 3 | 8 GB |
| Total | 8 | 20 GB |

Os valores correspondem aos limites configurados para o ambiente experimental, sujeitos à disponibilidade efetiva de recursos da máquina hospedeira.

### 7.5. Operação experimental

Os scripts operacionais são executados externamente aos containers da aplicação.

A sequência de preparação e avaliação consiste em reset, seed, aquecimento, execução da carga, estabilização e verificação de invariantes.

#### Reset do ambiente

Atenção: esta operação remove os dados experimentais de negócio.

```bash
python -m ops.reset_environment --scenario A
```

O script interrompe temporariamente a aplicação, limpa as tabelas de negócio, restaura o simulador para o modo `normal` e reinicia a aplicação.

As migrações e os volumes do PostgreSQL são preservados.

#### Seed de eventos

```bash
mkdir -p "$HOME/tcc-results"

python -m ops.seed_data \
    --scenario A \
    --events 10 \
    --capacity 100 \
    --price 20.00 \
    --output "$HOME/tcc-results/events.json"
```

O seed exige um ambiente limpo e produz eventos com identificadores determinísticos, acompanhados por um manifesto JSON.

#### Verificação de invariantes

Após a estabilização do sistema:

```bash
python -m ops.verify_invariants \
    --scenario A \
    --output "$HOME/tcc-results/invariants.json"
```

O relatório inclui métricas de estoque, overbooking, reservas pendentes vencidas, contagens por estado, motivos de cancelamento e violações de integridade.

Métricas não aplicáveis ao Cenário A são representadas por `null`.

Códigos de saída:

- `0`: verificação concluída sem violações.
- `1`: verificação concluída com violações.
- `2`: falha operacional ou argumentos inválidos.

### 7.6. Testes automatizados

A infraestrutura de testes utiliza um cliente HTTP compartilhado, seleção determinística dos resultados de pagamento, helpers para observação dos fluxos de compra e fixtures de preparação do ambiente.

#### Testes do Shared

```bash
python -m pytest -c tests/pytest.ini tests/unit/shared
```

#### Testes funcionais

Após a incorporação da suíte funcional:

```bash
SCENARIO=A RUN_FUNCTIONAL=1 \
python -m pytest -c tests/pytest.ini tests/functional
```

A variável `RUN_FUNCTIONAL=1` autoriza a execução das operações destrutivas de preparação do ambiente.

Os testes funcionais não devem ser executados simultaneamente aos experimentos de carga.

#### Testes de expiração

```bash
SCENARIO=A RUN_FUNCTIONAL=1 \
python -m pytest -c tests/pytest.ini \
    tests/functional -m short_expiration
```

O perfil reduzido utiliza os seguintes parâmetros:

| Parâmetro | Normal | Reduzido |
|---|---:|---:|
| TTL | 60 s | 5 s |
| Folga | 10 s | 1 s |
| Intervalo do expirador | 5 s | 1 s |

O perfil reduzido destina-se exclusivamente aos testes de expiração, não aos experimentos oficiais de desempenho.

#### Ativação manual do perfil reduzido

```bash
docker compose \
    -f scenario-a-monolith/docker-compose.yml \
    -f tests/config/scenario-a.short.compose.yml \
    up -d --no-deps --force-recreate --wait app
```

Verificação de invariantes nesse perfil:

```bash
python -m ops.verify_invariants \
    --scenario A \
    --grace-seconds 1 \
    --interval-seconds 1
```

Restauração do perfil normal:

```bash
docker compose \
    -f scenario-a-monolith/docker-compose.yml \
    up -d --no-deps --force-recreate --wait app
```

### 7.7. Manutenção

Consultar os logs da aplicação:

```bash
docker compose logs -f app
```

Consultar os logs do PostgreSQL:

```bash
docker compose logs -f postgres
```

Acessar o banco de dados:

```bash
docker compose exec postgres psql -U ticket -d ticket
```

Consultar a migration atual:

```bash
docker compose exec app alembic current
```

Reconstruir a aplicação após alterações no código:

```bash
docker compose up -d --build --wait
```

Verificar as dependências instaladas:

```bash
python -m pip check
```

Registrar a revisão utilizada em uma execução experimental:

```bash
git rev-parse HEAD
```

### 7.8. Encerramento do ambiente

```bash
docker compose stop

deactivate
```

Os containers e os dados persistidos são preservados.

Não utilizar `docker compose down -v` quando for necessário preservar os volumes do PostgreSQL.

## 8. Endpoints da API

A API segue os contratos definidos no Contrato Técnico Comum.

### 8.1. Eventos

| Método | Endpoint | Responsabilidade |V
|---|---|---|
| POST | `/api/events` | Criar evento |
| GET | `/api/events` | Listar eventos |
| GET | `/api/events/{event_id}` | Consultar evento |

### 8.2. Compras e reservas

| Método | Endpoint | Responsabilidade |
|---|---|---|
| POST | `/api/purchases` | Executar fluxo completo de compra |
| POST | `/api/reservations` | Criar reserva |
| GET | `/api/reservations/{reservation_id}` | Consultar reserva |
| POST | `/api/reservations/{reservation_id}/cancel` | Cancelar reserva pendente |

A criação de compras e reservas exige o cabeçalho `Idempotency-Key`.

No Cenário A, uma nova compra retorna HTTP 201 com a reserva em estado terminal. Uma repetição idempotente retorna HTTP 200 com o estado atual da reserva e o cabeçalho `Idempotent-Replayed: true`.

### 8.3. Pagamentos

| Método | Endpoint | Responsabilidade |
|---|---|---|
| POST | `/api/payments` | Processar pagamento |
| GET | `/api/payments/{payment_id}` | Consultar pagamento |
| GET | `/api/reservations/{reservation_id}/payment` | Consultar pagamento da reserva |

### 8.4. Ingressos

| Método | Endpoint | Responsabilidade |
|---|---|---|
| GET | `/api/reservations/{reservation_id}/tickets` | Listar ingressos da reserva |
| GET | `/api/tickets/{ticket_id}` | Consultar ingresso |

### 8.5. Infraestrutura e interface de testes

| Método | Endpoint | Responsabilidade |
|---|---|---|
| GET | `/health` | Verificar disponibilidade |
| POST | `/test/payment-fault` | Configurar falhas do pagamento simulado |

O simulador de pagamento disponibiliza três modos:

- `normal`: processamento determinístico de pagamentos.
- `slow`: simulação de timeout.
- `unavailable`: simulação de indisponibilidade.

A interface de testes destina-se ao ambiente experimental.

A documentação interativa dos endpoints está disponível em `/docs`.