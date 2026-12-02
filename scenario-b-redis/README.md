# Cenário B: Monólito Modular com Redis

Sistema de reserva e venda de ingressos desenvolvido
em Python e FastAPI, utilizando scripts Lua no Redis
para arbitragem de estoque e PostgreSQL como fonte
de verdade.

## Componentes

- Aplicação monolítica modular.
- PostgreSQL.
- Redis.
- Docker Compose.
- Componentes compartilhados no diretório `shared/`.
- Infraestrutura de testes no diretório `tests/`.

## Testes automatizados

Executar na raiz do repositório, com o ambiente virtual
configurado e o Docker disponível:

```bash
SCENARIO=B RUN_FUNCTIONAL=1 \
python -m pytest -c tests/pytest.ini \
    tests/functional/ tests/concurrency/ \
    -m "not c_only"
```
