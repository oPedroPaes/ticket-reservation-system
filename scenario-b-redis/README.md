# Cenário B — Monólito com Redis

Monólito modular desenvolvido em Python e FastAPI,
com arbitragem de estoque por scripts Lua no Redis
e PostgreSQL como fonte de verdade.

## Referências

- Contrato Técnico Comum v0.8.1
- Arquitetura Final do Cenário A v1.0
- Arquitetura Prevista do Cenário B v0.1

## Base de implementação

Cenário A.

## Status

Em desenvolvimento.

A estrutura inicial deriva do Cenário A.
O mecanismo pessimista herdado ainda deverá ser
substituído pela estratégia de estoque do Cenário B.

Esta implementação ainda não está apta aos
experimentos comparativos.

## Rastreabilidade da implementação

- Implementação de referência: 208e904
- Tag de referência: dev-scenario-a
- Commit-base da branch B: 1728b2c
- Branch de desenvolvimento: feature/scenario-b
