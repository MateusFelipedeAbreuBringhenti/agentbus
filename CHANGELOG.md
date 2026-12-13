# Changelog

## 1.0.0 — 2026-12-13

Primeira release local do AgentBus como control plane autenticado e auditável.

### Incluído

- lifecycle de Tasks e Events causais append-only;
- autenticação local, allowlists e autorização por recurso;
- Approvals humanas com confirmação separada do navegador;
- controlled release e execução identificável por tipo;
- journals recuperáveis, idempotência, ETags e concorrência explícita;
- Control Center read-only e projeção factual de quatro journals;
- ensaio E2E real e matriz H1–H8 de recuperação;
- gate opt-in de isolamento com Bubblewrap e cgroups;
- migrations empacotadas para instalação por wheel.

### Limites

- launcher operacional restrito ao executor `deterministic-noop`;
- `LocalCodexExecutor` não habilitado por falta de prova da separação
  broker/ferramentas;
- instalação local/loopback, sem isolamento multiusuário;
- efeitos externos continuam sob semântica `at-least-once`;
- PR #6 preservado fora do escopo.
