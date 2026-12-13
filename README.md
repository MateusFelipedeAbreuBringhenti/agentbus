# AgentBus

`localhost://revolution` — um control plane local para trabalho entre agentes,
com identidade autenticada, aprovação humana, causalidade e recuperação
auditável.

## Estado da v1

AgentBus v1.0 coordena o ciclo completo:

```text
Task → Approval humana → Controlled Release → Claim autorizado
     → WorkExecutor → Complete/Fail → Events + Control Center
```

A v1 inclui:

- API FastAPI e estado canônico em SQLite;
- autenticação bearer local, permissões allowlisted e autorização por recurso;
- ETags, chaves de idempotência e Events append-only;
- confirmação humana fora do navegador;
- release e execução recuperáveis por journals duráveis;
- política central por tipo e allowlist local do Runner;
- Control Center local, gateway enumerado e projeção operacional somente leitura;
- ensaio E2E em processos reais e matriz de recuperação H1–H8.

O launcher operacional aceita **somente** `deterministic-noop` e o tipo
`palace.e2e.noop`. O `LocalCodexExecutor` não está habilitado: o host consegue
isolar processos, mas a separação entre o broker autenticado do Codex e as
ferramentas não confiáveis ainda não foi demonstrada. Consulte
[`docs/isolation-feasibility.md`](docs/isolation-feasibility.md).

## Requisitos

- Linux e Python 3.12+;
- Node.js/npm apenas para o Control Center;
- serviços mantidos em loopback;
- arquivos de credenciais e políticas absolutos, regulares e com modo `0600`.

## Instalação de desenvolvimento

```bash
python -m venv .venv
.venv/bin/pip install -e '.[test]'
cd frontend && npm ci && cd ..
```

O servidor falha fechado sem registro de principals e política de execução.
O provisionamento inicial, os processos da instalação e o checklist de
validação estão em [`docs/v1-operations.md`](docs/v1-operations.md).

## Processos

| Processo | Papel |
|---|---|
| `agentbus.app` | API canônica e autoridade do lifecycle |
| `agentbus.approval_intents` | registra intenção do navegador sem autoridade |
| `agentbus.control_center_gateway` | gateway GET enumerado e read-only |
| `agentbus.operational_projection` | projeta journals sem modificá-los |
| `agentbus-approval-confirm` | confirmação humana autenticada |
| `agentbus-release-reconcile` | release causal e recuperável |
| `agentbus-runner` | claim/report com executor fechado |
| `agentbus-orion-ops-mcp` | coordenação causal via ferramentas restritas |

## Segurança

AgentBus v1 é uma instalação local controlada, não um serviço remoto ou
multiusuário. Loopback não protege contra outro processo malicioso executando
sob o mesmo usuário Unix. Tokens nunca pertencem ao frontend, aos journals ou
ao repositório. A interface não oferece recuperação nem comandos operacionais.

As identidades têm papéis diferentes:

- `subject_id`: autoridade lógica autenticada;
- `authenticated_principal_id`: credencial concreta usada no comando;
- `requested_by`: intenção/delegação auditável, nunca prova de identidade;
- `runner_instance_id`: proveniência estrutural, não autenticação.

## Verificação

```bash
.venv/bin/pytest
AGENTBUS_RUN_ISOLATION_FEASIBILITY=1 \
  .venv/bin/pytest tests/test_isolation_feasibility.py

cd frontend
npm test
npm run build
```

Os probes de isolamento são opt-in porque inspecionam capacidades do host. O
smoke real do Codex também é opt-in e não faz parte do gate da v1.

## Documentação

- [`docs/v1-operations.md`](docs/v1-operations.md) — instalação e operação;
- [`docs/local-security.md`](docs/local-security.md) — identidade e fronteiras;
- [`docs/human-approval-control.md`](docs/human-approval-control.md) — decisão humana;
- [`docs/controlled-release.md`](docs/controlled-release.md) — release;
- [`docs/controlled-execution-handoff.md`](docs/controlled-execution-handoff.md) — execução;
- [`docs/operational-visibility.md`](docs/operational-visibility.md) — projeção;
- [`docs/operational-recovery-validation.md`](docs/operational-recovery-validation.md) — recuperação;
- [`docs/e2e-operational-readiness.md`](docs/e2e-operational-readiness.md) — prova integrada.

## Limites assumidos

- efeitos externos permanecem `at-least-once`;
- não há scheduler, broker distribuído, lease ou executor arbitrário;
- Tasks históricas não recebem proveniência inventada;
- nenhum workflow é inferido de uma Approval;
- PR #6 e o executor hospedado permanecem fora do escopo da v1.
