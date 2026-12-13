# AgentBus v1 — runbook local

Este runbook instala e valida a v1 como control plane local. Todos os caminhos
de estado devem apontar para um diretório privado fora do repositório. Todos os
serviços permanecem em `127.0.0.1`.

## 1. Instalar

```bash
python -m venv .venv
.venv/bin/pip install .
cd frontend && npm ci && npm run build && cd ..
```

Uma instalação editável com testes usa `.venv/bin/pip install -e '.[test]'`.
O extra `codex-experimental` é apenas para investigação e não habilita o
executor no launcher.

## 2. Criar o diretório privado

```bash
install -d -m 700 /absolute/private/agentbus
```

Substitua `/absolute/private/agentbus` por um caminho absoluto pertencente ao
usuário que executará os processos. Não coloque tokens, manifests ou journals
no repositório.

## 3. Provisionar principals

`agentbus-auth issue` grava o registro com hash e o token bruto em arquivos
separados, ambos `0600`. Exemplo de principal operacional mínimo do Runner:

```bash
.venv/bin/agentbus-auth issue \
  --config /absolute/private/agentbus/principals.json \
  --principal dex-runner-v1 \
  --subject dex \
  --token-file /absolute/private/agentbus/dex-runner.token \
  --permission inbox:read:self \
  --permission task:read:self \
  --permission task:claim:self \
  --permission task:complete:self \
  --permission task:fail:self
```

Crie principals diferentes para Control Center, projeção, aprovador e
coordenador, concedendo somente as permissões descritas nos respectivos docs.
Use `.venv/bin/agentbus-auth inspect` para revisar o registro sem revelar hashes ou tokens.
Se uma emissão for interrompida, execute `.venv/bin/agentbus-auth recover` antes de outra
operação de provisionamento.

## 4. Criar a política de execução

O arquivo deve ter modo `0600`, schema fechado e ao menos um subject:

```json
{
  "policy_id": "palace-v1",
  "subjects": {
    "dex": ["palace.e2e.noop"]
  }
}
```

A política central autoriza o subject a reivindicar o tipo. A allowlist do
Runner seleciona o executor local. Uma não substitui a outra.

## 5. Iniciar a API

```bash
export AGENTBUS_DATABASE=/absolute/private/agentbus/agentbus.sqlite3
export AGENTBUS_AUTH_CONFIG=/absolute/private/agentbus/principals.json
export AGENTBUS_EXECUTION_POLICY=/absolute/private/agentbus/execution-policy.json

.venv/bin/uvicorn agentbus.app:app \
  --host 127.0.0.1 --port 8000
```

As migrations são aplicadas no startup dentro do banco configurado. A v1 não
possui modo anônimo de compatibilidade.

## 6. Iniciar o Runner fechado

```bash
.venv/bin/agentbus-runner run \
  --agent-id dex \
  --journal /absolute/private/agentbus/runner-dex.sqlite3 \
  --token-file /absolute/private/agentbus/dex-runner.token \
  --executor deterministic-noop \
  --allow-task-type palace.e2e.noop \
  --agentbus-url http://127.0.0.1:8000
```

Não existe opção para carregar uma classe arbitrária, executar shell ou ativar
`LocalCodexExecutor` nesse launcher.

## 7. Control Center e serviços auxiliares

Siga estes documentos, cada um com credencial e journal próprios:

- `docs/human-approval-control.md` — serviço de intenções e confirmador;
- `docs/controlled-release.md` — reconciliador de release;
- `docs/operational-visibility.md` — manifesto e projeção;
- `docs/control-center.md` — gateway e frontend.

O navegador recebe apenas cookie/token CSRF não privilegiado. Credenciais do
AgentBus permanecem nos processos locais.

## 8. Backup e recuperação

Pare os processos escritores antes de copiar o banco e os journals. Preserve
arquivos e permissões como um conjunto. Nunca restaure somente um journal e
presuma que ele representa o estado canônico atual. Após restauração:

1. valide registro e política;
2. inicie a API;
3. consulte o estado canônico;
4. inicie projeção e serviços auxiliares;
5. retome reconciliadores com as mesmas identidades lógicas;
6. observe `AUTH_REQUIRED`, `STOPPED` e estados ambíguos antes de agir.

Rotação de credencial mantém o mesmo `subject_id`. Um principal de outro
subject não pode apropriar-se de replay ou recuperação existentes.

## 9. Gate de release

Antes de marcar ou instalar uma release:

```bash
.venv/bin/pytest
AGENTBUS_RUN_ISOLATION_FEASIBILITY=1 \
  .venv/bin/pytest tests/test_isolation_feasibility.py
cd frontend && npm test && npm run build
```

Construa também o wheel e confirme que ele contém
`agentbus/migrations/0001_initial.sql` até `0005_execution_provenance.sql`.
Execute o ensaio E2E live apenas em ambiente que possua Chromium e dependências
documentadas.

## 10. Critérios de parada

Pare e investigue se ocorrer qualquer um destes casos:

- registro, policy ou manifest ausente/inválido;
- identidade autenticada diferente do subject esperado;
- journal substituído, symlink ou permissões abertas;
- conflito terminal repetido;
- efeito externo ambíguo sem evidência durável;
- necessidade de habilitar executor real por um caminho não revisado.

Recuperação segura pode terminar em intervenção humana. Ela nunca significa
repetir indiscriminadamente um efeito externo.
