# AgentLoom

> A provider-agnostic infrastructure for isolated, durable and composable agent execution.

Bibliothèque **Python 3.12+** pour écrire des workflows qui combinent code et agents, typés de bout en bout, rejoués sans perte après un crash, et dont chaque agent tourne isolé dans Podman ou Kubernetes avec le moteur de son choix (Claude Code, Codex, Cursor, OpenCode, ACP).

## Installation

Pas encore sur PyPI. Le module s'importe sous le nom `agentengine`.

```bash
python -m pip install 'git+https://github.com/n-dragon/AgentLoom'
```

## Exemple

```python
from agentengine import StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota

class Input(StrictModel):
    name: str

class Output(StrictModel):
    greeting: str

async def greet(ctx: WorkflowContext[Input]) -> Output:
    async def make(payload: Input) -> Output:
        return Output(greeting=f"Hello, {payload.name}!")
    return await ctx.step.code("greeting", ctx.input, make, output_model=Output)

workflow = WorkflowDefinition[Input, Output](
    id="hello", version="1", quota=WorkflowQuota(timeout_ms=60_000),
    input_model=Input, output_model=Output, handler=greet,
)
```

Lancer l'exemple complet ([`examples/python_hello_config.py`](examples/python_hello_config.py)) :

```bash
agentengine run-once examples/python_hello_config.py hello --input '{"name":"World"}'
agentengine runs examples/python_hello_config.sqlite
```

Une étape d'agent s'écrit comme une étape de code (`ctx.step.agent(...)`) : sa sortie est validée par un modèle Pydantic strict et journalisée, donc rejouée à l'identique après un redémarrage.

## Environnement d'un agent

L'agent nomme ce dont il a besoin : son environnement, ses skills, ses serveurs MCP, ses secrets. L'hôte dit ce que ces noms recouvrent sur sa machine, et le backend met tout en place avant de lancer le moteur.

```python
agent = AgentDefinition[Input, Output](..., environment=EnvironmentRef(id="coder/python"))

catalog = HostCatalog(environments={
    "coder/python": AgentEnvironment(
        image="registry.example/agents/coder:3",
        resources=AgentResources(cpu="2", memory="4Gi"),
    ),
})
engine = WorkflowAgentEngine(config, backend, secrets, environment_resolver=catalog)
```

## Composants

| Source | Rôle |
| --- | --- |

Les invariants sont décrits dans [`specs/README.md`](specs/README.md).

## Console web

[`ui/`](ui/README.md) est une console facultative, hors du paquet Python : créer et exporter des agents et des workflows, et suivre les runs, leurs étapes et leur coût. Sans dépendance ni build :

```bash
python -m http.server 8080 --bind 127.0.0.1 --directory ui
```

Un serveur (`ui/server`) la relie à des instances derrière un code d'accès, et un assistant (`ui/assistant`) répond aux questions sur les runs.

## Développement

```bash
python -m pip install -e '.[dev]'
python -m mypy agentengine python_tests
python -m pytest -q python_tests
```

La CI vérifie aussi un Podman rootless réel et un cluster Kubernetes éphémère (kind), avec des CLI de fournisseur factices : aucun appel payant.

## Licence

Apache-2.0, voir [LICENSE](LICENSE).
