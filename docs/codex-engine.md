# Codex — moteur Python AgentEngine

L'adaptateur CLI `codex` est déclaré avec `CLIEngine` et `EngineConfig` dans `agentengine/engines.py`. Il **prépare** les arguments ; le worker Python s'exécute uniquement dans une instance Podman/Kubernetes isolée. Le moteur ne démarre jamais un fournisseur sur l'hôte.

## Configuration typée

```python
from agentengine import AgentDefinition, AgentQuota, CLIEngine, EngineConfig, ModelDefinition, SecretRef, StrictModel

class Request(StrictModel):
    question: str

class Result(StrictModel):
    answer: str

engine = CLIEngine(EngineConfig(
    id="codex",
    provider="codex",
    expected_version="exact-cli-version",
    secret_env=("CODEX_API_KEY",),
))
model = ModelDefinition(
    id="model-codex",
    provider="codex",
    options={"model": "provider-model-id"},
)
agent = AgentDefinition[Request, Result](
    id="reviewer",
    engine="codex",
    model="model-codex",
    prompt="Analyse la requête et réponds en JSON conforme au schéma.",
    input_model=Request,
    output_model=Result,
    quota=AgentQuota(timeout_ms=60_000),
    engine_options={"sandbox": "read-only"},
    allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
)
# workflow_engine.register_engine(engine)
# workflow_engine.register_model(model)
# workflow_engine.register_agent(agent)
```

Les identifiants de version et de modèle sont des **valeurs fictives à remplacer**. Le `SecretResolver` est fourni à `WorkflowAgentEngine` et résout uniquement les références autorisées à chaque tentative ; jamais de valeur de secret dans la définition ou les arguments CLI.

Les options autorisées sont sandbox et instructions. Codex exige explicitement des noms de secrets ; la source des credentials et la facturation dépendent de l'opérateur.

## Sécurité et limites

- La sortie brute du fournisseur est toujours contrôlée par Pydantic strict via le modèle `Result`.
- Les arguments CLI sont allowlistés ; toute option non reconnue est rejetée.
- Un lancement interrompu dont l'issue externe est incertaine devient `indeterminate`, pas une nouvelle tentative silencieuse.
- La CI vérifie l'adaptateur avec **un CLI factice dans Podman ou kind**, pas avec un compte fournisseur réel.

Voir le guide Python, [la spécification](../specs/README.md) et le module moteurs.
