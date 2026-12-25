# Cursor — moteur Python AgentEngine

L'adaptateur CLI `cursor` est déclaré avec `CLIEngine` et `EngineConfig` dans `agentengine/engines.py`. Il **prépare** les arguments ; le worker Python s'exécute uniquement dans une instance Podman/Kubernetes isolée. Le moteur ne démarre jamais un fournisseur sur l'hôte.

## Configuration typée

```python
from agentengine import AgentDefinition, AgentQuota, CLIEngine, EngineConfig, ModelDefinition, SecretRef, StrictModel

class Request(StrictModel):
    question: str

class Result(StrictModel):
    answer: str

engine = CLIEngine(EngineConfig(
    id="cursor",
    provider="cursor",
    expected_version="exact-cli-version",
    secret_env=("CURSOR_API_KEY",),
))
model = ModelDefinition(
    id="model-cursor",
    provider="cursor",
    options={"model": "provider-model-id"},
)
agent = AgentDefinition[Request, Result](
    id="reviewer",
    engine="cursor",
    model="model-cursor",
    prompt="Analyse la requête et réponds en JSON conforme au schéma.",
    input_model=Request,
    output_model=Result,
    quota=AgentQuota(timeout_ms=60_000),
    engine_options={"mode": "ask"},
    allowed_secrets=(SecretRef(id="CURSOR_API_KEY"),),
)
# workflow_engine.register_engine(engine)
# workflow_engine.register_model(model)
# workflow_engine.register_agent(agent)
```

Les identifiants de version et de modèle sont des **valeurs fictives à remplacer**. Le `SecretResolver` est fourni à `WorkflowAgentEngine` et résout uniquement les références autorisées à chaque tentative ; jamais de valeur de secret dans la définition ou les arguments CLI.

Pour Cursor, le backend injecte CURSOR_API_KEY par tentative. Les options autorisées sont `mode`, `allowWrites`, `instructions`, `trust` et `permissions`. Les appels réels doivent être validés avec une version exacte du CLI avant exploitation.

## Écriture quand « Run Everything » est désactivé (Moteur Cursor inutilisable en écriture quand « Run Everything » est désactivé par l'équipe (--force refusé) : besoin de --trust + permissions)

`allowWrites=True` ajoute `--force`, que refuse une équipe dont l'administrateur a désactivé « Run Everything ». Dans ce cas :

```python
engine_options={
    "mode": "agent",
    "trust": True,  # --trust : work/ est neuf et propre à la tentative
    "permissions": {"allow": ["Shell(git)", "Shell(ls)", "Write(**)"], "deny": []},
}
```

Le worker écrit `work/.cursor/cli.json` (`{"permissions": ...}`, mode 0600) avant de lancer `agent --print --trust …`, sans `--force`. `permissions` exige le mode `agent` ; chaque entrée a la forme `Type(motif)`, 64 au plus par liste, sans doublon.

Codes techniques propres à Cursor (en plus de 22, 27 et 28) : **29** `provider_policy_denied`, `--force` refusé par la politique d'équipe ; **30** `workspace_trust_required`, répertoire de travail non approuvé (ajouter `trust`).

## Sécurité et limites

- La sortie brute du fournisseur est toujours contrôlée par Pydantic strict via le modèle `Result`.
- Les arguments CLI sont allowlistés ; toute option non reconnue est rejetée.
- Un lancement interrompu dont l'issue externe est incertaine devient `indeterminate`, pas une nouvelle tentative silencieuse.
- La CI vérifie l'adaptateur avec **un CLI factice dans Podman ou kind**, pas avec un compte fournisseur réel.

Voir le guide Python, [la spécification](../specs/README.md) et le module moteurs.
