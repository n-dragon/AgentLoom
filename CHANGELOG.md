# Changelog

## Non publié

- `ctx.step.wait_for_event(...)` attend un événement typé ou une réponse humaine, avec échéance, sans garder de slot : le run passe à l'état `waiting`, puis reprend par rejeu. L'hôte lit les attentes avec `engine.event_waits.pending()` et répond avec `engine.event_waits.signal(...)`.
- `engine.steer_agent_attempt(...)` envoie un message à une tentative d'agent en cours, sans la relancer (Claude Code, Codex et ACP, sur option `steer=True`). Vérifié avec des agents simulés seulement pour Claude Code et Codex.
- Une nouvelle tentative d'agent reçoit les appels d'outils de la tentative précédente qui a échoué (`prior_attempt_outcomes`).
- Module `agentengine/improvement` : `improvement_workflow(...)` compare un candidat et une proposition sur des cas de test, et rend un verdict. L'hôte décide de l'adoption.
- Console web facultative dans `ui/` : définitions, suivi des runs, serveur relié à plusieurs instances et assistant.
- `record_submission(..., submission_id=...)` est idempotent : même identifiant et même entrée rendent la soumission existante.
- Les rapports de runs et la CLI lisent via le port `WorkflowStore`, donc aussi avec un stockage fourni par l'hôte.
- `worker.Containerfile` : image de base d'une tentative d'agent. L'hôte l'étend avec ses CLI. `examples/kubernetes/orchestrator-access.yaml` : droits Kubernetes limités à un namespace.
- **Changement de comportement** : le worker refuse une requête d'un hôte d'une autre version. Reconstruire les images de tentative avec la version de l'hôte.
- **Changement de comportement** : Claude Code et OpenCode ne chargent plus la configuration, les skills ni les instructions du dossier de travail ; seul ce que l'agent déclare est chargé. OpenCode sans configuration opérateur n'a que les outils de lecture, et refuse de démarrer si le dossier de travail contient une configuration OpenCode.
- **Rupture** pour une implémentation tierce de `StepPort`, `RunJournal` ou `WorkflowStore` : de nouvelles méthodes sont à implémenter.
- Base SQLite : schéma 11, migration automatique. Une version plus ancienne ne lit plus la base : la sauvegarder avant la mise à jour.
- Corrections : une requête que le worker ne comprend pas devient un échec certain ; une réponse d'agent qui n'est pas du JSON est signalée à la tentative suivante.

## v10.0.0

- **Rupture** : `AgentDefinition.quota: AgentQuota` remplace `run_timeout_ms` et `retry` ; `WorkflowDefinition.quota: WorkflowQuota` remplace `run_timeout_ms`. `RetryPolicy` est retiré.
- `WorkflowQuota(max_tokens=..., max_cost_usd=...)` plafonne le budget cumulé d'un run, sous-workflows compris.
- `EngineRuntimeConfig(store=...)` : l'hôte peut fournir son propre stockage, conforme au port `WorkflowStore`.

| Avant (v9) | Après (v10) |
| --- | --- |
| `AgentDefinition(..., run_timeout_ms=X)` | `AgentDefinition(..., quota=AgentQuota(timeout_ms=X))` |
| `AgentDefinition(..., run_timeout_ms=X, retry=RetryPolicy(max_attempts=N))` | `AgentDefinition(..., quota=AgentQuota(timeout_ms=X, max_attempts=N))` |
| `WorkflowDefinition(..., run_timeout_ms=X)` | `WorkflowDefinition(..., quota=WorkflowQuota(timeout_ms=X))` |

## v9.1.0

- Les secrets d'un moteur (`ExecutionEngine.secret_env`) forment un pool : une tentative ne reçoit que ceux que l'agent autorise dans `allowed_secrets`.
- Un secret autorisé par l'agent mais absent du pool et de ses serveurs MCP fait échouer la tentative (`secret_resolve_failed`).
- Quand un run se termine, ses étapes encore `running` ou `waiting` sont fermées dans la même transaction. Une étape dont un effet a pu avoir lieu devient `indeterminate` ; les autres deviennent `failed`, avec la raison de la fin du run.

## v9.0.1

Première version publiée d'AgentLoom, sous licence Apache-2.0. Le module Python s'importe sous le nom `agentengine`.

- Workflows Python impératifs et typés (Pydantic v2, `mypy --strict`), avec journal SQLite transactionnel et rejeu après un crash.
- Agents isolés dans Podman rootless ou dans un Pod Kubernetes par tentative.
- Moteurs Claude Code, Codex, Cursor, OpenCode, et tout agent compatible ACP.
- Environnement, skills, serveurs MCP et secrets nommés par l'agent, résolus par l'hôte.
