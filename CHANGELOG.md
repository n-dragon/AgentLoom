# Changelog

## Non publié

- Correction : quand un run se termine, ses étapes encore `running` ou `waiting` sont fermées dans la même transaction. Une étape dont un effet a pu avoir lieu devient `indeterminate` ; les autres deviennent `failed`, avec la raison de la fin du run.

## v9.0.1

Première version publiée d'AgentLoom, sous licence Apache-2.0. Le module Python s'importe sous le nom `agentengine`.

- Workflows Python impératifs et typés (Pydantic v2, `mypy --strict`), avec journal SQLite transactionnel et rejeu après un crash.
- Agents isolés dans Podman rootless ou dans un Pod Kubernetes par tentative.
- Moteurs Claude Code, Codex, Cursor, OpenCode, et tout agent compatible ACP.
- Environnement, skills, serveurs MCP et secrets nommés par l'agent, résolus par l'hôte.
