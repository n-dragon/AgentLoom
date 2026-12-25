# ACP — moteur Python AgentEngine

Le moteur ACP pilote tout agent qui parle l'[Agent Client Protocol](https://agentclientprotocol.com) v1 (décision Moteur ACP (Agent Client Protocol) : le worker devient client ACP). Le worker est le **client** ACP : dans l'instance isolée, il lance l'agent, ouvre une session, envoie un prompt et relit la réponse. Un seul adaptateur sert tous les agents ACP, à côté des moteurs CLI existants.

## Configuration typée

```python
from agentengine import AcpEngine, AcpEngineConfig, AgentDefinition, AgentQuota, ModelDefinition, SecretRef

engine = AcpEngine(AcpEngineConfig(
    id="opencode-acp",
    executable="opencode", args=("acp",),      # ou un adaptateur : "claude-agent-acp", "codex-acp"…
    expected_version="version-annoncée-par-l-agent",
    secret_env=("ANTHROPIC_API_KEY",),
))
model = ModelDefinition(id="acp-default", provider="acp", options={"model": "default"})
agent = AgentDefinition[Request, Result](
    id="reviewer", engine="opencode-acp", model="acp-default",
    input_model=Request, output_model=Result, quota=AgentQuota(timeout_ms=600_000),
    allowed_secrets=(SecretRef(id="ANTHROPIC_API_KEY"),),
    engine_options={"permissionPolicy": "allow"},
)
```

Adaptateur Claude (`npm i -g @agentclientprotocol/claude-agent-acp`), testé sur l'abonnement Claude :

```python
AcpEngine(AcpEngineConfig(
    id="claude-acp", executable="claude-agent-acp", expected_version="0.115.0",
    secret_env=("CLAUDE_CODE_OAUTH_TOKEN",),
    session_config={"mode": "default"},  # sinon `auto` : les outils tournent sans demande
))
# Modèles proposés par la session : default, sonnet, fable, opus, haiku.
```

- **`expected_version`** est comparée à `agentInfo.version` de la poignée de main ACP (pas à `--version`). Un écart termine la tentative avec le code 21.
- **Modèle.** `{"model": "default"}` garde le modèle de l'agent. Un autre nom est sélectionné par l'option de configuration `model` de la session (`session/set_config_option`) ; si l'agent ne la propose pas ou ne connaît pas ce modèle, la tentative échoue (code 22) plutôt que de tourner sur un autre modèle. Le modèle courant renvoyé par l'agent après le changement est vérifié avant le prompt.
- **Permissions.** L'agent demande au client avant d'agir (`session/request_permission`), **si son mode le prévoit**. `permissionPolicy` ne s'applique qu'aux demandes envoyées : `claude-agent-acp` ouvre ses sessions en mode `auto` et lance alors ses outils sans rien demander. Le mode n'est donc jamais implicite : si l'agent propose une option de catégorie `mode`, l'engine doit la fixer, par exemple `session_config={"mode": "default"}`, sinon la tentative échoue (code 22) avant le prompt ; une option ou une valeur que l'agent ne propose pas, ou non appliquée, fait échouer la tentative (code 22) avant le prompt. `permissionPolicy` vaut `"reject"` par défaut : tout est refusé. `"allow"` accorde chaque demande une fois (`allow_once`), jamais `allow_always`. Une politique fine par outil, chemin et commande relève de Permissions fines appliquées par le worker via ACP (request_permission, fs/*, terminal/*).
- **Capacités client.** Aucune n'est annoncée (`fs`, `terminal`) : l'agent utilise ses propres outils, dans l'isolation de l'instance. Toute autre requête de l'agent reçoit « Method not found ».
- **Sortie.** La réponse est le dernier bloc continu de texte de l'assistant ; elle est validée strictement contre le schéma de sortie, comme pour les autres moteurs.
- **Observations.** Les appels d'outils (`tool_call`, `tool_call_update`) alimentent les observations avec le nom ou la catégorie de l'outil et son statut, sans arguments ni contenu.

## Limites actuelles

- Le transcript opt-in (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)), les serveurs MCP de session (déclarer skills, MCP et ressources haut niveau), la reprise de session (Permission ACP routée vers un humain et reprise par session/resume) et le repli sur quota (code 27) ne sont pas pris en charge par ce moteur.
- L'image de tentative doit contenir l'exécutable de l'agent ACP et AgentEngine ≥ 6.8.0.
