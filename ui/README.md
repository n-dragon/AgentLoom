# AgentEngine UI

Client de configuration et d'observation de référence, et serveur facultatif qui le relie à des instances. Indépendants d'AgentEngineInstance et du package Python.

## Démarrer

Depuis la racine du dépôt :

```bash
python -m http.server 8080 --bind 127.0.0.1 --directory ui
```

Ouvrir http://127.0.0.1:8080. Aucun build, npm ou service externe requis. Servir uniquement ce dossier sur l'interface locale ; ne pas exposer un éditeur non authentifié en production.

## Fonctions

- Agents : instructions, moteur/modèle configurés par l'hôte, références de classes Pydantic, quota (délai et tentatives), environnement, skills, MCP et identifiants de secrets.
- Workflows : version, quota (délai et budget du run), modèles Pydantic et référence à un handler Python impératif de confiance (`package.module:symbol`). Pas de DAG ni d'exécution de code depuis le navigateur.
- Model providers : type de moteur qui sert les modèles, préfixe de modèle (OpenCode, ACP) et noms des secrets. L'export donne ces noms dans `provider_secrets`, à reporter dans `secret_env` du moteur.
- Models : identifiant stable, fournisseur et nom du modèle chez lui ; exportés en `ModelDefinition`. Un agent propose les modèles créés et accepte aussi un identifiant configuré par l'hôte.
- MCP servers : commande, arguments stdio et noms des secrets du résolveur hôte. Le transport HTTP distant reste à implémenter dans le runtime.
- Skills : nom, description, instructions, répertoire du résolveur et téléchargement de `SKILL.md`.
- Triggers : brouillons inactifs, avec source et workflow cible (Réintroduire le concept de Trigger dans AgentEngine). Aucun scheduler, webhook ni lancement automatique.
- Overview : runs qui demandent une action (échec, délai dépassé, issue indéterminée), coût rapporté, puis définitions.
- Workflow Runs : chaque run avec ses étapes, tentatives, durée, tokens et coût rapportés par `runs-report`.
- Agent Runs : inspection en lecture seule des étapes agents, statuts, compteurs de tentatives et diagnostics disponibles.
- Avec un hôte connecté (facultatif) : état et dernier résultat de chaque instance sur l'accueil, page Follow-up des rapports écrits par les instances, et détail d'un run (entrée, résultat et code du workflow, sortie et durée de chaque fonction, interactions des agents, logs).
- Secrets (facultatif, si l'hôte a un coffre) : créer, remplacer et supprimer une valeur par groupe d'instances. Une valeur enregistrée n'est plus jamais affichée, ni gardée dans le workspace ou les exports.
- Assistant (facultatif, si l'hôte en a un), ouvert par le bouton Ask de toutes les pages : une conversation avec un workflow AgentEngine qui répond aux questions sur les instances et leurs runs, et propose des définitions et des modules Python. Chaque proposition est validée puis affichée champ par champ ; rien ne change avant le clic sur Apply. Pour comprendre sans rien écrire : « Explain » sur chaque run, étape d'agent et définition, « Explain this page » dans le panneau. L'assistant lit au besoin le code Python du workflow (`source` du détail d'un run) ; la réponse est dans la langue du navigateur.
- Recherche globale : tous les concepts affichés et rapports chargés, filtre par type, navigation vers chaque résultat.

Les formulaires valident les champs et les références locales. L’éditeur de référence conserve une seule version par ID de workflow ; les options avancées (engine_options, retired, etc.) restent dans la configuration Python de l’opérateur. Les identifiants sont immuables après création ; une définition référencée ne peut pas être supprimée. Les modèles et handlers doivent exister dans les modules Python de confiance de l'opérateur. Les capacités des moteurs et droits restent vérifiés par l'hôte.

## Persistance et intégration

La persistance est exclusivement à la main de l’hôte. Par défaut, le client conserve les définitions **en mémoire pendant la session** ; recharger la page efface cet état. Aucun localStorage/sessionStorage, aucun registre du moteur et aucun accès direct à une base SQLite. **Ne jamais saisir de mots de passe, tokens ou valeurs de secrets dans les définitions** : seuls des identifiants y sont attendus. La page Secrets d'un hôte connecté est le seul endroit prévu pour une valeur. Les instructions et arguments sont des données de configuration, pas des données protégées par un coffre.

- **Export JSON** puis **Import JSON** : sauvegarde/restauration du workspace, incluant les brouillons de triggers ; l'import remplace le workspace après confirmation.
- **Export Python** : module `agentengine_definitions.py` contenant `models`, `provider_secrets`, `agents`, `workflows` et un `catalog` (`HostCatalog`). Il suit les contrats AgentEngine v10 ; il ne démarre pas le moteur et exclut les brouillons de triggers.

Exemple d'intégration après revue du module exporté, dans la configuration Python de confiance de l'opérateur :

```python
from agentengine import HostCatalog
from agentengine_definitions import models, agents, workflows, catalog

# Construire le moteur avec les backends, modèles, moteurs et secrets de l'hôte.
# Composer les entrées du catalogue avec les environnements de l'opérateur :
host_catalog = HostCatalog(
    environments=operator_environments,
    skills=catalog.skills,
    mcp_servers=catalog.mcp_servers,
)
# Passer host_catalog aux EnvironmentResolver, SkillResolver et McpResolver.
# Une fois engine configuré, avant engine.start() :
for model in models.values():
    engine.register_model(model)
for agent in agents.values():
    engine.register_agent(agent)
for workflow in workflows.values():
    engine.register_workflow(workflow)
```

Placer les fichiers SKILL.md téléchargés dans les dossiers renseignés, autorisés par le backend. Vérifier les commandes MCP et les imports avant d'utiliser l'export. Le client ne lance aucun code utilisateur et ne contacte aucun serveur MCP.

## Adaptateur de l’hôte

L'hôte sert les fichiers statiques et peut remplacer `ui/host-adapter.mjs` par son implémentation du port suivant (aucun endpoint ni technologie de stockage imposé) :

```js
export const hostAdapter = {
    label: 'Host workspace',
    description: 'Persistence managed by the host.',
    async loadWorkspace() { return hostReadDefinitions(); }, // fonction fournie par l’hôte
    async saveWorkspace(snapshot) { await hostWriteDefinitions(snapshot); },
    async loadRunsReport() { return hostReadRunsReport(); }, // facultatif, lecture seule
    async loadInstances() { return hostReadInstances(); }, // facultatif : état des instances
    async loadReports() { return hostReadReports(); }, // facultatif : rapports écrits par les instances
    async loadRunDetail(run) { return hostReadRun(run); }, // facultatif : détail à l'ouverture d'un run
    async loadSecrets() { return hostSecretNames(); }, // facultatif : [{target, names, error}], jamais de valeur ; null sans coffre
    async saveSecret(target, name, value) { await hostWriteSecret(target, name, value); }, // avec loadSecrets
    async deleteSecret(target, name) { await hostDeleteSecret(target, name); }, // avec loadSecrets
    async assistantReady() { return true; }, // facultatif, avec askAssistant : faux si aucun assistant n'est configuré
    async askAssistant(question) { return hostAsk(question); }, // facultatif : formes Question et Reply de ui/assistant/contracts.py
    secretsNote: 'When instances read a change.', // facultatif
    signOutUrl: '/logout', // facultatif
};
```

Les fonctions `host…` du code d’exemple sont à implémenter par l'hôte ; [`ui/server`](server) en est une implémentation, qui fixe la forme de chaque réponse. Le snapshot de définition comprend les sept listes `agent`, `workflow`, `model`, `provider`, `mcp`, `skill`, `trigger` ; `model` et `provider` peuvent manquer dans un export antérieur.

`ephemeral: true` (facultatif, posé par l’adaptateur par défaut) déclare que les écritures ne survivent pas à la page : l’UI signale les modifications non exportées et demande confirmation avant de quitter.

Le navigateur ne valide une modification affichée qu'après le succès de saveWorkspace. L'hôte doit contrôler l'identité, les droits (y compris les références et les secrets), la concurrence entre clients et les erreurs. Une erreur de chargement bloque les écritures. Le CSP par défaut autorise les requêtes vers la même origine seulement ; le déploiement peut adapter sa politique. Aucune connexion réseau n'est effectuée par l'adaptateur par défaut.

## Workflow Runs et Agent Runs

Le rapport JSON est fourni par l'hôte (via loadRunsReport) ou importé à la main :

```bash
agentengine runs-report DATABASE --limit 100 > runs.json
```

Ouvrir Workflow Runs ou Agent Runs puis Import run report : le même rapport alimente les deux pages et l'accueil. Une mesure non rapportée par le moteur s'affiche comme telle, jamais comme zéro ; un rapport antérieur à la v10, sans `usage` ou sans `failure_reason` par tentative (v6), reste accepté. Chaque étape de type agent correspond à une exécution logique (identifiée par le couple workflow_run_id / step_key) et peut comporter plusieurs tentatives. Le rapport est un instantané en mémoire, non inclus dans les exports de configuration. Ce rapport ne porte que des métadonnées : aucun payload, durée d’agent, identifiant de tentative inventé ni action de contrôle d’exécution. Rafraîchir le rapport via l’adaptateur pour les données nouvelles.

## Serveur de console (`ui/server`)

Serveur Python facultatif, bibliothèque standard seule. Il n'écrit que des secrets (si `CONSOLE_SECRETS` est défini) et ne lance que des runs de l'assistant (si `CONSOLE_ASSISTANT` est défini). Il sert le client derrière un code d'accès et réunit plusieurs instances. Il ne les lit que par HTTP et n'importe jamais `agentengine` : une seule console observe des instances de versions différentes.

```bash
CONSOLE_CODE=un-code-d-au-moins-12-caracteres CONSOLE_SECURE_COOKIE=0 \
CONSOLE_INSTANCES=mon-instance=http://127.0.0.1:8081 python -m ui.server
```

| Variable | Rôle |
| --- | --- |
| `CONSOLE_CODE` | Code d'accès, 12 caractères au moins. Le changer ferme toutes les sessions. |
| `CONSOLE_INSTANCES` | `nom=url,…`, instances à lire. |
| `CONSOLE_HOST`, `CONSOLE_PORT` | Écoute, `127.0.0.1:8080` par défaut. |
| `CONSOLE_SECURE_COOKIE` | `1` par défaut (HTTPS exigé) ; `0` pour un essai local en HTTP. |
| `CONSOLE_LOKI_URL` | Facultatif : logs lus dans Loki. |
| `CONSOLE_LOKI_APP_QUERY`, `CONSOLE_LOKI_ATTEMPTS_QUERY` | Requêtes LogQL du déploiement, avec `$instance` et `$attempts` (`id\|id\|…`). Vide : section absente. |
| `CONSOLE_ASSISTANT`, `CONSOLE_ASSISTANT_TOKEN` | Facultatif : nom de l'assistant dans `CONSOLE_INSTANCES`, et son `ASSISTANT_TOKEN`. |
| `CONSOLE_SECRETS` | Facultatif, dans Kubernetes : `groupe=secret-kubernetes,…`, Secrets déjà créés où écrire. Le compte de service a besoin de `get` et `patch` sur ces seuls Secrets. |

- **Contrat d'une instance** : `/runs-report.json`, `/runs.json`, `/runs/<submission>.json`, `/health` et, facultatif, `/report.json`. Formes dans [`instances.py`](server/instances.py). Une instance injoignable ou illisible est nommée et ne masque jamais les autres.
- **Secrets** : un groupe réunit les instances qui lisent les mêmes valeurs ; chaque instance ne monte que le sien. À elle de relire le Secret, par exemple dans son `SecretResolver`. L'API de la console ne renvoie que les noms, mais son compte de service peut lire ces Secrets. Autre coffre : implémenter `SecretStore` ([`secret_store.py`](server/secret_store.py)).
- **Autre source de logs** : implémenter `LogSource` ([`logs.py`](server/logs.py)).
- **Exposition** : derrière un proxy HTTPS qui **remplace** `X-Forwarded-For` (limite d'essais par adresse). Le détail d'un run montre entrées, sorties, code et transcripts à toute personne qui a le code d'accès ; elle peut aussi remplacer ou supprimer les secrets de `CONSOLE_SECRETS`.
- **Non enregistré par le journal, donc absent** : l'entrée de chaque étape (seule son empreinte est gardée) et le nom de la fonction Python exécutée. Le code affiché est celui déployé maintenant, pas forcément celui du run.

## Assistant (`ui/assistant`)

Instance AgentEngine facultative, dans son propre processus : chaque message est un run du workflow `console-assistant`. Des étapes de code lisent les autres instances ; l'agent, isolé et sans outil, répond ou nomme les runs à lire (deux séries de trois lectures au plus). Ses runs apparaissent dans la console comme ceux des autres instances.

```bash
ASSISTANT_TOKEN=un-jeton-d-au-moins-16-caracteres ASSISTANT_DB=/var/lib/assistant/runs.sqlite \
ASSISTANT_IMAGE=mon-image-de-tentative ASSISTANT_ENGINE_VERSION=version-exacte ASSISTANT_MODEL=nom-du-modele \
ASSISTANT_SECRETS=ANTHROPIC_API_KEY ANTHROPIC_API_KEY=… python -m ui.assistant
```

| Variable | Rôle |
| --- | --- |
| `ASSISTANT_TOKEN` | Exigé pour lancer un run ; le même que `CONSOLE_ASSISTANT_TOKEN`. |
| `ASSISTANT_PROVIDER` | `claude-code` par défaut, ou `codex`, `cursor`, `opencode`. |
| `ASSISTANT_ENGINE_VERSION`, `ASSISTANT_MODEL` | Version exacte du CLI dans l'image de tentative, et nom du modèle. |
| `ASSISTANT_SECRETS` | Noms des variables d'environnement transmises au moteur, séparés par des virgules. |
| `ASSISTANT_SECRETS_DIR` | Facultatif : dossier où un fichier du nom d'un secret l'emporte sur sa variable, relu à chaque tentative (par exemple un groupe de `CONSOLE_SECRETS` monté). |
| `ASSISTANT_BACKEND`, `ASSISTANT_IMAGE`, `ASSISTANT_NAMESPACE` | `podman` (défaut) ou `kubernetes`, image de tentative, namespace Kubernetes. |
| `ASSISTANT_INSTANCES` | Facultatif : `nom=url,…`, instances lues pour répondre, avec les mêmes noms que `CONSOLE_INSTANCES`. |
| `ASSISTANT_DB` | Journal SQLite des runs. |
| `ASSISTANT_HOST`, `ASSISTANT_PORT` | Écoute, `127.0.0.1:8091` par défaut. |

- **Envoyé au modèle** : la conversation, les définitions, les noms des secrets, la page affichée, et ce qui est lu des instances (état, derniers runs, entrée, sorties et derniers messages d'agent des runs consultés). Un message ou une définition qui ressemble à une valeur de secret est refusé avant l'envoi ; ce filtre ne connaît que les formats courants. Le tout reste dans le journal de l'assistant, lisible sans jeton comme celui des autres instances.
- **Mémoire** : la conversation vit dans la page et repart entière à chaque message, faute de session reprenable (Relancer la même session d'un agent entre les étapes d'un workflow). Au-delà de 46 Ko, lectures comprises, les messages les plus anciens sont laissés de côté et la réponse le dit.
- **Consignes** : [`guide.md`](assistant/guide.md) est le prompt. Le mettre à jour quand les contrats AgentEngine changent.
- **Limite** : l'assistant ne lit ni Loki, ni les dépôts, ni la documentation complète d'AgentEngine. Il ne voit ni les moteurs ni les environnements de l'hôte, et ne lance, n'arrête et n'installe rien sur les instances. Il reste à exporter, relire et déployer.

## Architecture et validation

Ni le client ni son serveur ne font partie d'AgentEngineInstance (séparer AgentEngine de AgentEngineInstance) ou du wheel `agentengine`, et ils ne dépendent pas de ses futurs endpoints HTTP/MCP. Contrat universel : tout objet de définition par référence ou inline (ad hoc) reste compatible : les définitions appartiennent à l'appelant, sans nouveau registre imposé. L'adaptation à l'API d'instance, les comptes par personne, le suivi live des runs et l'activation des triggers restent des sujets séparés.

```bash
python -m pip install .
node --test ui/*.test.mjs
python -m pytest -q python_tests/test_ui_server.py python_tests/test_ui_assistant.py
```

Les recettes utilisent uniquement des définitions et modules Python factices. Voir la proposition OpenSpec UI réutilisable pour explorer et configurer les objets du domaine AgentEngine.

Recette complète facultative avec Playwright installé dans l'environnement de test (aucune dépendance frontend de production) : démarrer le serveur ci-dessus puis lancer `node ui/browser-smoke.cjs`. Le script utilise le Chromium de Playwright, ou `CHROMIUM_PATH` si fourni, et accepte `UI_URL` (par défaut localhost:8080). Il crée les sept objets, vérifie le rechargement éphémère et la restauration JSON, l’édition, les exports, les références, les Agent Runs, la recherche globale et le layout mobile.
