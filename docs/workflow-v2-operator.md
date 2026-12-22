# Démarrage des workflows impératifs V2 (Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur)

La configuration du client reste du TypeScript. Le CLI démarre `WorkflowAgentEngine`, dont les workflows impératifs
sont le seul modèle depuis v5.0.0 (Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur). Terminer les runs DAG actifs avec une version antérieure avant la mise à jour :
le runtime refuse sinon de démarrer sur la base.

```ts
// AgentEngine.config.ts — exemple minimal, non connecté à la production
import { WorkflowAgentEngine } from "agentengine/workflows";

const infra = new WorkflowAgentEngine({
  backend: { kind: "podman", connection: { mode: "local" }, image: "image-pinned-by-operator" },
  storage: { kind: "sqlite", path: "./workflows-v2.sqlite" },
  concurrency: { maxActiveAttempts: 2 },
  pollIntervalMs: 1000,
  stopGraceMs: 30_000,
});

// L'opérateur enregistre ici les modèles, moteurs, agents et workflows.
// Les sources (cron, polling, webhook) restent dans le code client, qui appelle
// infra.submitWorkflow({ workflowId, input }) après start() (Retirer les triggers du cœur infraAgent).
// infra.registerEngine(new OpenCodeEngine(...));
// infra.registerImperativeWorkflow(...);
export default infra;
```

```sh
bun impl/cli.ts start ./AgentEngine.config.ts
# ou, si le bin du package est disponible :
agentengine start ./AgentEngine.config.ts
```

Le CLI conserve le processus actif (le scheduler interne peut utiliser des timers non
référencés) et reçoit SIGINT/SIGTERM pour appeler `stop()`. Il ne lance aucun
second runner, ne crée aucune source métier et n'active aucun service systemd.

## Migration opérateur — ne pas lancer en parallèle les mêmes événements

1. Construire l'image Podman de l'agent OpenCode et vérifier sa version et
   ses permissions sans secrets ni effets externes (voir [le guide du moteur](opencode-engine.md)).
2. Enregistrer les agents, validateurs, `allowedSecrets`, montages explicitement
   autorisés et workflows dans la configuration TS. Les montages hôte sont
   conditionnés par la livraison de Montages hôte déclarés pour les agents V1/V2 (backend Podman des workflows) ; SSH avec binds est suivi en Support sécurisé des bind mounts sur Podman SSH.
3. Créer un fichier SQLite **dédié** V2 pendant la transition ; ne pas réutiliser
   l'état du runner historique sans migration explicite.
4. Tester une soumission synthétique et le redémarrage de l'orchestrateur ;
   inspecter les sorties persistées, l'annulation, les conteneurs et les secrets.
5. Désactiver la source legacy correspondante **avant** d'activer l'adaptateur
   client qui soumet les mêmes workflows. Ne jamais lancer simultanément le même
   flux côté legacy et V2. AgentEngine ne déduplique pas les soumissions (Retirer les triggers du cœur infraAgent) :
   si l'adaptateur peut rejouer un appel, il conserve lui-même la trace des
   `submissionId` reçus.
6. Configurer un service user systemd avec `ExecStart` correspondant à la
   commande ci-dessus, `Restart=on-failure` et `TimeoutStopSec` compatible
   avec `stopGraceMs`. Vérifier SIGTERM, redémarrage et absence de double
   admission avant retrait définitif du legacy.

Les adaptateurs de forge et la parité métier appartiennent au client. Voir Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur
pour les étapes restantes ; la compatibilité CLI ne constitue pas une preuve de
bascule, de déploiement ni de parité avec le runner précédent.


## Recette isolée de référence

Exécuter `bun test tests/cli-workflow-start.test.ts`. Le test de redémarrage utilise
une configuration TS et une base temporaires, une soumission fictive et une étape code.
La recette WF-CLI-SIGTERM-READY distingue la création du SQLite de la disponibilité
du gestionnaire de signal. Son marqueur est réservé à la fixture.
Le second processus du test de redémarrage relit la soumission par son `submissionId`,
sans resoumettre, et doit retrouver le même run et son résultat, sans réexécution de l'étape. Cette recette ne requiert ni Podman, ni secret, ni
appel LLM ; elle précède les validations de parité de la source et du moteur côté client.


### Point de reprise d'une source et bascule (Retirer les triggers du cœur infraAgent)

Le point de reprise d’une source appartient à l’adaptateur client. Pour une source
relisible, vérifier le dernier curseur confirmé après arrêt de l'ancien consommateur
et le donner comme point de départ à l'adaptateur qui appelle `submitWorkflow`.

Chaque appel crée un run : une soumission rejouée après perte du reçu crée un second
run. Pour une bascule sans doublon, l'adaptateur doit persister, dans son propre
checkpoint, la position de source et le `submissionId` reçu avant d'avancer.

### Preuves à réunir avant une bascule réelle (Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur)

Pour chaque source, rapprocher trois valeurs qui peuvent diverger :

| Preuve | Ce qu'elle établit | Limite |
| --- | --- | --- |
| Dernière position lisible côté source et borne de rétention | La fenêtre que la source peut encore rejouer, dans sa propre unité | Ne prouve pas qu'un événement a été admis ni traité |
| Dernier checkpoint committé par l'ancien consommateur ou l'adaptateur | Le point à partir duquel la source serait relue | Une soumission peut être en cours ou son effet externe incertain |
| Dernier effet confirmé, corrélé à une identité stable | Le point jusqu'auquel on peut éviter de rejouer des effets déjà confirmés | Un reçu SQLite ne remplace pas cette preuve métier |

Consigner l'identité de la source, le sens inclusif/exclusif du curseur et la
possibilité de relire la fenêtre entre les trois valeurs. Utiliser des références
expurgées, sans exporter les états ni les logs bruts. Si la source a purgé une
partie de la fenêtre ou si un effet est incertain, ne pas avancer le checkpoint
au-delà du dernier point prouvé. Un retour arrière doit faire le même rapprochement
dans l'autre sens ; restaurer l'ancien fichier seul n'annule aucun effet produit.

Les admissions historiques restent hors de l’ordonnancement des soumissions directes (WF-SUBMISSION-LEGACY-01 : documenter le risque de collision lors du retrait des triggers). Avant toute bascule réelle, inventorier séparément les
anciens runs non terminaux et les effets inconnus, et conserver la base historique
intacte pour réconciliation.

### Mise à niveau du schéma SQLite

Arrêter l’ancienne instance et sauvegarder sa base avant de démarrer la nouvelle
version. Au premier démarrage, le runtime renomme les tables et colonnes de
soumission dans une transaction SQLite et conserve les identités et les données.
`agentengine runs` peut lire le fichier avant et après la mise à niveau. Un retour
à une ancienne version exige de restaurer la sauvegarde prise avant la migration.

### Migrer une configuration mono-agent vers v4

Arrêter les nouvelles soumissions et terminer ou annuler les runs mono-agent avec
la version précédente. Vérifier la réconciliation de leurs tentatives avant de
basculer le CLI. La base historique reste disponible pour `agentengine report`.
Le runtime v4 refuse de démarrer tant qu’une tentative historique est marquée active.

Enregistrer le même agent et son moteur dans `WorkflowAgentEngine`. Ajouter un
workflow impératif dont le handler retourne `ctx.step.agent("execute", options)`.
Déplacer la deadline de l’ancien run vers `runTimeoutMs` du workflow et choisir
le schéma de sortie de l’étape. La politique de retry de l’agent s’applique si
l’étape ne fournit pas la sienne.

Remplacer les appels directs par `submitWorkflow({ workflowId, input })`. Conserver
le `submissionId`, puis appeler `getSubmission(workflowId, submissionId)` pour
obtenir `admission.workflowRunId`. Lire ce run avec `getImperativeRun(runId)`.
Les tentatives et diagnostics se trouvent dans l’étape agent.
