# Domaine AgentEngine

AgentEngine reçoit des soumissions ciblées vers des workflows, puis suit leurs runs et tentatives. Les termes distinguent une définition réutilisable d’un travail logique et d’une session concrète.

## Langage

**Configuration AgentEngine** : Ensemble des définitions et politiques du runtime, de ses modèles, moteurs, agents et workflows. Les objets d’exécution n’en sont pas des définitions.
_Éviter_ : État opérationnel, session OpenCode.

**Définition inline / définition par référence (cible Contrat universel : tout objet de définition par référence ou inline (ad hoc))** : Une définition inline fournit directement ses données ; une référence désigne une définition à résoudre par l’appelant ou l’hôte. Les formes peuvent coexister dans une composition. Elles sont distinctes de l’identité d’un run et ne confèrent aucun droit.

**Configuration Python de démarrage** : Module Python de confiance fourni par le client, exposant `create_engine()` ou une variable `engine` configurée, chargé explicitement par le CLI.

_Éviter_ : Configuration JSON du runner historique, données d’une soumission.

**Archive SQLite hors ligne** : Copie cohérente et checkpointée d’une base historique, conservée après arrêt des écrivains, sans entrée auxiliaire WAL, SHM ou journal. Consultable en lecture seule ; distincte de la base AGPY et sans reprise de ses runs.

**Agent** : Définition réutilisable d’un comportement et de sa politique d’exécution. Une invocation de cette définition est une instance, pas un nouvel agent.
_Éviter_ : Agent pour désigner une session ou une demande.

**Soumission** : Demande explicite adressée à un agent ou workflow identifié, avec un `input` JSON. Chaque appel crée une soumission et un run distincts, identifiés par un `submission_id` attribué par le runtime (Retirer les triggers du cœur infraAgent, décision du 12 novembre 2026 : pas de clé d’idempotence client). Le cœur ne découvre pas lui-même les sources ; la déduplication éventuelle relève du client. Un identifiant d’événement antérieur à v3 ne constitue pas un identifiant de soumission.

**Adaptateur de source** : Code externe au cœur AgentEngine qui lit une forge, un webhook, un cron, une file ou toute autre source, maintient son checkpoint si nécessaire, puis appelle `submit_workflow`.
_Éviter_ : composant enregistré dans AgentEngine, état de source géré par le framework.

**Point de reprise de la source** : Position vérifiée par l’adaptateur externe dans une source relisible. Elle appartient au client et n’est ni l’identité d’un run ni un état AgentEngine.

**Demande / run logique** : Travail suivi durablement par le runner, conservant son identité au fil de tentatives sans état de travail partagé. « Run logique » désigne la demande ; une session de tentative est une instance.
_Éviter_ : Run sans préciser logique ou tentative.

**Deadline persistée** : Échéance du run logique, conservée après redémarrage. Le timer notifie l'annulation ; son retard n'étend pas l'autorisation de démarrer une tentative ou de valider son résultat.

**Instantané du rapport de runs** : Vue SQLite en lecture seule et cohérente sur les statuts des runs, leurs étapes et compteurs de tentatives. Il n’atteste pas l’arrêt des admissions.

**Tentative** : Essai d’exécution d’une demande dans son budget autorisé. Une relance est une nouvelle tentative, pas une nouvelle demande.
_Éviter_ : Demande, agent.

**AgentEngineInstance (cible séparer AgentEngine de AgentEngineInstance)** : Hôte de la bibliothèque AgentEngine, accessible par API HTTP et MCP, sans UI. Il porte l’identité, les droits, le contexte, les secrets et l’état d’exécution. Dans la cible Contrat universel : tout objet de définition par référence ou inline (ad hoc), les définitions sont fournies inline ou par référence par l’appelant, sans registre central imposé.

**Instance** : Session concrète d’une tentative avec un état de travail privé limité à sa durée de vie, pouvant recevoir des messages lorsque sa capacité le permet.
_Éviter_ : Run logique, définition d’agent.

**État de travail d’instance** : Fichiers, caches et mémoire de session propres à une tentative, perdus à sa fin et jamais restaurés dans une autre instance, sauf l’état de conversation d’une session d’agent (cible).
_Éviter_ : État de source externe, état opérationnel du runtime, résultat publié.

**Session d’agent (cible)** : Conversation durable d’un agent avec un moteur, versionnée à chaque tour et désignée par un `SessionRef` (id, version). Elle survit aux instances ; seuls les fichiers de session déclarés par le moteur sont conservés, pas le workspace.
_Éviter_ : Session de tentative (observations d’une instance, `get_attempt_session`), mémoire (Mémoire des agents : persistance entre tentatives et entre runs).

**Setup d’instance** : Préparation propre à un agent, répétée dans chaque nouvelle instance avant sa session, sans état réutilisé entre tentatives.
_Éviter_ : Construction d’image, lecture d’une source externe, reprise de session.

**État opérationnel du runner** : Données durables de progression et de traitement : déduplication, runs, tentatives, admissions et correspondances entre signatures et issues.
_Éviter_ : Mémoire de conversation de l’agent, configuration de l’agent.

**Preuve de travail** : Résultat vérifiable satisfaisant la politique de réussite du travail et son périmètre.
_Éviter_ : Log de démarrage, simple fin du runtime.

**Message d’instance** : Consigne textuelle destinée à une session précise, avec un état de livraison et de consommation.
_Éviter_ : Message à une future session, preuve d’exécution de la consigne.

**Montage** : Accès à des fichiers rendus visibles dans l’environnement d’une instance, avec un droit de lecture ou d’écriture. Un **bind hôte** rend visible un chemin hôte explicitement autorisé ; il ne provisionne pas un **volume de travail par run**, cible distincte de construire l'environnement depuis Agent + Engine. Le **volume de résultat** de Podman est propre à une tentative.
_Éviter_ : Ressource générique regroupant fichiers et API, connexion MCP.

**Connexion MCP** : Connexion d’une session à un serveur qui lui expose des outils pour interagir avec un service.
_Éviter_ : Montage de fichiers, assimilation de toute API REST à un serveur MCP.

**Skill** : Instructions réutilisables décrivant comment accomplir une tâche. Un skill ne confère pas à lui seul l’accès aux données ou aux services.
_Éviter_ : Connexion MCP, credential, montage.

**Backend d’exécution** : Mécanisme qui réalise une instance : Podman (local ou via SSH) ou Pod Kubernetes par tentative (Backend d'exécution Kubernetes (IA-P019) dans le framework). Il ne change pas l’identité du run logique.

**Reçu technique de terminaison** : Observation durable du code de sortie d’une instance précise, écrite par le runner ou son launcher. Permet la reprise après crash sans réexécution ; ne prouve pas la justesse métier.

**Appels hérités d'une tentative** : Appels d'outils de la tentative précédente d'une même étape d'agent, terminée sans sortie valide, transmis à la tentative suivante (`PriorAttemptOutcomes`, Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise). `done` : fin observée ; `in_doubt` : commencé sans résultat observé, effet inconnu. Distincts des appels nouveaux de la tentative, y compris dans les compteurs de `runs-report` (`inherited_tool_calls`).

**Transcript de tentative** : Contenu masqué et borné d'une tentative d'agent (messages, outils, résultats, erreurs, fin de stderr), publié dans ses observations seulement si le moteur l'active (`EngineConfig.transcript`, Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)). Jamais de valeur de secret injecté.
_Éviter_ : Journal, logs du Pod, payload de sortie.

**Résultat non vérifié** : Statut `unverified` du travail métier dans le profil livré, quel que soit le code de sortie ou le texte publié par l’agent.

**Nettoyage** : Retrait des ressources de l’instance, suivi indépendamment de son résultat technique. Un échec bloque une nouvelle tentative sans invalider une terminaison déjà observée.

**Préparation de tentative V1** : phase locale avant l’appel à `backend.start`, comprenant la résolution asynchrone des secrets et consommant la deadline globale. Une réservation n’implique pas qu’une instance ait démarré. Une préparation annulée est abandonnée ; lorsqu’une résolution aboutit après expiration sans lancement, le run devient timed_out et sa réservation failed/deadline_exceeded. Après appel start, une issue incertaine relève de la réconciliation. Contrat et recettes : specs/README.md, IA-B-CANCEL-PREPARATION (annulation pendant la résolution de secret peut lancer une tentative annulée) et IA-B-DEADLINE-PREPARATION (une préparation expirée lance encore backend.start après résolution du secret).

**Trace de soumission** : Projection d’observabilité corrélée par cible, `submission_id`, run et tentative. Elle ne constitue pas l’état opérationnel de référence et ne transporte pas l’input brut.

**Span de tentative** : Intervalle temporel d’une instance ayant réellement démarré, corrélé à sa demande. Une préparation seule ou une date de fin inconnue ne suffit pas à produire ce span.

## Modèle LLM déclaré (cible IA-P030)

Configuration réutilisable identifiée dans `models` : fournisseur, modèle distant et paramètres. Un agent la référence par `model_id`. À distinguer du modèle de données Python déclaré dans `agentengine/contracts.py`. Contrat cible approuvé le 23 octobre 2026, non implémenté ; schéma détaillé des paramètres et migration encore ouverts.

## JSON Schema et parsers de configuration (IA-P031)

JSON Schema 2020-12 décrit la structure commune ; les parsers JSON strict, JSONC et YAML produisent les données validées ensuite par le même chargeur sémantique. Les commentaires YAML/JSONC ne sont pas des paramètres runtime. Le schéma structurel ne remplace pas encore tous les contrats détaillés.

**Observabilité d’une fonctionnalité** : possibilité de suivre son état pertinent en direct dans l’UI et de retrouver ses événements/diagnostics après coup dans les logs retenus, avec corrélation et sans exposition de secrets. Exigence transversale cible de SPECIFICATION.md §1.4 ; distincte du résultat métier et du contrôle opérationnel.

**Instructions métier de l’agent** : Prompt de la définition d’agent, distinct des données d’entrée et des instructions communes au moteur (Définir les instructions métier sur AgentDefinition).

**Moteur d’agent** : logiciel qui orchestre une session d’agent et ses outils, distinct du modèle LLM qu’il appelle. Le profil historique OpenCode a été retiré avec le runner `scheduled_tasks/` ; l’adaptateur Cursor V1 est intégré (ticket Ajouter Cursor comme moteur d’exécution d’agents, correctif réconcilier les tentatives annulées après échec de nettoyage), avec preuve par doublure CLI en conteneur, sans qualification d’un modèle réel. Un adaptateur OpenCode V1 (Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur, `OpenCodeEngine`) est proposé avec la même preuve par doublure CLI, sans montage ni worktree. Un adaptateur Claude Code (Moteur d'exécution ClaudeCodeEngine (claude -p --output-format json), `ClaudeCodeEngine`) suit le même modèle, avec la même preuve par doublure CLI. Une définition d’agent générique porte un contrat commun sans présumer l’équivalence des moteurs.

- **Segment de log daté** : fichier dont le nom porte le début UTC du segment, distinct du début du run. Une rotation peut produire plusieurs segments pour un run. Lecture et création dès ouverture livrées par lire les segments datés sans exposer les expirés/créer les segments datés dès la première écriture. Voir SPEC §15.1.


Segments datés : la tranche créer les segments datés dès la première écriture fusionnée raccorde les écrivains globaux, workers et sorties runtime au nom `<flux>.log.YYYYMMDDTHHMMSSZ`, réouvert par bloc ; classification des erreurs sur les segments valides. Contrat et recettes : SPEC §15.1, tests/log-dated-writer.test.ts. Quatre contrôles CI verts au HEAD b0cd0ef54e185893f54f3fd43a4a6cd4971b5a6b, 353 tests réussis.


Setup approuvé (IA-P021) : coordinateur préparatoire intégré par coordinateur préparatoire et journal consolidé, budget total partagé et arrêt au premier échec. Son résultat local ne signifie ni succès métier ni activation du setup dans le runtime. Adaptateur de processus dans l'instance, nettoyage réel, logs filtrés, image et snapshots restent à raccorder. Contrat : SPEC §6.3 ; recette : tests/setup-coordinator.test.ts.


**Backend d’observabilité** : destination des traces/logs/métriques exportés, distincte du backend qui lance les tentatives. L’export SigNoz du profil historique a été retiré avec ce runner ; OpenLIT est comparé dans BENCH.md, compatibilité de bout en bout non vérifiée. Une télémétrie ou un score d’évaluation ne remplace pas l’état SQLite ni la validation du résultat.


### Frontière de DAG (WF-B-FRONTIER)
Historique : projection des nœuds prêts ou bloqués du DAG statique V1 (contrats GA-01–51, OpenSpec et validation du DAG). Retirée avec ce modèle en v5.0.0 (Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur).


### Frontière de validation de résultat (IA-B-RESULT-VALIDATION)
Validation client et conformité JSON stricte avant complétion durable. Un refus, une exception du validateur ou une valeur non JSON suit contract_invalid ; une erreur SQLite reste une erreur de persistance. JSON null n’est pas une absence de résultat. Voir specs/README.md §4/7 et résultat invalide ou validateur levant hors de la branche contract_invalid/classer les erreurs de validation des résultats.


### Registre durable des soumissions (WF-SUBMISSION-STORE)
Port interne conservant atomiquement `workflowId`, `submission_id` (attribué par le runtime), le digest canonique versionné de l’input et l’admission ciblée initiale `pending/0`. Une admission n’est pas encore un `WorkflowRun`. Les identités et digests survivent à la purge future de l’input. Voir specs/README.md §9 et Retirer les triggers du cœur infraAgent.

### Workflow impératif V2 (Workflow TypeScript impératif et étapes durables)

Workflow écrit comme une coroutine Python `async def` ordinaire ; le contrôle de flux est le code lui-même. Seul modèle de workflow depuis v5.0.0 : le DAG déclaratif V1 est retiré (Migration complète workflows V2 impératifs — engine Podman OpenCode et bascule opérateur). Les runs DAG terminés d’une base antérieure restent lisibles par `agentengine runs`.
_Éviter_ : graphe, DAG pour désigner un workflow V2.

### Étape durable
Appel `ctx.step.code|agent|now|sleep|workflow|wait_for_event` identifié par une clé explicite unique dans le run, dont l'issue est journalisée avant d'être consommée. Une étape a une ou plusieurs tentatives.
_Éviter_ : nœud, tentative.

### Attente d'événement
Étape durable `wait_for_event` : le handler attend un événement typé que l'hôte livre (`event_waits.signal`), ou une échéance. Une approbation humaine est un événement (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable).
_Éviter_ : étape d'approbation, trigger.

### Run suspendu
Run `waiting` : il n'a plus que des attentes d'événement, ne tient ni slot, ni tentative, ni coroutine, et reprend par replay.
_Éviter_ : run en pause (action d'un opérateur, Pause et reprise opérateur d'un run durable, journalisées (gel sans annulation)).

### Replay
Réexécution du handler depuis le début lors d'une reprise : les étapes journalisées rendent leur issue persistée sans réexécution physique.
_Éviter_ : retry (nouvelle tentative), reprise par checkpoint.

### Divergence de replay
Écart entre le chemin rejoué et le journal (clé, type, agent ou empreinte d'entrée différents, étape journalisée non rappelée, nouvelle étape avant la fin du journal, sortie committée que sa validation ne permet plus de rejouer). Fatale : `replay_divergence`, avant tout nouvel effet.

### Résultat inconnu
Issue d'une tentative démarrée et non committée dont l'effet a pu avoir lieu (crash, arrêt, résultat distant irrécupérable). Relancée seulement pour une étape idempotente, sinon le run est `indeterminate`.

### Amélioration mesurée
Boucle qui propose une modification d'un candidat (prompt, règle, skill…), la compare à l'actuel sur des cas de test cachés et rend un verdict. Elle n'adopte rien.
_Éviter_ : auto-modification, optimisation en ligne.

### Message de guidage (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn))
Texte (ou modèle Pydantic sérialisé en JSON) remis à la session d'une tentative d'agent **en cours**, sans la relancer : `steer_agent_attempt`. Journalisé `requested` avant la remise, puis `delivered`, `refused` ou `unknown`, et `confirmed` quand le worker a la preuve qu'il est entré dans la conversation du moteur ; jamais remis deux fois ni au rejeu. Moteurs fournis : sur option `steer=True`. Il ne change ni le modèle, ni les droits, ni l'environnement, ni le schéma de sortie.
_Éviter_ : relance, reprise de session (après la fin), demande humaine (à l'initiative de l'agent).

### Banc d'essai
Ensemble de cas (`BenchCase`), définis à la main ou tirés de l'historique, séparés par le framework en cas de réglage, montrés à l'agent qui propose, et cas de test, cachés.
_Éviter_ : benchmark pour désigner BENCH.md, qui compare des produits.

### Version épinglée
Version de définition (`id@version`) fixée à un run impératif au passage de `queued` à `running`, après l’admission ; le run n'est jamais rejoué avec une autre version.
### Plan d’environnement résolu (construire l'environnement depuis Agent + Engine)

Cible : description immuable de l’environnement d’une tentative, séparée des variables effectives du processus. La primitive d’instantané ne résout ni l’image, ni les ressources, ni les secrets. Voir WF-ENV-PLAN-SNAPSHOT dans [les contrats](specs/README.md).

**Révision d’environnement** : digest d’image ou de ressource résolue. Les digests d’un run restent identiques entre tentatives (construire l'environnement depuis Agent + Engine).
