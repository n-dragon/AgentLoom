# Observations d’exécution par tentative (Observabilité : outils appelés par l'agent et performance de bout en bout par tentative)

Contrat : [specs/README.md §10](../specs/README.md), IA-P045. Diagnostic seul : rien ici ne change l’issue d’une tentative.

`getImperativeRun(runId)` expose sur les tentatives des étapes agent :

- `timings` : `reservedAt`, `startedAt`, `endedAt`, `cleanedAt` et les durées `queueMs`, `preparationMs` (secrets, création de l’instance), `executionMs` (inclut la granularité du polling), `finalizationMs` (collecte et nettoyage) ;
- `observations` : `status` (`complete`, `truncated`, `invalid`, `unavailable`), `engineDurationMs`, `toolCalls` (nom normalisé, statut, début, durée) et `toolTimeMs`. Un outil `unfinished` était en cours quand l’instance s’est arrêtée : c’est le premier indice pour un timeout.

Le worker du moteur écrit `/tmp/agentengine-observations.jsonl` au fil de l’eau ; le runner le lit par `podman cp` avant le nettoyage, y compris après une deadline ou une annulation. Seuls des noms d’outils, statuts et horodatages sont écrits : ni argument, ni contenu de fichier, ni sortie, ni identifiant fournisseur.

Rapport hors ligne, en lecture seule sur la base SQLite du runtime :

```bash
bun impl/cli.ts report /chemin/state.sqlite --since 2026-11-01T00:00:00Z
```

Sortie JSON par agent : nombre de tentatives, p50/p95 (rang le plus proche) des phases, de `engineDurationMs` et de `toolTimeMs`, et les 10 outils les plus coûteux et les plus fréquents (avec le nombre d’appels non terminés).

Limites : Cursor n’expose ni tokens ni coût dans son flux documenté, et `duration_api_ms` y est égal à `duration_ms` ; aucune séparation temps LLM / temps outils n’est donc revendiquée. Les durées d’outils sont mesurées par le worker à la réception des événements. Le rapport prend aussi en charge les archives mono-agent. Les nœuds agent des DAG historiques (Workflows V1 — contrat complet, orchestrateur DAG agent/code et critères de livraison) restent hors de cette collecte.

