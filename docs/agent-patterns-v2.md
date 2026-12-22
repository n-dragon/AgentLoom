# Patterns de workflows d'agents en Python

Référence **Python uniquement**, indicative et non normative. Les workflows sont des handlers `async def` et leurs étapes durables ont une clé stable dans `ctx.step`. Les modèles d'entrée/sortie sont des classes Pydantic.

| Pattern | Réalisation Python |
| --- | --- |
| ReAct | L'agent réalise sa boucle interne ; `ctx.step.agent` ne retourne que des données typées |
| Plan-and-Execute | Plan structuré, puis boucle `for` sur les étapes nommées |
| Reflection | Génération puis revue dans une boucle bornée |
| Tool use | Outils configurés dans l'environnement du moteur isolé |
| Orchestrator/Subagents | Orchestrateur renvoie les tâches, le handler sélectionne un agent typé |
| Supervisor | Routage via `if/elif`, garde-fous via `ctx.step.code` |
| Fan-out/Fan-in | `asyncio.gather(...)` puis agrégation structurée |
| MapReduce | Étapes map concurrentes, puis reduce |
| Debate | Deux agents en parallèle, puis un juge |
| Hiérarchie | Fonctions Python appelées dans le même handler, clés de step préfixées |
| Pipeline | Séquence d'`await` |
| Evaluator/Optimizer | Boucle de génération/évaluation bornée |
| Critic/Actor | Feedback typé réinjecté dans l'entrée de l'agent |
| Self-healing | Retry idempotent configuré ; remédiation explicite sur nouvelle clé |
| Human-in-the-loop | Polling externe via `code` et `sleep` ; validation manuelle native non livrée |

## Exemple : fan-out typé

```python
import asyncio

from agentengine import WorkflowContext

async def fanout(ctx: WorkflowContext[ReviewBatch]) -> ReviewSummary:
    evaluations = await asyncio.gather(*(
        ctx.step.agent(f"review-{i}", reviewer, ReviewInput(text=text))
        for i, text in enumerate(ctx.input.documents)
    ))
    return ReviewSummary(approved=sum(item.approved for item in evaluations))
```

Le code est un **idiome** et suppose la définition préalable des modèles Pydantic `ReviewBatch`, `ReviewInput`, `ReviewSummary` et de l'agent `reviewer`. Il n'affirme pas l'existence d'un produit autonome « multi-agents ».

## Invariants et limites

- Clés d'étapes stables et déterministes pour le rejeu ; sorties revalidées au retour.
- Concurrence des effets physiques bornée ; pas de réexécution implicite d'un effet externe non idempotent d'issue inconnue.
- Ni graphe déclaratif ni trigger dans le cœur.
- Une validation humaine native et des workflows imbriqués indépendants restent des fonctionnalités à spécifier/tester.

Voir [specs/README.md](../specs/README.md), [agent/domain/contracts.py](../agentengine/agent/domain/contracts.py), [workflow/domain/contracts.py](../agentengine/workflow/domain/contracts.py) et [python_tests](../python_tests). Les recettes d'anciennes versions sont accessibles dans l'historique Git.
