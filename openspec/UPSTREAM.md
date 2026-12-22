# OpenSpec

Intégration officielle Fission-AI/OpenSpec, version épinglée **1.16.0** (licence MIT, voir LICENSE).
Source : https://github.com/Fission-AI/OpenSpec/tree/v1.16.0

Les fichiers openspec-* sous .agents/skills/ et .opencode/skills/, ainsi que les commandes .opencode/commands/opsx-*.md, sont générés par le CLI officiel :

    bash tools/openspec.sh init --tools codex,opencode --profile core --no-animation

Ils ne constituent pas une installation personnelle ChatGPT. La configuration du projet adapte les workflows au processus existant ; specs/model.ts et specs/README.md restent normatifs.

Le CLI est lancé via tools/openspec.sh avec Node.js >=22.12 et npm/npx. Ce lanceur utilise la version épinglée sans modifier l'installation globale. La première utilisation requiert un accès au registre npm ; les suivantes utilisent son cache. La télémétrie et la recherche automatique de mises à jour sont désactivées par le lanceur.

Mettre à jour la version du lanceur et régénérer les fichiers via une PR lorsque souhaité ; ne pas éditer manuellement les skills générés. La version est liée au tag ci-dessus ; aucune mise à jour automatique vers latest.
