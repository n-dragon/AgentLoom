#!/usr/bin/env bash
# Project-scoped launcher. Does not install or update a global CLI.
set -euo pipefail
command -v node >/dev/null || { echo 'OpenSpec requires Node.js >=22.12.0 and npm.' >&2; exit 1; }
command -v npx >/dev/null || { echo 'OpenSpec requires npm/npx.' >&2; exit 1; }
node -e 'const [a,b]=process.versions.node.split(".").map(Number); if(a<22||(a===22&&b<12)){console.error("OpenSpec requires Node.js >=22.12.0");process.exit(1)}'
export OPENSPEC_TELEMETRY=0
export OPENSPEC_NO_UPDATE_CHECK=1
exec npx --yes --package=@fission-ai/openspec@1.16.0 -- openspec "$@"
