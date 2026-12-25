# Base image of an agent attempt: Python and the AgentEngine worker, no agent CLI.
# A host extends it with its own tools and names the result in `AgentEnvironment.image`:
#
#   FROM ghcr.io/<owner>/<repo>-worker:<version of AgentEngine on the host>
#   # This image only has Python: each CLI brings its own prerequisites (Node.js for Claude Code).
#   RUN apt-get update && apt-get install -y --no-install-recommends nodejs npm \
#       && rm -rf /var/lib/apt/lists/* \
#       && npm install -g @anthropic-ai/claude-code@<pinned version>
#
# Build context: the repository root.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY pyproject.toml /srv/pyproject.toml
COPY agentengine/ /srv/agentengine/
RUN python -m pip install --no-cache-dir /srv
