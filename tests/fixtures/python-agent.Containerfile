# Test image built the way a host builds its own: the worker base image plus agent CLIs (fakes here).
ARG WORKER_IMAGE=localhost/agentengine-worker:test
FROM ${WORKER_IMAGE}
COPY tests/fixtures/python-codex-fixture.py /usr/local/bin/codex
COPY tests/fixtures/acp-agent-fixture.py /usr/local/bin/acp-agent
RUN chmod 0755 /usr/local/bin/codex /usr/local/bin/acp-agent
