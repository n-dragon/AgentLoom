FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY pyproject.toml /srv/pyproject.toml
COPY agentengine/ /srv/agentengine/
RUN python -m pip install --no-cache-dir /srv
COPY tests/fixtures/python-codex-fixture.py /usr/local/bin/codex
COPY tests/fixtures/acp-agent-fixture.py /usr/local/bin/acp-agent
RUN chmod 0755 /usr/local/bin/codex /usr/local/bin/acp-agent
