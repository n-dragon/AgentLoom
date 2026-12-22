FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates openssh-client \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 1000 vscode
ENV PATH="/home/vscode/.local/bin:$PATH"
USER vscode
WORKDIR /workspaces/AgentEngine
