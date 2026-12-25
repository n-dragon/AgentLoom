"""`python -m ui.server`: see ui/README.md for the CONSOLE_* variables."""
from __future__ import annotations

import os
from http.server import ThreadingHTTPServer
from pathlib import Path

from .app import App, load_client, log, make_handler
from .assistant import Assistant
from .auth import Auth
from .instances import Instances, parse_instances
from .logs import LokiLogs
from .secret_store import SERVICE_ACCOUNT, KubernetesSecrets, parse_targets


def build(env: dict[str, str]) -> App:
    loki = env.get("CONSOLE_LOKI_URL")
    targets = parse_targets(env.get("CONSOLE_SECRETS", ""))
    instances = Instances(parse_instances(env.get("CONSOLE_INSTANCES", "")))
    assistant = env.get("CONSOLE_ASSISTANT")
    return App(
        instances,
        Auth(env.get("CONSOLE_CODE", "").strip()),
        load_client(Path(__file__).resolve().parents[1]),
        LokiLogs(loki, env.get("CONSOLE_LOKI_APP_QUERY", ""), env.get("CONSOLE_LOKI_ATTEMPTS_QUERY", "")) if loki else None,
        secure_cookie=env.get("CONSOLE_SECURE_COOKIE", "1") != "0",
        secrets=KubernetesSecrets(targets, (SERVICE_ACCOUNT / "namespace").read_text().strip()) if targets else None,
        assistant=Assistant(instances, assistant, env.get("CONSOLE_ASSISTANT_TOKEN", "").strip()) if assistant else None,
    )


def main() -> None:
    try:
        app = build(dict(os.environ))
    except ValueError as error:
        raise SystemExit(f"console: {error}") from None
    host, port = os.environ.get("CONSOLE_HOST", "127.0.0.1"), int(os.environ.get("CONSOLE_PORT", "8080"))
    server = ThreadingHTTPServer((host, port), make_handler(app))
    log("started", host=host, port=port)
    server.serve_forever()


if __name__ == "__main__":
    main()
