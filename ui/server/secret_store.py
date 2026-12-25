"""Write-only secrets for the instances: the console can list names, set and delete values, never show them.

A target is a group of instances that read the same secrets, so that an instance only receives its own.
"""
from __future__ import annotations

import base64
import json
import re
import ssl
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol

from .instances import NAME as TARGET

NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
VALUE_LIMIT = 32_000
SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
Request = Callable[[str, str, Any], Any]  # (method, path, merge patch or None) -> JSON body


class SecretStore(Protocol):
    targets: tuple[str, ...]

    def names(self, target: str) -> list[str]: ...

    def put(self, target: str, name: str, value: str) -> None: ...

    def delete(self, target: str, name: str) -> None: ...


def checked_value(value: object) -> str:
    """The value without surrounding blanks. Errors never quote it.
    shortcut: one line only (no PEM key), because clients put these values in HTTP headers; allow line breaks when an
    instance needs such a key."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("the value is empty")
    value = value.strip()
    if len(value) > VALUE_LIMIT:
        raise ValueError(f"the value exceeds {VALUE_LIMIT} characters")
    if not value.isprintable():
        raise ValueError("the value must be a single line of printable text")
    return value


def parse_targets(raw: str) -> dict[str, str]:
    """`target=kubernetes-secret-name,…` to `{target: secret name}`."""
    found: dict[str, str] = {}
    for item in filter(None, (part.strip() for part in raw.split(","))):
        target, _, secret = (part.strip() for part in item.partition("="))
        if not TARGET.fullmatch(target) or not TARGET.fullmatch(secret) or target in found or secret in found.values():
            raise ValueError(f"invalid secret target: {item!r}")
        found[target] = secret
    return found


def in_cluster(method: str, path: str, patch: Any) -> Any:
    """Kubernetes API with the service account of the Pod. The token is read each time: it rotates."""
    request = urllib.request.Request(
        "https://kubernetes.default.svc" + path, method=method, data=None if patch is None else json.dumps(patch).encode(),
        headers={"authorization": f"Bearer {(SERVICE_ACCOUNT / 'token').read_text().strip()}",
                 "accept": "application/json", "content-type": "application/merge-patch+json"})
    context = ssl.create_default_context(cafile=str(SERVICE_ACCOUNT / "ca.crt"))
    with urllib.request.urlopen(request, timeout=10, context=context) as response:
        return json.loads(response.read(4_000_000))


class KubernetesSecrets:
    """One existing Kubernetes Secret per target; the service account needs `get` and `patch` on those only."""

    def __init__(self, secrets: dict[str, str], namespace: str, request: Request = in_cluster):
        self.targets = tuple(secrets)
        self._paths = {target: f"/api/v1/namespaces/{namespace}/secrets/{name}" for target, name in secrets.items()}
        self._request = request

    def names(self, target: str) -> list[str]:
        return sorted(self._request("GET", self._paths[target], None).get("data") or {})

    def put(self, target: str, name: str, value: str) -> None:
        self._request("PATCH", self._paths[target], {"data": {name: base64.b64encode(value.encode()).decode()}})

    def delete(self, target: str, name: str) -> None:
        self._request("PATCH", self._paths[target], {"data": {name: None}})
