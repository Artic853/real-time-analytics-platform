#!/usr/bin/env python3
"""Assert that no two docker-compose services publish the same host port.

The guide this project was derived from mapped two different services to host port 8080, which
produces a confusing "port is already allocated" failure at `docker compose up` time. This script
turns that into a fast, deterministic check.

Usage:
    python3 scripts/check-ports.py [path/to/docker-compose.yml]

Exits non-zero on a collision.
"""

from __future__ import annotations

import collections
import pathlib
import sys

try:
    import yaml
except ImportError:  # pragma: no cover
    sys.exit("PyYAML is required: pip install pyyaml")


def host_port(spec: object) -> str | None:
    """Extract the host port from one entry of a compose `ports:` list.

    Handles the short syntax ("8080:80", "127.0.0.1:8080:80", "80") and the long
    mapping syntax ({"published": 8080, "target": 80}).
    """
    if isinstance(spec, dict):
        published = spec.get("published")
        return str(published) if published is not None else None

    text = str(spec)
    # Strip any protocol suffix such as "/udp".
    text = text.split("/", 1)[0]
    parts = text.split(":")

    if len(parts) == 1:
        # "80" publishes a random ephemeral host port; it cannot collide.
        return None
    if len(parts) == 2:
        # "HOST:CONTAINER"
        return parts[0]
    # "IP:HOST:CONTAINER" -- the host port is the second-to-last field.
    return parts[-2]


def main() -> int:
    path = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "docker-compose.yml")
    if not path.is_file():
        sys.exit(f"No such file: {path}")

    compose = yaml.safe_load(path.read_text())
    services = compose.get("services") or {}

    owners: dict[str, list[str]] = collections.defaultdict(list)
    for name, service in services.items():
        for spec in (service or {}).get("ports") or []:
            port = host_port(spec)
            if port is not None:
                owners[port].append(name)

    if not owners:
        print("No published host ports found.")
        return 0

    print(f"Published host ports in {path}:")
    for port in sorted(owners, key=lambda p: int(p) if p.isdigit() else 0):
        print(f"  {port:>6}  {', '.join(sorted(owners[port]))}")

    collisions = {p: s for p, s in owners.items() if len(s) > 1}
    if collisions:
        print("\nPORT COLLISIONS DETECTED:", file=sys.stderr)
        for port, svcs in sorted(collisions.items()):
            print(f"  host port {port} is claimed by: {', '.join(sorted(svcs))}", file=sys.stderr)
        return 1

    print(f"\nOK: {len(owners)} published host ports, all unique.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
