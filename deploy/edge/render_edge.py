"""Render the opt-in webtoon edge configuration from approved local upstreams."""

import argparse
import os
from pathlib import Path
import re


def render(template: str, core: str, webtoon: str, origin: str, session_key: str, gateway_key: str) -> str:
    """Return the validated NGINX config and reject values that could alter its syntax."""
    address = r"[a-zA-Z0-9][a-zA-Z0-9.-]*:[1-9][0-9]{0,4}"
    for endpoint in (core, webtoon):
        if not re.fullmatch(address, endpoint) or int(endpoint.rsplit(":", 1)[1]) > 65535:
            raise ValueError("Expected a private host and port")
    if not re.fullmatch(r"https?://[A-Za-z0-9.-]+(?::[1-9][0-9]{0,4})?", origin):
        raise ValueError("Expected a single allowed web origin")
    if session_key == gateway_key or any(not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", value)
                                         for value in (session_key, gateway_key)):
        raise ValueError("Expected two distinct service keys")

    fields = {"CORE_ADDR": core, "WEBTOON_ADDR": webtoon, "WEB_ORIGIN": origin,
              "SESSION_KEY": session_key, "GATEWAY_KEY": gateway_key}
    return re.sub(r"@@([A-Z_]+)@@", lambda match: fields[match[1]], template)


def main() -> None:
    """Write a private config file without leaving keys in command-line arguments."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    template = Path(__file__).with_name("nginx.conf.template").read_text(encoding="utf-8")
    config = render(template, os.environ["EDGE_CORE_ADDR"], os.environ["EDGE_WEBTOON_ADDR"],
                    os.environ["EDGE_WEB_ORIGIN"], os.environ["EDGE_CORE_SESSION_KEY"],
                    os.environ["EDGE_WEBTOON_GATEWAY_KEY"])
    with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as out:
        out.write(config)


if __name__ == "__main__":
    main()
