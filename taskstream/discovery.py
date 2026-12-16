"""Choose one compatible interface, preserving the server's preference order."""
from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Interface:
    url: str
    streaming: bool


def discover(request, origin):
    parts = urlsplit(origin)
    url = f"{parts.scheme}://{parts.netloc}/.well-known/agent-card.json"
    card = request("GET", url, {}, None)
    for entry in card["supportedInterfaces"]:
        if (entry.get("protocolBinding") == "HTTP+JSON"
                and entry.get("protocolVersion") == "1.0"):
            return Interface(entry["url"].rstrip("/"),
                             card.get("capabilities", {}).get("streaming") is True)
    raise ValueError("No compatible A2A 1.0 HTTP+JSON interface")
