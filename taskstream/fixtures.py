"""Deterministic, strict request fixtures with no network dependency."""
from copy import deepcopy
import json

ORIGIN = "https://reports.example"
BASE = ORIGIN + "/api"
IDS = {"taskId": "weekly", "contextId": "report"}
CARD = {"name": "Forecast service", "description": "Split a report into sections",
        "version": "1", "defaultInputModes": ["text/plain"],
        "defaultOutputModes": ["text/plain"],
        "skills": [{"id":"report", "name":"Report", "description":"Report", "tags":["report"]}],
        "supportedInterfaces": [
            {"url": ORIGIN + "/rpc", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"},
            {"url": BASE, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"}],
        "capabilities": {"streaming": True}}


def status(state):
    return {"state": "TASK_STATE_" + state}


def artifact(*texts):
    return {"artifactId": "summary", "parts": [{"text": text} for text in texts]}


def snapshot(state="WORKING", *texts):
    return {"id": IDS["taskId"], "contextId": IDS["contextId"], "status": status(state),
            "artifacts": [artifact(*texts)] if texts else []}


def update(state):
    return {"statusUpdate": {**IDS, "status": status(state)}}


def chunk(text, append=False, last=False):
    return {"artifactUpdate": {**IDS, "artifact": artifact(text),
                               "append": append, "lastChunk": last}}


def stream(*events):
    return "".join("data: " + json.dumps(event) + "\n\n" for event in events)


class Fixture:
    def __init__(self, exchanges, card=CARD):
        self.exchanges = [("GET", ORIGIN + "/.well-known/agent-card.json", card)]
        self.exchanges.extend((m, BASE + path, reply) for m, path, reply in exchanges)
        self.calls = []

    def __call__(self, method, url, headers, body):
        expected, target, reply = self.exchanges.pop(0)
        if (method, url) != (expected, target):
            raise AssertionError(f"Unexpected {method} {url}")
        if self.calls and headers.get("A2A-Version") != "1.0":
            raise AssertionError("Missing A2A version")
        self.calls.append((method, url, headers, body))
        return deepcopy(reply)


def scenario(mode):
    start = {"task": snapshot()}
    first = chunk("Clear ")
    last = chunk("skies", append=True, last=True)
    done = update("COMPLETED")
    if mode == "clean":
        return Fixture([("POST", "/message:stream", stream(start, first, last, done))])
    if mode == "recovered":
        return Fixture([
            ("POST", "/message:stream", stream(start, first) + 'data: {"artifact'),
            ("GET", "/tasks/weekly", snapshot("WORKING", "Clear ")),
            ("POST", "/tasks/weekly:subscribe",
             stream({"task": snapshot("WORKING", "Clear ")}, last, done))])
    if mode == "poll":
        return Fixture([("POST", "/message:send", start),
                        ("GET", "/tasks/weekly", snapshot("WORKING", "Clear ")),
                        ("GET", "/tasks/weekly", snapshot("COMPLETED", "Clear ", "skies"))],
                       {**CARD, "capabilities": {}})
    raise ValueError(mode)
