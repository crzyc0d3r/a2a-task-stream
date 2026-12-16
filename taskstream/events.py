"""Parse text event streams and reduce a single task's ordered updates."""
from copy import deepcopy
import json

TERMINAL = {"TASK_STATE_" + name for name in ("COMPLETED", "FAILED", "CANCELED", "REJECTED")}
PAUSED = {"TASK_STATE_INPUT_REQUIRED", "TASK_STATE_AUTH_REQUIRED"}
VALID = TERMINAL | PAUSED | {"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"}


def frames(text):
    """Read complete SSE events only. Discard a truncated last frame."""
    lines = []
    for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n")[:-1]:
        if not line:
            if lines:
                yield json.loads("\n".join(lines))
                lines = []
            continue
        field, _, value = line.partition(":")
        if field == "data":
            lines.append(value.removeprefix(" "))


class Tracker:
    def __init__(self):
        self.task_id = self.context_id = self.state = self.message = None
        self.artifacts = {}
        self.closed = set()

    @property
    def done(self):
        return self.message is not None or self.state in TERMINAL

    @property
    def paused(self):
        return self.state in PAUSED

    def _identity(self, task_id, context_id):
        if not task_id or not context_id:
            raise ValueError("Missing task or context")
        if self.task_id and (task_id, context_id) != (self.task_id, self.context_id):
            raise ValueError("Unrelated task or context")

    @staticmethod
    def _state(obj):
        state = obj["status"]["state"]
        if state not in VALID:
            raise ValueError("Unknown task state")
        return state

    def snapshot(self, task):
        if self.done:
            raise ValueError("Terminal result cannot be reopened")
        self._identity(task["id"], task["contextId"])
        state = self._state(task)
        artifacts = {}
        for item in task.get("artifacts", []):
            key = item["artifactId"]
            if key in artifacts:
                raise ValueError("Duplicate artifact in snapshot")
            artifacts[key] = deepcopy(item["parts"])
        self.task_id, self.context_id = task["id"], task["contextId"]
        self.state, self.artifacts = state, artifacts
        self.closed.clear()

    def apply(self, event, first=False):
        if self.done or not isinstance(event, dict) or len(event) != 1:
            raise ValueError("Expected exactly one event on an open task")
        kind, body = next(iter(event.items()))
        if first:
            if kind == "message" and not self.task_id and isinstance(body, dict):
                self.message = deepcopy(body)
            elif kind == "task":
                self.snapshot(body)
            else:
                raise ValueError("Expected initial message or task snapshot")
            return
        if self.task_id is None or self.paused or kind not in ("statusUpdate", "artifactUpdate"):
            raise ValueError("Expected an update on a running task")
        self._identity(body["taskId"], body["contextId"])
        if kind == "statusUpdate":
            self.state = self._state(body)
            return
        item = body["artifact"]
        key = item["artifactId"]
        parts = deepcopy(item["parts"])
        if body.get("append", False):
            if key not in self.artifacts or key in self.closed:
                raise ValueError("Cannot append without an open artifact")
            self.artifacts[key].extend(parts)
        else:
            self.artifacts[key] = parts
            self.closed.discard(key)
        if body.get("lastChunk", False):
            self.closed.add(key)

    def consume(self, text):
        for index, event in enumerate(frames(text)):
            self.apply(event, first=index == 0)
        if not self.done and self.task_id is None:
            raise ValueError("Stream ended before the first complete response")
