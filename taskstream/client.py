"""Bounded task recovery over an injected HTTP-shaped transport."""
from urllib.parse import quote

from .discovery import discover
from .events import Tracker


class Client:
    def __init__(self, request, origin, attempts=3):
        self.request = request
        self.interface = discover(request, origin)
        self.attempts = attempts
        self.task = Tracker()
        self.counter = 0

    def _call(self, method, path, body=None):
        headers = {"A2A-Version": "1.0"}
        if path.endswith((":subscribe", ":stream")):
            headers["Accept"] = "text/event-stream"
        return self.request(method, self.interface.url + path, headers, body)

    def send(self, text):
        if self.task.done or (self.task.task_id and not self.task.paused):
            raise ValueError("Start a new client for an unrelated request")
        self.counter += 1
        message = {"messageId": f"request-{self.counter}", "role": "ROLE_USER",
                   "parts": [{"text": text}]}
        if self.task.paused:
            message.update(taskId=self.task.task_id, contextId=self.task.context_id)
        if self.interface.streaming:
            self.task.consume(self._call("POST", "/message:stream", {"message": message}))
        else:
            reply = self._call("POST", "/message:send",
                               {"message": message, "configuration": {"returnImmediately": True}})
            self.task.apply(reply, first=True)
        return self.recover()

    def recover(self):
        current = self.task
        if current.done or current.paused:
            return current
        if not current.task_id:
            raise ValueError("Missing task id")
        path = "/tasks/" + quote(current.task_id, safe="")
        for _ in range(self.attempts):
            current.snapshot(self._call("GET", path))
            if current.done or current.paused:
                return current
            if self.interface.streaming:
                current.consume(self._call("POST", path + ":subscribe", {}))
                if current.done or current.paused:
                    return current
        raise TimeoutError("Task is still active after bounded recovery")
