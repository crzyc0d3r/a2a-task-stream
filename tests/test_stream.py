import unittest

from taskstream.client import Client
from taskstream.events import Tracker, frames
from taskstream.fixtures import (
    BASE, CARD, IDS, ORIGIN, Fixture, chunk, scenario, snapshot, stream, update,
)


def running():
    task = Tracker()
    task.snapshot(snapshot())
    return task


class StreamTests(unittest.TestCase):
    def test_all_paths_agree(self):
        for mode, calls in (("clean", 2), ("recovered", 4), ("poll", 4)):
            with self.subTest(mode=mode):
                io = scenario(mode)
                task = Client(io, ORIGIN).send("Report")
                self.assertEqual(task.artifacts, {"summary": [{"text": "Clear "}, {"text": "skies"}]})
                self.assertTrue(task.done)
                self.assertEqual(len(io.calls), calls)
                self.assertFalse(io.exchanges)

    def test_initial_snapshot_replaces_partial_content(self):
        task = running()
        task.apply(chunk("stale"))
        task.consume(stream({"task":snapshot("WORKING", "fresh")}, update("COMPLETED")))
        self.assertEqual(task.artifacts["summary"], [{"text":"fresh"}])

    def test_poll_limit(self):
        card = {**CARD, "capabilities": {"streaming": False}}
        io = Fixture([("POST", "/message:send", {"task":snapshot()}),
                      ("GET", "/tasks/weekly", snapshot())], card)
        with self.assertRaises(TimeoutError):
            Client(io, ORIGIN, attempts=1).send("Report")
        self.assertFalse(io.exchanges)

    def test_interface_order(self):
        interfaces = CARD["supportedInterfaces"]
        io = Fixture([], {**CARD, "supportedInterfaces": interfaces + [
            {**interfaces[1], "url": "https://backup.example"}]})
        self.assertEqual(Client(io, ORIGIN).interface.url, BASE)

    def test_incompatible_card(self):
        with self.assertRaises(ValueError):
            Client(Fixture([], {**CARD, "supportedInterfaces": []}), ORIGIN)

    def test_message_only(self):
        message = {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "OK"}]}
        io = Fixture([("POST", "/message:stream", stream({"message": message}))])
        self.assertEqual(Client(io, ORIGIN).send("Ping").message, message)

    def test_interaction_after_pause(self):
        for interruption in ("INPUT_REQUIRED", "AUTH_REQUIRED"):
            io = Fixture([
                ("POST", "/message:stream", stream({"task":snapshot()}, update(interruption))),
                ("POST", "/message:stream", stream({"task":snapshot()}, update("COMPLETED")))])
            client = Client(io, ORIGIN)
            self.assertTrue(client.send("Report").paused)
            self.assertTrue(client.send("Continue").done)
            for key, value in IDS.items():
                self.assertEqual(io.calls[-1][3]["message"][key], value)

    def test_last_chunk_keeps_task_active(self):
        task = running()
        task.apply(chunk("draft"))
        task.apply(chunk("corrected", last=True))
        self.assertEqual(task.artifacts["summary"], [{"text":"corrected"}])
        self.assertFalse(task.done)
        with self.assertRaises(ValueError):
            task.apply(chunk("extra", append=True))
        task.apply(update("COMPLETED"))
        self.assertTrue(task.done)

    def test_identity_check(self):
        for key in IDS:
            event = update("COMPLETED")
            event["statusUpdate"][key] = "other"
            with self.assertRaises(ValueError):
                running().apply(event)

    def test_terminal_states_lock(self):
        for state in ("COMPLETED", "FAILED", "CANCELED", "REJECTED"):
            task = running()
            task.apply(update(state))
            with self.assertRaises(ValueError):
                task.apply(update("WORKING"))
            with self.assertRaises(ValueError):
                task.snapshot(snapshot())

    def test_initial_variant(self):
        for event in (chunk("a"), {"message": {}, "task":snapshot()}, {}):
            with self.assertRaises(ValueError):
                Tracker().consume(stream(event))

    def test_multiline_and_truncated_frames(self):
        text = ': ping\r\ndata: {"message":\r\ndata: {}}\r\n\r\ndata: partial'
        self.assertEqual(list(frames(text)), [{"message": {}}])
