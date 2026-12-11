import time
from types import SimpleNamespace

import pytest

from ingest.stomp_bridge import bridge
from ingest.stomp_bridge.bridge import CaptureListener


class FakeConn:
    def __init__(self, events):
        self.events = events

    def ack(self, ack_id):
        self.events.append(("ack", ack_id))


class FakeWriter:
    def __init__(self, events, fail=False):
        self.events, self.fail = events, fail

    def write(self, received_at, headers, body):
        if self.fail:
            raise OSError("disk full")
        self.events.append(("write", body))


def frame(body='[{"header":{}},{"header":{}}]', ack="ack-1"):
    return SimpleNamespace(headers={"ack": ack, "message-id": "m-1"}, body=body)


def test_frame_is_written_before_it_is_acknowledged():
    events = []
    listener = CaptureListener(FakeConn(events), FakeWriter(events))

    listener.on_message(frame())

    assert events == [("write", '[{"header":{}},{"header":{}}]'), ("ack", "ack-1")]


def test_failed_write_is_not_acknowledged():
    events = []
    listener = CaptureListener(FakeConn(events), FakeWriter(events, fail=True))

    with pytest.raises(OSError):
        listener.on_message(frame())

    assert ("ack", "ack-1") not in events  # broker will redeliver it


def test_stats_count_messages_inside_frames_and_tolerate_bad_json():
    events = []
    listener = CaptureListener(FakeConn(events), FakeWriter(events))

    listener.on_message(frame())  # array of 2 messages
    listener.on_message(frame(body="[]"))  # empty arrays are legal
    listener.on_message(frame(body="not json"))  # captured, counted, not fatal

    stats = listener.take_stats()
    assert (stats.frames, stats.messages, stats.unparseable) == (3, 2, 1)
    assert listener.take_stats().frames == 0  # counters reset per interval


class FakeSink:
    def __init__(self, events, fail=False):
        self.events, self.fail = events, fail

    def send(self, received_at, messages):
        if self.fail:
            raise RuntimeError("broker unreachable")
        self.events.append(("publish", len(messages)))


def test_publishing_happens_after_the_ack():
    events = []
    listener = CaptureListener(FakeConn(events), FakeWriter(events), FakeSink(events))

    listener.on_message(frame())

    assert [e[0] for e in events] == ["write", "ack", "publish"]
    assert events[-1] == ("publish", 2)


def test_a_kafka_failure_does_not_affect_capture():
    events = []
    listener = CaptureListener(FakeConn(events), FakeWriter(events), FakeSink(events, fail=True))

    listener.on_message(frame())  # must not raise into stomp.py's receiver thread

    assert [e[0] for e in events] == ["write", "ack"]
    assert listener.take_stats().messages == 2


class SilentBroker:
    """Accepts the connection but never confirms CONNECT; disconnecting hangs (findings F41)."""

    def __init__(self, *args, **kwargs):
        self.disconnects = 0

    def set_listener(self, name, listener):
        pass

    def connect(self, *args, **kwargs):
        pass

    def is_connected(self):
        return False

    def disconnect(self):
        self.disconnects += 1
        time.sleep(30)  # a graceful disconnect on a broken connection can wait forever


def silent_settings():
    return SimpleNamespace(
        heartbeat_ms=15_000, stomp_host="h", stomp_port=1, username="u",
        password=SimpleNamespace(get_secret_value=lambda: "p"), effective_client_id="c",
        subscription_name="s", topic="t", connect_timeout_s=0.3, disconnect_timeout_s=0.2,
    )  # fmt: skip


def test_connect_gives_up_instead_of_waiting_forever(monkeypatch):
    monkeypatch.setattr(bridge.stomp, "Connection12", SilentBroker)
    started = time.monotonic()
    with pytest.raises(TimeoutError, match="did not confirm CONNECT"):
        bridge._connect(silent_settings(), writer=None, sink=None)
    assert time.monotonic() - started < 2  # 0.3 s connect + 0.2 s abandoned disconnect


def test_watchdog_exits_only_after_the_limit_without_progress():
    now, exits = [0.0], []
    dog = bridge.Watchdog(limit_s=180, exit_fn=exits.append, clock=lambda: now[0])
    now[0] = 170
    assert not dog.check()
    dog.progress()  # a frame arrived
    now[0] = 340
    assert not dog.check() and exits == []
    now[0] = 351
    assert dog.check() and exits == [70]  # Docker's restart policy starts a fresh process


def test_every_captured_frame_is_progress_for_the_watchdog():
    events, beats = [], []
    listener = CaptureListener(
        FakeConn(events), FakeWriter(events), on_frame=lambda: beats.append(1)
    )
    listener.on_message(frame())
    assert beats == [1] and events[0][0] == "write"  # counted only once it is safe on disk
