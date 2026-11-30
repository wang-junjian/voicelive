#!/usr/bin/env python3
import json
import math
from pathlib import Path
import select
import struct
import subprocess
import time
import wave

ROOT = Path(__file__).resolve().parents[2]
HOST = ROOT / "target/native/simulmt-tts-host"
CACHE = ROOT / "runtime/cache"
CACHE.mkdir(parents=True, exist_ok=True)
WAV = CACHE / "policy-one-second.wav"
with wave.open(str(WAV), "wb") as output:
    output.setnchannels(1)
    output.setsampwidth(2)
    output.setframerate(24_000)
    frames = (struct.pack("<h", int(80 * math.sin(n * 0.08))) for n in range(24_000))
    output.writeframes(b"".join(frames))


def send(process, command):
    process.stdin.write(json.dumps(command) + "\n")
    process.stdin.flush()


def start_player(fast_pace, catchup):
    process = subprocess.Popen(
        [str(HOST)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True,
    )
    send(process, {"cmd": "policy", "fast_pace": fast_pace, "catchup": catchup})
    return process


def play(process, token, source_duration_ms=1000):
    send(process, {
        "cmd": "play", "token": token, "path": str(WAV),
        "source_duration_ms": source_duration_ms,
    })


def read_until(process, events, predicate, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline and not predicate(events):
        ready, _, _ = select.select([process.stdout], [], [], 0.25)
        if ready:
            line = process.stdout.readline()
            if line:
                events.append(json.loads(line))
        if any(event.get("type") == "error" for event in events):
            break
    assert not any(event.get("type") == "error" for event in events), events


def scheduled(events):
    return [event for event in events if event.get("type") == "scheduled"]


def verify_gradient(seconds, expected):
    process = start_player(fast_pace=True, catchup=False)
    events = []
    try:
        send(process, {"cmd": "pause"})
        for token in range(1, seconds + 1):
            play(process, token, 0 if seconds == 1 else 1000)
        send(process, {"cmd": "resume"})
        read_until(process, events, lambda items: len(scheduled(items)) >= min(seconds, 2))
        actual = [event["rate"] for event in scheduled(events)]
        assert len(actual) == min(seconds, 2), (seconds, events)
        assert abs(actual[0] - expected) < 0.01, (seconds, actual, events)
        assert all(1.0 <= value <= 1.5 for value in actual), (seconds, actual, events)
        return actual
    finally:
        process.kill()
        process.wait()


def verify_fixed_rate(catchup):
    process = start_player(fast_pace=False, catchup=catchup)
    events = []
    try:
        send(process, {"cmd": "pause"})
        for token in range(1, 7):
            play(process, token)
        send(process, {"cmd": "resume"})
        read_until(process, events, lambda items: len(scheduled(items)) >= 2)
        actual = [event["rate"] for event in scheduled(events)]
        assert actual == [1, 1], (catchup, actual, events)
        return actual
    finally:
        process.kill()
        process.wait()


def verify_backlog(fast_pace, catchup, expected_depth, expected_cancelled):
    process = start_player(fast_pace=fast_pace, catchup=catchup)
    events = []
    try:
        send(process, {"cmd": "pause"})
        for token in range(1, 21):
            play(process, token)
        read_until(process, events, lambda items: any(
            event.get("type") == "queue" and event.get("depth") == expected_depth
            for event in items
        ) and len([event for event in items if event.get("type") == "cancelled"]) >= expected_cancelled)
        cancelled = [event["token"] for event in events if event.get("type") == "cancelled"]
        assert len(cancelled) == expected_cancelled, (fast_pace, catchup, events)
        assert cancelled == list(range(1, expected_cancelled + 1)), cancelled
        assert not scheduled(events), events
        return cancelled
    finally:
        process.kill()
        process.wait()


def verify_live_update_and_active_protection():
    process = start_player(fast_pace=False, catchup=False)
    events = []
    try:
        for token in range(1, 21):
            play(process, token)
        read_until(process, events, lambda items: len(scheduled(items)) >= 2 and any(
            event.get("type") == "queue" and event.get("depth") == 20 for event in items
        ))
        active = {event["token"] for event in scheduled(events)}
        send(process, {"cmd": "policy", "fast_pace": True, "catchup": True})
        read_until(process, events, lambda items: any(
            event.get("type") == "queue" and event.get("depth") == 4 for event in items
        ) and len([event for event in items if event.get("type") == "cancelled"]) >= 16)
        cancelled = {event["token"] for event in events if event.get("type") == "cancelled"}
        assert len(cancelled) == 16, (active, cancelled, events)
        assert active.isdisjoint(cancelled), (active, cancelled, events)
        assert all(event["rate"] == 1 for event in scheduled(events)), events
        return sorted(active), sorted(cancelled)
    finally:
        process.kill()
        process.wait()


gradients = {
    "below_2s": verify_gradient(1, 1.0),
    "at_2s": verify_gradient(2, 1.15),
    "at_4s": verify_gradient(4, 1.30),
    "at_6s": verify_gradient(6, 1.50),
}
fixed = {
    "catchup_off": verify_fixed_rate(catchup=False),
    "catchup_on": verify_fixed_rate(catchup=True),
}
cancelled = {
    "fast_off_catchup_off": verify_backlog(False, False, 20, 0),
    "fast_off_catchup_on": verify_backlog(False, True, 5, 15),
    "fast_on_catchup_off": verify_backlog(True, False, 20, 0),
    "fast_on_catchup_on": verify_backlog(True, True, 5, 15),
}
active, live_cancelled = verify_live_update_and_active_protection()
print(json.dumps({
    "ok": True,
    "gradients": gradients,
    "fixed_rate": fixed,
    "cancelled_count": {name: len(items) for name, items in cancelled.items()},
    "active_tokens_preserved": active,
    "live_update_cancelled_count": len(live_cancelled),
}))
