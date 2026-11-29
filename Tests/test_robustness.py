"""
test_robustness.py - Framing, error handling, disconnect and UDP tests.

Run all:       python test_robustness.py --host SERVER_IP
Run one part:  python test_robustness.py --host SERVER_IP --only framing
Parts: framing, malformed, rules, disconnect, udp
Questions should last at least 5 seconds.
"""

import argparse
import socket
import struct
import time

import protocol as P
from client import QUESTION, QuizClient
from Tests.testbot import Bot

HOST, PORT = "127.0.0.1", 5555
failures = []


def check(ok, text):
    """Print and record one PASS/FAIL result."""
    print(f"  [{'PASS' if ok else 'FAIL'}] {text}")
    if not ok:
        failures.append(text)


def bot(name, **options):
    """Create a connected Bot."""
    return Bot(HOST, PORT, name, **options)


def rejected(player, label, **message):
    """Send a request that must produce an error, and show the reason."""
    player.send(**message)
    expect_error(player, label)


def expect_error(player, label):
    """Wait for an error reply."""
    try:
        check(True, f"{label} -> error: {player.error()['reason']}")
    except TimeoutError:
        check(False, f"{label} -> no error received")


def framing():
    """A TCP read may hold part of a message, or several messages."""
    a = bot("Framer", register=False)
    data = P.encode({"type": P.Register, "name": "Framer", "udp_port": a.udp_port})
    for i in range(0, len(data), 7):
        a.raw(data[i:i + 7])
        time.sleep(0.2)
    check(bool(a.ack(P.Register)["client_id"]),
          f"one message split into {len(range(0, len(data), 7))} pieces was reassembled")
    a.raw(P.encode({"type": P.Create, "name": "Framer"})
          + P.encode({"type": P.Start}))
    check(bool(a.ack(P.Create)) and bool(a.ack(P.Start)),
          "two messages sent in ONE write were both processed")
    a.close()


def malformed():
    """Bad input gets an error and the connection stays usable."""
    a = bot("Bad", register=False)
    rejected(a, "create before register", type=P.Create)
    rejected(a, "register with bad udp_port", type=P.Register, name="Bad", udp_port="abc")
    a.send(type=P.Register, name="Bad", udp_port=a.udp_port)
    a.ack(P.Register)
    for label, data in [("not JSON", b"hello\n"), ("JSON but not an object", b"[1,2]\n"),
                        ("missing type", b'{"name":"x"}\n'),
                        ("invalid UTF-8", b"\xff\xfe\n")]:
        a.raw(data)
        expect_error(a, label)
    rejected(a, "unknown type", type="dance")
    rejected(a, "server-only type from a client", type=P.Question)
    rejected(a, "register twice", type=P.Register, name="Bad", udp_port=a.udp_port)
    check(bool(a.create()), "same connection still works after all of the above")

    big = bot("Big")
    try:
        big.raw(b"x" * (P.MaxMessageSize + 100))
    except OSError:
        pass
    check(big.closed.wait(5), "oversized message: server closed only that client")
    after = bot("After")
    check(bool(after.cid), "server still accepts new clients")
    a.close(), big.close(), after.close()


def rules():
    """Requests that break the quiz rules are rejected."""
    host, p2, out = bot("Alice"), bot("Bob"), bot("Carl")
    rejected(out, "invalid room PIN", type=P.Join, room_id="ZZZZZZ", name="Carl")
    rejected(out, "answer while not in a room", type=P.Answer, question_id="x", answer="A")
    pin = host.create()
    p2.join(pin)
    rejected(out, "duplicate username (different case)", type=P.Join, room_id=pin, name="ALICE")
    rejected(out, "empty username", type=P.Join, room_id=pin, name="   ")
    rejected(p2, "non-host tries to start", type=P.Start)

    host.send(type=P.Start)
    q = p2.question()
    qid = q["question_id"]
    rejected(p2, "choice that does not exist", type=P.Answer, question_id=qid, answer="Z")
    rejected(p2, "wrong question ID", type=P.Answer, question_id="nope", answer="A")
    p2.send(type=P.Answer, question_id=qid, answer="A")
    score = p2.ack(P.Answer)["score"]
    check(True, "first valid answer accepted")
    rejected(p2, "second answer to same question", type=P.Answer, question_id=qid, answer="B")

    p2.send(type=P.Start)
    expect_error(p2, "non-host start during quiz")
    host.send(type=P.Start)
    try:
        host.wait(lambda m: m.get("for") == P.Start and m["type"] == P.Error, 2)
        check(True, "host cannot restart a running quiz")
    except TimeoutError:
        check(False, "host cannot restart a running quiz (it was accepted)")

    end = host.event("question_end", timeout=q["duration"] + 5)
    mine = [r for r in end["leaderboard"] if r["client_id"] == p2.cid]
    check(mine[0]["score"] == score, "rejected answers did not change the score")
    rejected(host, "late answer (question already closed)",
             type=P.Answer, question_id=qid, answer="A")
    for player in (host, p2, out):
        player.close()


def disconnect():
    """A crashed client must not disturb its room or any other room."""
    a, b, c = bot("Host"), bot("Stays"), bot("Crashes")
    other = bot("OtherRoom")
    pin = a.create()
    b.join(pin), c.join(pin)
    other.create()
    other.send(type=P.Start)
    other.question()
    a.send(type=P.Start)
    q = b.question()

    # SO_LINGER with zero timeout sends a TCP RST, like a crashed program.
    c.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    try:
        c.tcp.shutdown(socket.SHUT_RD)     # first free this bot's reader thread
    except OSError:
        pass
    time.sleep(0.3)
    c.tcp.close()
    left = b.event("player_left")
    check(left["player"] == "Crashes", "abrupt disconnect: room was told 'Crashes' left")

    a.close()
    changed = b.event("host_changed")
    check(changed["host_id"] == b.cid, "host disconnected: hosting moved to 'Stays'")
    end = b.event("question_end", timeout=q["duration"] + 5)
    check(len(end["leaderboard"]) == 1, "quiz continued for the remaining player")
    end = other.event("question_end", timeout=q["duration"] + 5)
    check(len(end["leaderboard"]) == 1, "the other room was not affected")
    b.close(), other.close()


def udp():
    """Countdown loss, duplication and reordering."""
    print("  (a) loss: this player never receives any UDP countdown")
    a = bot("NoUDP", udp_black_hole=True)
    a.create()
    a.send(type=P.Start)
    q = a.question()
    a.send(type=P.Answer, question_id=q["question_id"], answer="A")
    a.ack(P.Answer)
    a.event("question_end", timeout=q["duration"] + 5)
    check(not a.countdowns, "question, answer and results still arrived over TCP")
    a.close()

    print("  (b) duplicates and reordering, fed into the real client's handler")
    c = QuizClient("127.0.0.1", PORT, "x")      # no network connection used
    shown = []
    c.say = lambda *lines: shown.extend(lines)
    c.question, c.phase = {"question_id": "t", "duration": 10}, QUESTION
    for seq in (0, 5, 5, 3, 7, 6, 8):
        before = c.countdown_seen.get("t", -1)
        c._on_countdown({"question_id": "t", "sequence": seq, "seconds_left": 10 - seq})
        newer = c.countdown_seen["t"] != before
        print(f"      sequence {seq}: {'accepted' if newer else 'IGNORED (old or duplicate)'}")
    check(c.countdown_seen["t"] == 8, "only newer sequence numbers were accepted")


PARTS = {"framing": framing, "malformed": malformed, "rules": rules,
         "disconnect": disconnect, "udp": udp}


def main():
    """Parse arguments and run the chosen parts."""
    global HOST, PORT
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=5555)
    parser.add_argument("--only", choices=PARTS)
    args = parser.parse_args()
    HOST, PORT = args.host, args.port

    for name, part in PARTS.items():
        if args.only in (None, name):
            print(f"\n=== {name.upper()}: {part.__doc__} ===")
            try:
                part()
            except Exception as e:
                check(False, f"{name} stopped: {e!r}")
    print("\nRESULT:", "ALL CHECKS PASSED" if not failures
          else f"{len(failures)} CHECK(S) FAILED")
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()