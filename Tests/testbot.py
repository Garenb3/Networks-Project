"""
testbot.py - A scripted (non-interactive) player shared by the test scripts.

It speaks the real protocol over real TCP and UDP sockets. A background
thread stores every TCP message and another stores every countdown datagram.
"""

import socket
import threading
import time

import protocol as P


class Bot:
    """One simulated player."""

    def __init__(self, host, port, name, register=True, udp_black_hole=False):
        """Connect; optionally register. udp_black_hole loses all countdowns."""
        self.name = name
        self.cid = None
        self.inbox = []         # TCP messages not yet consumed by wait()
        self.countdowns = []    # every UDP countdown received
        self.closed = threading.Event()
        self.cond = threading.Condition()

        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind(("0.0.0.0", 0))
        self.udp_port = self.udp.getsockname()[1]
        if udp_black_hole:
            self.udp.close()    # datagrams sent to this port are never read
        else:
            threading.Thread(target=self._udp_loop, daemon=True).start()

        self.tcp = socket.create_connection((host, port), timeout=5)
        self.tcp.settimeout(None)
        self.reader = P.MessageReader(self.tcp)
        threading.Thread(target=self._tcp_loop, daemon=True).start()

        if register:
            self.send(type=P.Register, name=name, udp_port=self.udp_port)
            self.cid = self.ack(P.Register)["client_id"]

    def _tcp_loop(self):
        try:
            while True:
                message = self.reader.read()
                if message is None:
                    break
                with self.cond:
                    self.inbox.append(message)
                    self.cond.notify_all()
        except (OSError, ValueError):
            pass
        with self.cond:
            self.closed.set()
            self.cond.notify_all()

    def _udp_loop(self):
        while True:
            try:
                data, _ = self.udp.recvfrom(2048)
                self.countdowns.append(P.decode(data))
            except ValueError:
                continue
            except OSError:
                break

    def send(self, **message):
        """Send one framed message."""
        self.tcp.sendall(P.encode(message))

    def raw(self, data):
        """Send raw bytes, bypassing the protocol encoder."""
        self.tcp.sendall(data)

    def wait(self, match, timeout=10):
        """Return (and consume) the first TCP message for which match is true."""
        end = time.monotonic() + timeout
        with self.cond:
            while True:
                for i, message in enumerate(self.inbox):
                    if match(message):
                        return self.inbox.pop(i)
                left = end - time.monotonic()
                if left <= 0 or self.closed.is_set():
                    raise TimeoutError(f"{self.name}: expected message not received")
                self.cond.wait(left)

    def ack(self, request, timeout=10):
        """Wait for the ack to a request; raise if the server sends an error."""
        m = self.wait(lambda m: m.get("for") == request
                      and m["type"] in (P.Ack, P.Error), timeout)
        if m["type"] == P.Error:
            raise RuntimeError(f"{self.name}: {request} rejected: {m['reason']}")
        return m

    def error(self, timeout=5):
        """Wait for the next error message."""
        return self.wait(lambda m: m["type"] == P.Error, timeout)

    def event(self, name, timeout=10):
        """Wait for a score message with the given event."""
        return self.wait(lambda m: m["type"] == P.Score
                         and m.get("event") == name, timeout)

    def question(self, timeout=10):
        """Wait for the next question."""
        return self.wait(lambda m: m["type"] == P.Question, timeout)

    def create(self):
        """Create a room and return its PIN."""
        self.send(type=P.Create, name=self.name)
        return self.ack(P.Create)["room_id"]

    def join(self, pin, name=None):
        """Join a room."""
        self.send(type=P.Join, room_id=pin, name=name or self.name)
        return self.ack(P.Join)

    def close(self):
        """Close both sockets."""
        for s in (self.tcp, self.udp):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            s.close()