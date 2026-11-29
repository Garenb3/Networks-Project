"""
tcp_server.py - Quiz server entry point (TCP + UDP).

Run:  python tcp_server.py [--questions questions.json] [--port 5555] [--udp-port 7777]

Threads:
    * main thread       - accepts TCP connections (tcp_loop).
    * one reader thread per client - reads and processes that client's
      requests (tcp_thread_runner).
    * one writer thread per client - sends that client's outgoing TCP
      messages from a queue (client_writer). Nothing else writes to the
      socket, so messages never interleave, and a slow client can only
      delay itself, never a room or another client.
    * one timer thread per running room (in room_manager).

Connection to the backend: the server calls room_manager's RoomManager
(create_room, join_room, start_quiz, submit_answer, handle_disconnect) and
gives it a ServerNotifier, which room_manager uses to push messages to
players. to_protocol() maps the backend's internal message types onto the
protocol table, so room_manager.py and quiz_engine.py need no changes.

Client messages handled (all TCP):
    register, create, join, start, answer, quit
Server replies: ack on success, error on failure. A rejected request does
NOT close the connection; the client can simply try again. The connection
is closed only on quit, on disconnect, when framing is lost (oversized
message), or when a client never registers.
"""

from __future__ import annotations

import argparse
import itertools
import queue
import socket
import threading
from typing import Any, Iterable

import protocol as P
from room_manager import FINISHED, RoomManager, RoomNotifier
from udp_server import UDP_Server

serverPort = 5555
serverHost = "0.0.0.0"

# Shared client records, accessed by every reader/writer thread and by
# room timer threads (through the notifier). Guarded by clientLock.
# clientLock is only held for short dictionary operations, and the
# RoomManager is never called while holding it, so it cannot take part in
# a deadlock with the room locks.
clientLock = threading.Lock()
clients: dict[str, dict[str, Any]] = {}

# A connection that has not registered within this many seconds is closed.
# Registered clients have no idle timeout (a player may be waiting in a
# lobby for minutes); dead peers are detected with TCP keepalive instead.
register_timeout = 60

# Maximum queued outgoing messages per client. A client that stops
# reading and exceeds this is disconnected so it cannot eat server memory.
outbox_limit = 1000

_client_ids = itertools.count(1)

udp_server: UDP_Server | None = None
manager: RoomManager | None = None


def _shutdown(connection: socket.socket) -> None:
    """Wake the reader thread of a connection we want to drop."""
    try:
        connection.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def client_writer(client: dict[str, Any]) -> None:
    """
    Writer thread body: send queued messages in order until None arrives.

    Args:
        client: The client record (holds "connection" and "outbox").
    """
    connection: socket.socket = client["connection"]
    outbox: queue.Queue = client["outbox"]
    while True:
        data = outbox.get()
        if data is None:
            break
        try:
            connection.sendall(data)
        except OSError:
            _shutdown(connection)
            break


def send_tcp(cid: str, message: dict[str, Any]) -> bool:
    """
    Queue a TCP message for a registered client (never blocks).

    Args:
        cid: Client ID.
        message: Message dictionary.

    Returns:
        True if queued, False if the client is gone or was dropped.
    """
    with clientLock:
        client = clients.get(cid)
    if client is None:
        return False
    try:
        client["outbox"].put_nowait(P.encode(message))
        return True
    except queue.Full:
        print(f"Client {cid} is not reading; disconnecting it")
        _shutdown(client["connection"])
        return False


def send_error(connection: socket.socket, cid: str | None,
               reason: str, request: str | None = None) -> None:
    """Send an `error` message. Before registration it is written directly."""
    message: dict[str, Any] = {"type": P.Error, "reason": reason}
    if request is not None:
        message["for"] = request
    if cid is None:
        try:
            connection.sendall(P.encode(message))
        except OSError:
            pass
    else:
        send_tcp(cid, message)


def to_protocol(message: dict[str, Any]) -> dict[str, Any]:
    """
    Translate a message produced by room_manager into one of the protocol
    message types.

    Args:
        message: Message dictionary from room_manager.

    Returns:
        A protocol-conformant message dictionary.
    """
    kind = message.get("type")

    if kind == "answer_result":
        out = dict(message)
        out["type"] = P.Ack
        out["for"] = P.Answer
        return out

    if kind == "player_joined":
        return {"type": P.Score, "event": "player_joined",
                "room_id": message.get("room_id"),
                "player": message.get("player", {}).get("name"),
                "players": message.get("players", [])}

    if kind == "player_left":
        return {"type": P.Score, "event": "player_left",
                "room_id": message.get("room_id"),
                "player": message.get("name"),
                "players": message.get("players", [])}

    if kind == "host_changed":
        return {"type": P.Score, "event": "host_changed",
                "room_id": message.get("room_id"),
                "host_id": message.get("host_id"),
                "host_name": message.get("host_name")}

    if kind == P.Score and "event" not in message:
        out = dict(message)
        if message.get("final"):
            out["event"] = "final"
        elif "results" in message:
            out["event"] = "question_end"
        else:
            out["event"] = "update"
        return out

    return message


class ServerNotifier(RoomNotifier):
    """
    The bridge between room_manager and the network. room_manager calls
    these methods, TCP messages go into the client queues and countdowns go
    out on the UDP socket.
    """

    def send(self, client_id: str, message: dict[str, Any]) -> None:
        send_tcp(client_id, to_protocol(message))

    def broadcast(self, room_id: str, message: dict[str, Any],
                  client_ids: Iterable[str]) -> None:
        message = to_protocol(message)
        for cid in client_ids:
            send_tcp(cid, message)

    def udp_broadcast(self, room_id: str, message: dict[str, Any],
                      client_ids: Iterable[str]) -> None:
        if udp_server is None:
            return
        with clientLock:
            targets = [clients[cid] for cid in client_ids if cid in clients]
        udp_server.broadcast_udp(targets, message)


def tcp_thread_runner(connection: socket.socket,
                      address: tuple[str, int]) -> None:
    """
    Reader thread body: read framed messages and process them one by one.

    Args:
        connection: The accepted TCP socket.
        address: The client's (IP, port).
    """
    reader = P.MessageReader(connection)
    cid: str | None = None
    connection.settimeout(register_timeout)

    try:
        while True:
            try:
                message = reader.read()
            except socket.timeout:
                send_error(connection, cid, "Registration timeout")
                break
            except ValueError as e:
                send_error(connection, cid, str(e))
                if len(reader.buffer) > P.MaxMessageSize:
                    break
                continue

            if message is None:
                break

            try:
                cid, running = tcp_process(message, connection, address, cid)
            except ValueError as e:
                send_error(connection, cid, str(e), message.get("type"))
                continue

            if not running:
                break

    except OSError:
        pass
    finally:
        cleanup_client(cid, connection, address)


def cleanup_client(cid: str | None, connection: socket.socket,
                   address: tuple[str, int]) -> None:
    """Remove the client from its room and the client list, then close."""
    if cid is not None:
        if manager is not None:
            manager.handle_disconnect(cid)
        with clientLock:
            client = clients.pop(cid, None)
        if client is not None:
            # Let the writer flush what is queued
            try:
                client["outbox"].put_nowait(None)
            except queue.Full:
                _shutdown(connection)
            client["writer"].join(timeout=2)
    try:
        connection.close()
    except OSError:
        pass
    print(f"Client {cid or '(unregistered)'} at {address} disconnected")


def _record(cid: str) -> dict[str, Any]:
    with clientLock:
        client = clients.get(cid)
    if client is None:
        raise ValueError("Client is no longer registered")
    return client


def _current_room(cid: str) -> str:
    """Return the client's room ID or raise if it is not in a room."""
    room_id = _record(cid)["room_id"]
    if room_id is None:
        raise ValueError("You are not in a room. Create or join one first")
    return room_id


def _ensure_not_in_room(cid: str) -> None:
    """
    A client is in at most one room at a time. If its previous room has
    finished or no longer exists, leave it automatically.
    """
    client = _record(cid)
    room_id = client["room_id"]
    if room_id is None:
        return
    info = manager.get_room(room_id)
    if not info["ok"] or info["room"]["state"] == FINISHED:
        manager.handle_disconnect(cid)
        with clientLock:
            client["room_id"] = None
        return
    raise ValueError(f"You are already in room {room_id}")


def _set_room(cid: str, room_id: str | None) -> None:
    with clientLock:
        if cid in clients:
            clients[cid]["room_id"] = room_id


def _check(result: dict[str, Any]) -> dict[str, Any]:
    """Turn a RoomManager failure into a value error"""
    if not result.get("ok"):
        raise ValueError(result.get("reason", "Request failed"))
    return result


def tcp_process(message: dict[str, Any], connection: socket.socket,
                address: tuple[str, int],
                cid: str | None) -> tuple[str | None, bool]:
    """
    Handle one client request.

    Args:
        message: The decoded request (has a string "type").
        connection: The client's socket.
        address: The client's (IP, port).
        cid: The client's ID, or None before registration.

    Returns:
        (cid, keep_running). keep_running is False after quit.

    Raises:
        ValueError: The request is invalid; the caller sends an `error`
                    and keeps the connection open.
    """
    msg_type = message["type"]

    if msg_type == P.Register:
        if cid is not None:
            raise ValueError("Client has already registered")

        udp_port = message.get("udp_port")
        name = message.get("name", "anonymous")

        if type(udp_port) is not int or not 1 <= udp_port <= 65535:
            raise ValueError("Registering requires an integer udp_port "
                             "in [1, 65535]")
        if (not isinstance(name, str) or not name.strip()
                or len(name.strip()) > 35):
            raise ValueError("Name must be a non-empty string of "
                             "maximum 35 characters")

        cid = f"C{next(_client_ids)}"
        client = {
            "client_id": cid,
            "tcp_address": address,
            # UDP goes to the IP of the TCP connection, so a client cannot
            # direct countdowns at some other host.
            "udp_address": (address[0], udp_port),
            "connection": connection,
            "outbox": queue.Queue(maxsize=outbox_limit),
            "name": name.strip(),
            "room_id": None,
        }
        client["writer"] = threading.Thread(
            target=client_writer, args=(client,),
            name=f"writer-{cid}", daemon=True)

        # Registered: no idle timeout; let TCP keepalive find dead peers.
        connection.settimeout(None)
        connection.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

        with clientLock:
            clients[cid] = client
        client["writer"].start()

        send_tcp(cid, {"type": P.Ack, "for": P.Register,
                       "client_id": cid, "name": client["name"]})
        print(f"Client at {address} registered as {cid} ({client['name']})")
        return cid, True

    if cid is None:
        raise ValueError(f"Received '{msg_type}' before client registration")

    if msg_type == P.Quit:
        send_tcp(cid, {"type": P.Ack, "for": P.Quit})
        print(f"Client {cid} quit")
        return cid, False  # cleanup_client removes it from its room

    if msg_type == P.Create:
        _ensure_not_in_room(cid)
        name = message.get("name", _record(cid)["name"])
        result = _check(manager.create_room(cid, name))
        _set_room(cid, result["room_id"])
        send_tcp(cid, {"type": P.Ack, "for": P.Create,
                       "room_id": result["room_id"], "host_id": cid,
                       "players": result["players"]})
        print(f"Client {cid} created room {result['room_id']}")
        return cid, True

    if msg_type == P.Join:
        _ensure_not_in_room(cid)
        room_id = message.get("room_id")
        if not isinstance(room_id, str) or not room_id.strip():
            raise ValueError("Join requires a room_id")
        name = message.get("name", _record(cid)["name"])
        # Room PINs are generated upper-case; accept any case from users.
        result = _check(manager.join_room(room_id.strip().upper(), cid, name))
        _set_room(cid, result["room_id"])
        # `question` is the open question if the quiz is already running.
        room_info = manager.get_room(result["room_id"])
        host_id = room_info["room"]["host_id"] if room_info["ok"] else None
        send_tcp(cid, {"type": P.Ack, "for": P.Join,
                       "room_id": result["room_id"],
                       "host_id": host_id,
                       "players": result["players"],
                       "question": result.get("question")})
        print(f"Client {cid} joined room {result['room_id']}")
        return cid, True

    if msg_type == P.Start:
        room_id = _current_room(cid)
        result = _check(manager.start_quiz(room_id, cid))
        # Note: the backend has already queued the first question, so the
        # host receives that question just before this ack.
        send_tcp(cid, {"type": P.Ack, "for": P.Start, "room_id": room_id,
                       "total_questions": result["total_questions"]})
        print(f"Room {room_id} started by {cid}")
        return cid, True

    if msg_type == P.Answer:
        room_id = _current_room(cid)
        # On success the backend sends `answer_result`, which to_protocol()
        # turns into the `ack` (for: answer); no second ack is sent here.
        _check(manager.submit_answer(room_id, cid, message.get("question_id"),
                                     message.get("answer")))
        return cid, True

    if msg_type in (P.Ack, P.Error, P.Question, P.Score, P.Countdown):
        raise ValueError(f"'{msg_type}' is a server-to-client message")

    raise ValueError(f"Unknown message type: {msg_type}")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def lan_address() -> str:
    """
    Best guess of this machine's LAN IP, so it can be shown to players.
    Connecting a UDP socket sends no packets; it only picks a route.
    """
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect(("10.255.255.255", 1))
        return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        probe.close()


def tcp_loop(questions_path: str | None = None, tcp_port: int = serverPort,
             udp_port: int = 7777) -> None:
    """
    Load the questions, open the UDP socket, and accept TCP clients until
    Ctrl+C.

    Args:
        questions_path: Questions JSON file (None = backend default).
        tcp_port: Port clients connect to.
        udp_port: Port countdowns are sent from.
    """
    global udp_server, manager

    try:
        manager = RoomManager(notifier=ServerNotifier(),
                              questions_path=questions_path)
    except (OSError, ValueError) as e:
        print(f"Could not load questions: {e}")
        return

    try:
        serverSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        serverSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        serverSocket.bind((serverHost, tcp_port))
        serverSocket.listen()
        # accept() wakes up every second so Ctrl+C works on Windows too.
        serverSocket.settimeout(1.0)
        udp_server = UDP_Server(serverHost, udp_port)
    except OSError as e:
        print(f"Could not open the server ports: {e}")
        manager.close()
        return

    print("Live Quiz Arena server is running.")
    print(f"  Players connect to: {lan_address()}  (TCP port {tcp_port})")
    print(f"  Countdowns will be sent from UDP port {udp_server.port}")
    print(f"  {len(manager.engine)} questions loaded. Press Ctrl+C to stop.")

    try:
        while True:
            try:
                connectionSocket, address = serverSocket.accept()
            except socket.timeout:
                continue
            except OSError as e:
                print(f"accept() failed: {e}")
                continue
            connectionSocket.settimeout(None)
            print(f"Accepted client at {address}")
            threading.Thread(
                target=tcp_thread_runner,
                args=(connectionSocket, address),
                daemon=True).start()

    except KeyboardInterrupt:
        print("Shutting down servers.")

    finally:
        serverSocket.close()
        manager.close()

        with clientLock:
            active_clients = list(clients.values())
            clients.clear()
        for client in active_clients:
            _shutdown(client["connection"])
            try:
                client["connection"].close()
            except OSError:
                pass

        if udp_server is not None:
            udp_server.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Live Quiz Arena server")
    parser.add_argument("--questions", default=None,
                        help="path to the questions JSON file")
    parser.add_argument("--port", type=int, default=serverPort,
                        help="TCP port (default 5555)")
    parser.add_argument("--udp-port", type=int, default=7777,
                        help="UDP port for countdowns (default 7777)")
    args = parser.parse_args()
    tcp_loop(args.questions, args.port, args.udp_port)
