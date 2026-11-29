from __future__ import annotations

import secrets
import threading
import time
from collections.abc import Callable, Iterable
from typing import Any

import protocol as P
from quiz_engine import (
    ANSWER_RESULT,
    COUNTDOWN,
    DEFAULT_QUESTIONS_FILE,
    HOST_CHANGED,
    PLAYER_JOINED,
    PLAYER_LEFT,
    SCORE,
    QuizEngine,
    Question,
    deadline_for,
    is_late,
    seconds_left,
)

WAITING = "waiting"
ACTIVE = "active"
FINISHED = "finished"
ROOM_ID_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
ROOM_ID_LENGTH = 6
DEFAULT_MAX_PLAYERS = 5
DEFAULT_COUNTDOWN_INTERVAL = 1.0
MAX_NAME_LENGTH = 35


def _error(reason: str) -> dict[str, Any]:
    return {"ok": False, "reason": reason}


def _clean_name(value: Any, label: str = "Name") -> str | None:
    if (not isinstance(value, str) or not value.strip()
            or len(value.strip()) > MAX_NAME_LENGTH):
        return None
    return value.strip()


class RoomNotifier:
    def send(self, client_id: str, message: dict[str, Any]) -> None:
        pass

    def broadcast(self, room_id: str, message: dict[str, Any], client_ids: Iterable[str]) -> None:
        pass

    def udp_broadcast(self, room_id: str, message: dict[str, Any], client_ids: Iterable[str]) -> None:
        pass


class Player:
    __slots__ = ("client_id", "name", "score")
    def __init__(self, client_id: str, name: str) -> None:
        self.client_id = client_id
        self.name = name
        self.score = 0

    def snapshot(self, rank: int | None = None) -> dict[str, Any]:
        result: dict[str, Any] = {
            "client_id": self.client_id,
            "name": self.name,
            "score": self.score,
        }
        if rank is not None:
            result["rank"] = rank
        return result


class Room:
    def __init__(
        self,
        room_id: str,
        host_id: str,
        engine: QuizEngine,
        notifier: RoomNotifier,
        clock: Callable[[], float],
        max_players: int,
        countdown_interval: float,
    ) -> None:
        self.room_id = room_id
        self.host_id = host_id
        self.engine = engine
        self.notifier = notifier
        self.clock = clock
        self.max_players = max_players
        self.countdown_interval = countdown_interval

        self.lock = threading.RLock()
        self.players: dict[str, Player] = {}
        self.state = WAITING
        self.question_index = -1
        self.question_started_at: float | None = None
        self.deadline: float | None = None
        self.answered: dict[str, int] = {}
        self.countdown_sequence = 0
        self.closed = False

        self._stop = threading.Event()
        self._timer: threading.Thread | None = None

    def _leaderboard(self) -> list[dict[str, Any]]:
        ordered = sorted(
            self.players.values(),
            key=lambda p: (-p.score, p.name.casefold(), p.client_id),
        )
        return [p.snapshot(rank) for rank, p in enumerate(ordered, start=1)]

    def _player_list(self) -> list[dict[str, Any]]:
        return [p.snapshot() for p in self.players.values()]

    def _question(self) -> Question | None:
        return self.engine.question_at(self.question_index)

    def _emit(self, events: list[tuple[Any, ...]]) -> None:
        for event in events:
            kind = event[0]

            if kind == "send":
                self.notifier.send(event[1], event[2])
            elif kind == "broadcast":
                self.notifier.broadcast(self.room_id, event[1], event[2])
            elif kind == "udp":
                self.notifier.udp_broadcast(self.room_id, event[1], event[2])

    def _begin_question(self, now: float, events: list[tuple[Any, ...]]) -> None:
        self.question_index += 1
        question = self._question()

        if question is None:
            self._finish_quiz(events)
            return

        self.state = ACTIVE
        self.question_started_at = now
        self.deadline = deadline_for(now, question.duration)
        self.answered.clear()
        self.countdown_sequence = 0

        events.append(("broadcast", question.to_message(
            self.room_id, self.question_index + 1, len(self.engine)),
            tuple(self.players)))
        events.append(("udp", {
            "type": COUNTDOWN,
            "room_id": self.room_id,
            "question_id": question.id,
            "sequence": 0,
            "seconds_left": seconds_left(self.deadline, now),
        }, tuple(self.players)))

    def _finalize_question(self, now: float, events: list[tuple[Any, ...]]) -> None:
        question = self._question()
        if question is None:
            self._finish_quiz(events)
            return

        results = []
        for player in self.players.values():
            answer = self.answered.get(player.client_id)
            results.append({
                "client_id": player.client_id,
                "name": player.name,
                "answered": answer is not None,
                "answer": answer,
                "correct": answer is not None and question.is_correct(answer),
            })

        events.append(("broadcast", {
            "type": SCORE,
            "room_id": self.room_id,
            "question_id": question.id,
            "final": False,
            "correct_answer": question.answer,
            "correct_letter": question.correct_letter(),
            "results": results,
            "leaderboard": self._leaderboard(),
        }, tuple(self.players)))

        self._begin_question(now, events)

    def _finish_quiz(self, events: list[tuple[Any, ...]]) -> None:
        self.state = FINISHED
        self.deadline = None
        self.question_started_at = None
        self.answered.clear()

        events.append(("broadcast", {
            "type": SCORE,
            "room_id": self.room_id,
            "final": True,
            "leaderboard": self._leaderboard(),
        }, tuple(self.players)))

    def _tick(self, now: float, events: list[tuple[Any, ...]]) -> None:
        if self.closed or self.state != ACTIVE or self.deadline is None:
            return

        if is_late(self.deadline, now):
            self._finalize_question(now, events)
            return

        self.countdown_sequence += 1
        events.append(("udp", {
            "type": COUNTDOWN,
            "room_id": self.room_id,
            "question_id": self._question().id,
            "sequence": self.countdown_sequence,
            "seconds_left": seconds_left(self.deadline, now),
        }, tuple(self.players)))

    def _run_timer(self) -> None:
        while not self._stop.wait(self.countdown_interval):
            with self.lock:
                if self.closed:
                    break
                if self.state != ACTIVE:
                    continue
                events: list[tuple[Any, ...]] = []
                self._tick(self.clock(), events)

            self._emit(events)

    def start_timer(self) -> None:
        if self._timer is not None and self._timer.is_alive():
            return

        self._stop.clear()
        self._timer = threading.Thread(
            target=self._run_timer,
            name=f"room-{self.room_id}-timer",
            daemon=True,
        )
        self._timer.start()

    def stop_timer(self) -> None:
        self._stop.set()

    def join_timer(self, timeout: float = 2.0) -> None:
        if (self._timer is not None and self._timer.is_alive()
                and self._timer is not threading.current_thread()):
            self._timer.join(timeout)

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "room_id": self.room_id,
                "host_id": self.host_id,
                "state": self.state,
                "question_number": self.question_index + 1,
                "total_questions": len(self.engine),
                "players": self._player_list(),
            }


class RoomManager:
    def __init__(
        self,
        engine: QuizEngine | None = None,
        notifier: RoomNotifier | None = None,
        clock: Callable[[], float] | None = None,
        *,
        questions_path: str | None = None,
        max_players: int = DEFAULT_MAX_PLAYERS,
        countdown_interval: float = DEFAULT_COUNTDOWN_INTERVAL,
    ) -> None:
        if engine is None:
            path = questions_path or DEFAULT_QUESTIONS_FILE
            engine = QuizEngine.from_file(path)
        if max_players < 1:
            raise ValueError("max_players must be at least 1")
        if countdown_interval <= 0:
            raise ValueError("countdown_interval must be positive")

        self.engine = engine
        self.notifier = notifier or RoomNotifier()
        self.clock = clock or time.monotonic
        self.max_players = max_players
        self.countdown_interval = countdown_interval

        self._rooms_lock = threading.RLock()
        self._rooms: dict[str, Room] = {}

    def _new_room_id(self) -> str:
        while True:
            room_id = "".join(
                secrets.choice(ROOM_ID_ALPHABET)
                for _ in range(ROOM_ID_LENGTH)
            )
            if room_id not in self._rooms:
                return room_id

    def _get_room(self, room_id: Any) -> Room | None:
        if not isinstance(room_id, str):
            return None
        with self._rooms_lock:
            return self._rooms.get(room_id)

    def create_room(self, host_id: str, host_name: str, room_id: str | None = None) -> dict[str, Any]:
        name = _clean_name(host_name, "Host name")
        if not isinstance(host_id, str) or not host_id:
            return _error("A valid client ID is required to create a room")
        if name is None:
            return _error("Host name must be a non-empty string of "
                          f"maximum {MAX_NAME_LENGTH} characters")

        with self._rooms_lock:
            if room_id is not None:
                if (not isinstance(room_id, str) or not room_id.strip()
                        or room_id in self._rooms):
                    return _error("Room ID is invalid or already in use")
                room_id = room_id.strip()
            else:
                room_id = self._new_room_id()

            room = Room(
                room_id=room_id,
                host_id=host_id,
                engine=self.engine,
                notifier=self.notifier,
                clock=self.clock,
                max_players=self.max_players,
                countdown_interval=self.countdown_interval,
            )
            room.players[host_id] = Player(host_id, name)
            self._rooms[room_id] = room
            players = room._player_list()

        return {"ok": True, "room_id": room_id, "players": players}

    def join_room(self, room_id: str, player_id: str, player_name: str) -> dict[str, Any]:
        name = _clean_name(player_name)
        if not isinstance(player_id, str) or not player_id:
            return _error("A valid client ID is required to join a room")
        if name is None:
            return _error(f"Name must be a non-empty string of maximum "
                          f"{MAX_NAME_LENGTH} characters")

        room = self._get_room(room_id)
        if room is None:
            return _error(f"Room {room_id!r} does not exist")

        with room.lock:
            if room.closed:
                return _error("Room no longer exists")
            if player_id in room.players:
                return _error("This client has already joined the room")
            if room.state == FINISHED:
                return _error("The quiz in this room has already finished")
            if len(room.players) >= room.max_players:
                return _error(f"Room is full (maximum {room.max_players} players)")
            if any(p.name.casefold() == name.casefold()
                   for p in room.players.values()):
                return _error(f"Player name {name!r} is already taken in this room")

            room.players[player_id] = Player(player_id, name)
            players = room._player_list()
            question = room._question()
            current_question = question.to_message(
                room.room_id, room.question_index + 1, len(room.engine),
            ) if room.state == ACTIVE and question is not None else None

            events: list[tuple[Any, ...]] = [("broadcast", {
                "type": PLAYER_JOINED,
                "room_id": room.room_id,
                "player": room.players[player_id].snapshot(),
                "players": players,
            }, tuple(room.players))]

        room._emit(events)
        return {
            "ok": True,
            "room_id": room.room_id,
            "players": players,
            "question": current_question,
        }

    def start_quiz(self, room_id: str, requester_id: str, *, start_timer: bool = True) -> dict[str, Any]:
        room = self._get_room(room_id)
        if room is None:
            return _error(f"Room {room_id!r} does not exist")

        with room.lock:
            if room.closed:
                return _error("Room no longer exists")
            if requester_id != room.host_id:
                return _error("Only the room host can start the quiz")
            if room.state == ACTIVE:
                return _error("The quiz is already running")

            for player in room.players.values():
                player.score = 0
            room.question_index = -1
            room.question_started_at = None
            room.deadline = None
            room.answered.clear()
            room.countdown_sequence = 0
            room.state = WAITING

            events: list[tuple[Any, ...]] = []
            room._begin_question(self.clock(), events)
            total = len(room.engine)

            if start_timer and room.state == ACTIVE:
                room.start_timer()

        room._emit(events)
        return {"ok": True, "room_id": room.room_id, "total_questions": total}

    def submit_answer(self, room_id: str, player_id: str,question_id: str, answer: Any) -> dict[str, Any]:
        room = self._get_room(room_id)
        if room is None:
            return _error(f"Room {room_id!r} does not exist")
        if not isinstance(player_id, str):
            return _error("A valid client ID is required to answer")
        if not isinstance(question_id, str):
            return _error("A valid question ID is required to answer")

        with room.lock:
            if room.closed:
                return _error("Room no longer exists")
            player = room.players.get(player_id)
            if player is None:
                return _error("This client is not a member of the room")
            if room.state != ACTIVE or room.deadline is None:
                return _error("No question is currently active")

            question = room._question()
            if question is None or question.id != question_id:
                return _error("The answer does not match the current question")
            if is_late(room.deadline, self.clock()):
                return _error("The answer was received after the deadline")
            if player_id in room.answered:
                return _error("An answer was already submitted for this question")

            normalized = room.engine.normalize_answer(answer, question)
            if normalized is None:
                return _error("Invalid answer; choose one of the listed choices")

            room.answered[player_id] = normalized
            correct, points = room.engine.grade(question, normalized)
            player.score += points

            events: list[tuple[Any, ...]] = [
                ("send", player_id, {
                    "type": ANSWER_RESULT,
                    "room_id": room.room_id,
                    "question_id": question.id,
                    "client_id": player_id,
                    "answer": normalized,
                    "correct_answer": question.answer,
                    "correct_letter": question.correct_letter(),
                    "correct": correct,
                    "points": points,
                    "score": player.score,
                }),
                ("broadcast", {
                    "type": SCORE,
                    "room_id": room.room_id,
                    "question_id": question.id,
                    "final": False,
                    "leaderboard": room._leaderboard(),
                }, tuple(room.players)),
            ]

            result = {
                "ok": True,
                "room_id": room.room_id,
                "correct": correct,
                "answer": normalized,
                "correct_answer": question.answer,
                "points": points,
                "score": player.score,
            }

        room._emit(events)
        return result

    def tick(self, room_id: str, now: float | None = None) -> bool:
        room = self._get_room(room_id)
        if room is None:
            return False

        with room.lock:
            if room.closed:
                return False
            events: list[tuple[Any, ...]] = []
            room._tick(self.clock() if now is None else now, events)

        room._emit(events)
        return True

    def get_leaderboard(self, room_id: str) -> dict[str, Any]:
        room = self._get_room(room_id)
        if room is None:
            return _error(f"Room {room_id!r} does not exist")

        with room.lock:
            if room.closed:
                return _error("Room no longer exists")
            leaderboard = room._leaderboard()
            state = room.state

        return {"ok": True, "room_id": room_id,
                "state": state, "leaderboard": leaderboard}

    def get_room(self, room_id: str) -> dict[str, Any]:
        room = self._get_room(room_id)
        if room is None:
            return _error(f"Room {room_id!r} does not exist")
        return {"ok": True, "room": room.snapshot()}

    def list_rooms(self) -> list[dict[str, Any]]:
        with self._rooms_lock:
            rooms = list(self._rooms.values())

        snapshots = [room.snapshot() for room in rooms]
        return [snapshot for snapshot in snapshots if snapshot["players"]]

    def handle_disconnect(self, client_id: str) -> list[str]:
        if not isinstance(client_id, str):
            return []

        with self._rooms_lock:
            rooms = list(self._rooms.values())

        affected: list[str] = []
        for room in rooms:
            removed: Player | None = None
            empty = False
            new_host: Player | None = None
            events: list[tuple[Any, ...]] = []

            with room.lock:
                if room.closed or client_id not in room.players:
                    continue

                removed = room.players.pop(client_id)
                room.answered.pop(client_id, None)
                affected.append(room.room_id)

                if removed.client_id == room.host_id and room.players:
                    new_host = next(iter(room.players.values()))
                    room.host_id = new_host.client_id
                    events.append(("broadcast", {
                        "type": HOST_CHANGED,
                        "room_id": room.room_id,
                        "host_id": new_host.client_id,
                        "host_name": new_host.name,
                    }, tuple(room.players)))

                if not room.players:
                    empty = True
                    room.closed = True
                    room.stop_timer()
                    with self._rooms_lock:
                        self._rooms.pop(room.room_id, None)
                else:
                    events.append(("broadcast", {
                        "type": PLAYER_LEFT,
                        "room_id": room.room_id,
                        "client_id": client_id,
                        "name": removed.name,
                        "players": room._player_list(),
                    }, tuple(room.players)))
                    if room.state == ACTIVE:
                        events.append(("broadcast", {
                            "type": SCORE,
                            "room_id": room.room_id,
                            "final": False,
                            "leaderboard": room._leaderboard(),
                        }, tuple(room.players)))

            room._emit(events)
            if empty:
                room.join_timer()

        return affected

    def close(self) -> None:
        with self._rooms_lock:
            rooms = list(self._rooms.values())
            self._rooms.clear()

        for room in rooms:
            with room.lock:
                room.closed = True
                room.stop_timer()

        for room in rooms:
            room.join_timer()

    def __enter__(self) -> RoomManager:
        """Allow use as a context manager."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        """Stop timers when the context manager exits."""
        self.close()

_manager: RoomManager | None = None
_manager_lock = threading.Lock()

def get_manager() -> RoomManager:
    global _manager

    if _manager is None:
        with _manager_lock:
            if _manager is None:
                _manager = RoomManager()
    return _manager


def configure(manager: RoomManager | None) -> None:
    global _manager

    with _manager_lock:
        if _manager is not None:
            _manager.close()
        _manager = manager if manager is not None else RoomManager()


def create_room(host_id: str, host_name: str, room_id: str | None = None) -> dict[str, Any]:
    return get_manager().create_room(host_id, host_name, room_id)


def join_room(room_id: str, player_id: str, player_name: str) -> dict[str, Any]:
    return get_manager().join_room(room_id, player_id, player_name)


def start_quiz(room_id: str, requester_id: str,
               *, start_timer: bool = True) -> dict[str, Any]:
    return get_manager().start_quiz(
        room_id, requester_id, start_timer=start_timer)


def submit_answer(room_id: str, player_id: str, question_id: str, answer: Any) -> dict[str, Any]:
    return get_manager().submit_answer(room_id, player_id, question_id, answer)


def tick(room_id: str, now: float | None = None) -> bool:
    return get_manager().tick(room_id, now)


def get_leaderboard(room_id: str) -> dict[str, Any]:
    return get_manager().get_leaderboard(room_id)


def get_room(room_id: str) -> dict[str, Any]:
    return get_manager().get_room(room_id)


def list_rooms() -> list[dict[str, Any]]:
    return get_manager().list_rooms()


def handle_disconnect(client_id: str) -> list[str]:
    return get_manager().handle_disconnect(client_id)


def close() -> None:
    global _manager

    with _manager_lock:
        if _manager is not None:
            _manager.close()
            _manager = None
