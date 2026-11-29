"""Terminal client for the Live Quiz Arena."""

from __future__ import annotations

import argparse
import os
import socket
import sys
import textwrap
import threading
from typing import Any

import protocol as P

DEFAULT_SERVER_PORT = 5555
UDP_BUFFER_SIZE = 2048

# These values track what the player is doing in the quiz.
LOBBY = "lobby"         # not in a room
WAITING = "waiting"     # in a room, waiting for the quiz
QUESTION = "question"   # a question is open and still needs an answer
ANSWERED = "answered"   # answer sent, waiting for results
REVIEW = "review"       # showing results before the next question

LINE_WIDTH = 60


def _colour_supported() -> bool:
    """Check whether the terminal can display colours."""
    if os.environ.get("NO_COLOR") or not sys.stdout.isatty():
        return False
    if os.name == "nt":
        os.system("")  # Enable ANSI colours in the Windows terminal.
    return True


USE_COLOUR = _colour_supported()


try:
    sys.stdout.reconfigure(errors="replace")
except AttributeError:
    pass

BOLD, DIM = "1", "2"
RED, GREEN, YELLOW, BLUE, MAGENTA, CYAN = "31", "32", "33", "34", "35", "36"

# Give each answer choice its own colour.
CHOICE_COLOURS = [RED, BLUE, YELLOW, GREEN, MAGENTA, CYAN]


def paint(text: str, *codes: str) -> str:
    """Add terminal colours to text when supported."""
    if not USE_COLOUR or not codes:
        return text
    return f"\033[{';'.join(codes)}m{text}\033[0m"


def rule(char: str = "─") -> str:
    return paint(char * LINE_WIDTH, DIM)


class QuizClient:
    """Handles the connection and the player side of the quiz."""

    def __init__(self, server_host: str, server_port: int,
                 name: str) -> None:
        """Set up the connection details and starting game state."""
        self.server_host = server_host
        self.server_port = server_port
        self.server_ip: str | None = None
        self.name = name

        self.tcp_socket: socket.socket | None = None
        self.udp_socket: socket.socket | None = None
        self.reader: P.MessageReader | None = None
        self.udp_port: int | None = None

        self.client_id: str | None = None
        self.registered = False
        self.running = False

        # Set when registration finishes or the connection closes.
        self.registration_event = threading.Event()

        # Only let one thread send over TCP at a time.
        self.send_lock = threading.Lock()

        # Stop the receiver threads from printing over each other.
        self.print_lock = threading.Lock()

        # The receiver thread updates the game state, while the main thread
        # reads it. Use a lock so they do not clash.
        self.state_lock = threading.Lock()
        self.phase = LOBBY
        self.room_id: str | None = None
        self.room_name: str | None = None   # name used in this room
        self.host_id: str | None = None
        self.players: list[dict[str, Any]] = []
        self.question: dict[str, Any] | None = None
        self.score = 0

        # Keep track of the latest countdown for each question. The
        # sequence starts over when a new question begins.
        self.countdown_seen: dict[str, int] = {}


    def connect(self) -> None:
        """Connect to the server and register this player."""
        try:
            # Save the server IP so we can ignore UDP packets from elsewhere.
            self.server_ip = socket.gethostbyname(self.server_host)

            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.bind(("0.0.0.0", 0))
            self.udp_socket.settimeout(1)
            self.udp_port = self.udp_socket.getsockname()[1]

            self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

            # Do not wait too long if the server cannot be reached.
            self.tcp_socket.settimeout(5)
            self.tcp_socket.connect((self.server_ip, self.server_port))
            self.tcp_socket.settimeout(None)

            self.reader = P.MessageReader(self.tcp_socket)
            self.running = True

            threading.Thread(
                target=self._tcp_receive_loop,
                daemon=True
            ).start()

            threading.Thread(
                target=self._udp_receive_loop,
                daemon=True
            ).start()

            self.send_tcp({
                "type": P.Register,
                "name": self.name,
                "udp_port": self.udp_port
            })

            self.wait_for_registration()

        except (OSError, ConnectionError, TimeoutError):
            self.quit()
            raise

    def send_tcp(self, message: dict[str, Any]) -> None:
        """Send one message to the server over TCP."""
        if self.tcp_socket is None:
            raise ConnectionError("TCP connection is not available")

        with self.send_lock:
            self.tcp_socket.sendall(P.encode(message))

    def wait_for_registration(self, timeout: float = 5) -> None:
        """Wait until the server accepts or rejects the player."""
        if not self.registration_event.wait(timeout):
            raise TimeoutError("The server did not respond in time.")

        if not self.registered:
            raise ConnectionError(
                "The server did not register this client.")

    def create_room(self) -> None:
        """Create a room and become its host."""
        self.send_tcp({"type": P.Create, "name": self.name})

    def join_room(self, room_id: str, username: str) -> None:
        """Join an existing room using its PIN."""
        with self.state_lock:
            self.room_name = username
        self.send_tcp({"type": P.Join, "room_id": room_id,
                       "name": username})

    def start_quiz(self) -> None:
        """Tell the server to start the quiz."""
        self.send_tcp({"type": P.Start})

    def answer(self, letter: str) -> bool:
        """Send an answer if a question is currently open."""
        with self.state_lock:
            question = self.question
            if self.phase != QUESTION or question is None:
                return False
            index = ord(letter.upper()) - ord("A")
            if not 0 <= index < len(question["choices"]):
                return False
            # Mark it as answered now to avoid sending the same answer twice.
            # If the server rejects it, _on_error changes the state back.
            self.phase = ANSWERED

        self.send_tcp({"type": P.Answer,
                       "question_id": question["question_id"],
                       "answer": letter.upper()})
        return True

    def _tcp_receive_loop(self) -> None:
        """Keep reading messages from the server."""
        try:
            while self.running:
                if self.reader is None:
                    break

                message = self.reader.read()

                if message is None:
                    break

                if message.get("type") == P.Error and not self.registered:
                    self.say(paint("Server: ", RED)
                             + message.get("reason", "Unknown error"))
                    self.registration_event.set()
                    break

                self.handle_message(message)

        except (OSError, ValueError) as e:
            if self.running:
                self.say(paint(f"Connection error: {e}", RED))

        finally:
            if self.running and self.registered:
                self.say("", paint("Lost the connection to the server. "
                                   "Press Enter to exit.", RED, BOLD))
            self.running = False
            self.registration_event.set()

    def _udp_receive_loop(self) -> None:
        """Listen for countdown updates from the server."""
        while self.running:
            try:
                if self.udp_socket is None:
                    break

                data, address = self.udp_socket.recvfrom(UDP_BUFFER_SIZE)

            except socket.timeout:
                continue

            except OSError as e:
                if self.running:
                    self.say(paint(f"UDP error: {e}", RED))
                break

            if address[0] != self.server_ip:
                continue

            try:
                message = P.decode(data)
            except ValueError:
                continue

            if message["type"] == P.Countdown:
                self._on_countdown(message)

    def handle_message(self, message: dict[str, Any]) -> None:
        """Send each server message to the right handler."""
        handlers = {
            P.Ack: self._on_ack,
            P.Error: self._on_error,
            P.Question: self._on_question,
            P.Score: self._on_score,
        }
        handler = handlers.get(message.get("type"))
        if handler is not None:
            handler(message)

    def _on_ack(self, message: dict[str, Any]) -> None:
        """Update the client after a successful request."""
        what = message.get("for")

        if what == P.Register:
            self.client_id = message.get("client_id")
            self.registered = bool(self.client_id)
            self.registration_event.set()

        elif what == P.Create:
            with self.state_lock:
                self.phase = WAITING
                self.countdown_seen.clear()
                self.room_id = message.get("room_id")
                self.room_name = self.name
                self.host_id = message.get("host_id")
                self.players = message.get("players", [])
                self.score = 0
            self.show_room_created()

        elif what == P.Join:
            with self.state_lock:
                self.phase = WAITING
                self.room_id = message.get("room_id")
                self.host_id = message.get("host_id")
                self.players = message.get("players", [])
                self.score = 0
            self.show_room_joined()
            # The server may include the current question if the quiz is already running.
            if message.get("question"):
                self._on_question(message["question"])

        elif what == P.Answer:
            with self.state_lock:
                self.score = message.get("score", self.score)
            self.show_answer_result(message)

        # No extra message is needed for start or quit; the question or goodbye
        # message will be shown separately.

    def _on_error(self, message: dict[str, Any]) -> None:
        """Show the error and allow another try when possible."""
        if message.get("for") == P.Answer:
            with self.state_lock:
                # The answer was rejected, so allow another attempt if
                # the question is still open.
                if self.phase == ANSWERED and self.question is not None:
                    self.phase = QUESTION
        self.say(paint("  ✗ ", RED, BOLD) + message.get("reason", "Error"))
        self.show_hint()

    def _on_question(self, message: dict[str, Any]) -> None:
        with self.state_lock:
            self.phase = QUESTION
            self.question = message
        self.show_question(message)

    def _on_score(self, message: dict[str, Any]) -> None:
        """Update the room or show the latest quiz results."""
        event = message.get("event")

        if event in ("player_joined", "player_left"):
            with self.state_lock:
                if self.room_id is None:
                    return  # the quiz is over; who leaves after doesn't matter
                self.players = message.get("players", self.players)
                count = len(self.players)
            verb = "joined" if event == "player_joined" else "left"
            colour = GREEN if verb == "joined" else YELLOW
            self.say(paint(f"  • {message.get('player')} {verb} the room",
                           colour) + paint(f"  ({count} in the room)", DIM))

        elif event == "host_changed":
            with self.state_lock:
                self.host_id = message.get("host_id")
                me = self.host_id == self.client_id
            if me:
                self.say(paint("  ★ You are the host now.", MAGENTA, BOLD))
                self.show_hint()
            else:
                self.say(paint(f"  ★ {message.get('host_name')} is the host now.",
                               MAGENTA))

        elif event == "question_end":
            with self.state_lock:
                self.phase = REVIEW
                question = self.question
                for row in message.get("leaderboard", []):
                    if row.get("client_id") == self.client_id:
                        self.score = row.get("score", self.score)
            self.show_question_results(message, question)

        elif event == "final":
            with self.state_lock:
                self.phase = LOBBY
                self.room_id = None
                self.question = None
            self.show_final(message)

        # Ignore regular score updates to avoid printing the leaderboard
        # after every answer.

    def _on_countdown(self, message: dict[str, Any]) -> None:
        """Update the timer when a newer countdown arrives."""
        question_id = message.get("question_id")
        sequence = message.get("sequence")
        left = message.get("seconds_left")
        if not isinstance(sequence, int) or not isinstance(left, int):
            return

        with self.state_lock:
            if sequence <= self.countdown_seen.get(question_id, -1):
                return  # duplicate or out-of-order packet
            self.countdown_seen[question_id] = sequence

            question = self.question
            if (question is None or question.get("question_id") != question_id
                    or self.phase != QUESTION):
                return
            duration = question.get("duration", left) or 1

        if left in (10, 5, 3, 2, 1):
            self.say(self.time_bar(left, duration))

    def say(self, *lines: str) -> None:
        """Print messages without the receiver threads overlapping."""
        with self.print_lock:
            for line in lines:
                print(line)
            print(paint("> ", CYAN, BOLD), end="", flush=True)

    def is_host(self) -> bool:
        with self.state_lock:
            return self.host_id is not None and self.host_id == self.client_id

    def hint_text(self) -> str:
        """Return the command that fits the current game state."""
        with self.state_lock:
            phase = self.phase
            host = self.host_id == self.client_id
            choices = len(self.question["choices"]) if self.question else 4

        if phase == LOBBY:
            return ("[1] Create a room   [2] Join a room   "
                    "[3] Connection info   [4] Quit")
        if phase == WAITING:
            if host:
                return "Type S to start the quiz when everyone is in  (Q to quit)"
            return "Waiting for the host to start the quiz...  (Q to quit)"
        if phase == QUESTION:
            last = chr(ord("A") + choices - 1)
            return f"Type your answer (A-{last}) and press Enter"
        if phase == ANSWERED:
            return "Answer locked in. Waiting for the others..."
        return "Next question coming up..."

    def show_hint(self) -> None:
        self.say(paint(self.hint_text(), DIM))

    def show_room_created(self) -> None:
        with self.state_lock:
            room_id = self.room_id
        self.say(
            "",
            rule("="),
            "  Your room is ready!  PIN: " + paint(f" {room_id} ", BOLD, "7"),
            "  Share the PIN so others can join (up to 5 players).",
            rule("="),
            paint(self.hint_text(), DIM),
        )

    def show_room_joined(self) -> None:
        with self.state_lock:
            room_id = self.room_id
            names = [p["name"] + (" (host)" if p["client_id"] == self.host_id
                                  else "")
                     for p in self.players]
        self.say(
            "",
            paint(f"  You're in room {room_id}!", GREEN, BOLD),
            "  Players: " + ", ".join(names),
            paint(self.hint_text(), DIM),
        )

    def time_bar(self, left: int, duration: float) -> str:
        width = 20
        filled = round(width * left / duration) if duration else 0
        colour = GREEN if left > 5 else (YELLOW if left > 2 else RED)
        bar = paint("█" * filled, colour) + paint("░" * (width - filled), DIM)
        return f"{bar} {paint(f'{left}s', colour, BOLD)}"

    def show_question(self, message: dict[str, Any]) -> None:
        number = message.get("number", 1)
        total = message.get("total", "?")
        duration = message.get("duration", 0)
        header = f" Question {number} of {total}"
        timer = f"{duration:g} seconds "

        lines = [""]
        if number == 1:
            lines += [paint("  Here we go!", MAGENTA, BOLD)]
        lines += [
            rule("━"),
            paint(header, BOLD) + timer.rjust(LINE_WIDTH - len(header)),
            "",
        ]
        for text in textwrap.wrap(message.get("prompt", ""), LINE_WIDTH - 2):
            lines.append(" " + paint(text, BOLD))
        lines.append("")
        for i, choice in enumerate(message.get("choices", [])):
            colour = CHOICE_COLOURS[i % len(CHOICE_COLOURS)]
            lines.append("   " + paint(f" {chr(65 + i)} ", BOLD, "7", colour)
                         + "  " + choice)
        lines += [rule("━"), paint(self.hint_text(), DIM)]
        self.say(*lines)

    def show_answer_result(self, message: dict[str, Any]) -> None:
        if message.get("correct"):
            self.say(paint(f"  ✓ Correct! +{message.get('points', 0)} points",
                           GREEN, BOLD)
                     + paint(f"   (you have {message.get('score', 0)})", DIM),
                     paint(self.hint_text(), DIM))
        else:
            right = message.get("correct_letter")
            extra = f" The answer was {right}." if right else ""
            self.say(paint(f"  ✗ Not quite.{extra}", RED, BOLD)
                     + paint(f"   (you have {message.get('score', 0)})", DIM),
                     paint(self.hint_text(), DIM))

    def leaderboard_lines(self, board: list[dict[str, Any]],
                          limit: int | None = None) -> list[str]:
        """Build the lines shown in the leaderboard."""
        if not board:
            return ["  (nobody left in the room)"]
        top = max(row.get("score", 0) for row in board) or 1
        medal_colours = {1: YELLOW, 2: "37", 3: RED}
        lines = []
        for row in board[:limit]:
            rank = row.get("rank", "-")
            me = row.get("client_id") == self.client_id
            name = row.get("name", "?") + (" (you)" if me else "")
            score = row.get("score", 0)
            bar = "▇" * max(1, round(16 * score / top)) if score else ""
            line = (paint(f"  #{rank:<2}", medal_colours.get(rank, DIM), BOLD)
                    + f" {name:<24}" + paint(f"{score:>4}", BOLD)
                    + "  " + paint(bar, CYAN))
            lines.append(paint(line, BOLD) if me else line)
        return lines

    def show_question_results(self, message: dict[str, Any],
                              question: dict[str, Any] | None) -> None:
        letter = message.get("correct_letter", "?")
        index = message.get("correct_answer")
        answer_text = ""
        if question and isinstance(index, int) and \
                0 <= index < len(question.get("choices", [])):
            answer_text = f" - {question['choices'][index]}"

        results = message.get("results", [])
        got_it = [r["name"] for r in results if r.get("correct")]
        mine = next((r for r in results
                     if r.get("client_id") == self.client_id), None)

        lines = ["", paint("  Time's up!", BOLD)
                 + f"  The answer was {paint(letter + answer_text, GREEN, BOLD)}"]
        if mine is not None and not mine.get("answered"):
            lines.append(paint("  You didn't answer this one.", YELLOW))
        if got_it:
            lines.append(paint("  Got it right: ", DIM) + ", ".join(got_it))
        else:
            lines.append(paint("  Nobody got this one!", DIM))
        lines += ["", paint("  Leaderboard", BOLD)]
        lines += self.leaderboard_lines(message.get("leaderboard", []))
        self.say(*lines)

    def show_final(self, message: dict[str, Any]) -> None:
        board = message.get("leaderboard", [])
        lines = ["", rule("="), paint("FINAL RESULTS", YELLOW, BOLD), ""]
        lines += self.leaderboard_lines(board)
        mine = next((r for r in board
                     if r.get("client_id") == self.client_id), None)
        if mine is not None:
            rank = mine.get("rank")
            if rank == 1:
                note = "You won! Well played."
            elif rank in (2, 3):
                note = f"You finished #{rank}. So close!"
            else:
                note = f"You finished #{rank}. Better luck next round!"
            lines += ["", paint("  " + note, MAGENTA, BOLD)]
        lines += [rule("="), "",
                  "Want another round? Create or join a new room.",
                  paint(self.hint_text(), DIM)]
        self.say(*lines)

    def quit(self) -> None:
        """Leave the room and close both connections."""
        if self.running:
            try:
                self.send_tcp({"type": P.Quit})
            except OSError:
                pass

        self.running = False
        self.registration_event.set()

        if self.udp_socket is not None:
            try:
                self.udp_socket.close()
            except OSError:
                pass

        if self.tcp_socket is not None:
            try:
                self.tcp_socket.close()
            except OSError:
                pass


def handle_input(client: QuizClient, line: str) -> bool:
    """Handle one command typed by the player."""
    with client.state_lock:
        phase = client.phase

    key = line.lower()

    if key in ("q", "quit", "exit") or (phase == LOBBY and key == "4"):
        return False

    if phase == LOBBY:
        if key == "1":
            client.create_room()
        elif key == "2":
            pin = input("  Room PIN: ").strip()
            if not pin:
                client.show_hint()
                return True
            username = input(f"  Your name in this room [{client.name}]: ").strip()
            client.join_room(pin, username or client.name)
        elif key == "3":
            client.say(
                "",
                f"  Server:    {client.server_host} ({client.server_ip})",
                f"  TCP port:  {client.server_port}",
                f"  UDP port:  {client.udp_port}",
                f"  Client ID: {client.client_id}",
                paint(client.hint_text(), DIM),
            )
        else:
            client.show_hint()

    elif phase == WAITING:
        if key in ("s", "start") and client.is_host():
            client.start_quiz()
        else:
            client.show_hint()

    elif phase == QUESTION:
        if len(line) == 1 and line.isalpha() and client.answer(line):
            pass  # The server reply will show whether the answer was accepted.
        else:
            client.show_hint()

    else:
        client.show_hint()

    return True


def run_terminal(client: QuizClient) -> None:
    """Connect to the server and run the terminal menu."""
    try:
        client.connect()

        client.say(
            "",
            rule("="),
            paint("   LIVE QUIZ ARENA", MAGENTA, BOLD),
            rule("="),
            f"  Hi {paint(client.name, BOLD)}! You're connected "
            f"to {client.server_host}.",
            "",
            paint(client.hint_text(), DIM),
        )

        while client.running:
            try:
                line = input().strip()
            except EOFError:
                break
            if not client.running:
                break
            if not line:
                client.show_hint()
                continue
            if not handle_input(client, line):
                break

    except (OSError, ConnectionError, TimeoutError) as e:
        print("\nConnection failed:", e)

    except KeyboardInterrupt:
        pass

    finally:
        client.quit()
        print("\nBye! Thanks for playing.")


def main() -> None:
    """Read the command-line options and start the client."""
    parser = argparse.ArgumentParser()

    parser.add_argument("--host", required=True, help="Server IP address")
    parser.add_argument("--port", type=int, default=DEFAULT_SERVER_PORT)
    parser.add_argument("--name", default="anonymous")
    args = parser.parse_args()

    client = QuizClient(args.host, args.port, args.name)
    run_terminal(client)


if __name__ == "__main__":
    main()