# Member 2 integration contract (quiz engine / rooms)

Files owned by Member 2: `quiz_engine.py`, `room_manager.py`, `questions.json`,
`test_quiz_engine.py`, `test_room_manager.py`. No sockets or threads belonging
to other members were modified.

## 1. Run the unit tests

```bash
python -m unittest discover -p "test_*.py" -v
```

19 tests cover question loading, answer normalisation, scoring, deadlines,
question progression, countdowns, duplicate answers, room isolation,
disconnects, and 15-player / 3-room concurrent operations. Tests use a fake
clock and a fake notifier, so they need no server and finish in ~0.1 s.

## 2. Install the notifier once at server start-up

`tcp_server.py` constructs `udp_server` inside `tcp_loop()`. Create the room
manager immediately after that so UDP broadcasts have a valid socket:

```python
import room_manager as RM

class ServerNotifier(RM.RoomNotifier):
    def send(self, client_id, message):
        send_tcp(client_id, message)

    def broadcast(self, room_id, message, client_ids):
        for client_id in client_ids:
            send_tcp(client_id, message)

    def udp_broadcast(self, room_id, message, client_ids):
        with clientLock:
            records = [clients[cid] for cid in client_ids if cid in clients]
        if udp_server is not None:
            udp_server.broadcast_udp(records, message)

RM.configure(RM.RoomManager(notifier=ServerNotifier()))
```

Call `RM.close()` in `tcp_loop()`'s `finally` block to stop all room timers.
For every client that disconnects (quit, socket close or timeout), call
`RM.handle_disconnect(client_id)` in `tcp_thread_runner()`'s `finally` block.

## 3. Dispatch TCP requests

All facade functions return a JSON-serialisable dict with an `ok` flag. Send
the returned fields in an `ack` message, or an `error` message using `reason`.
The client ID is the one returned by registration (`f"{address}"` in the
current server), so it must not be trusted from the client message.

| Incoming `type` | Required fields | Call | Response fields |
|---|---|---|---|
| `create` | `name` (or use registered name) | `RM.create_room(cid, name)` | `room_id`, `players` |
| `join` | `room_id`, `name` | `RM.join_room(room_id, cid, name)` | `room_id`, `players`, `question` |
| `start` | `room_id` | `RM.start_quiz(room_id, cid)` | `total_questions` |
| `answer` | `room_id`, `question_id`, `answer` | `RM.submit_answer(...)` | `correct`, `answer`, `correct_answer`, `points`, `score` |
| `score` | `room_id` | `RM.get_leaderboard(room_id)` | `state`, `leaderboard` |

Example dispatch sketch inside `tcp_process()`:

```python
if msg_type == P.Create:
    result = RM.create_room(cid, message.get("name", clients[cid]["name"]))
elif msg_type == P.Join:
    result = RM.join_room(message.get("room_id"), cid, message.get("name", ""))
elif msg_type == P.Start:
    result = RM.start_quiz(message.get("room_id"), cid)
elif msg_type == P.Answer:
    result = RM.submit_answer(message.get("room_id"), cid,
                              message.get("question_id"), message.get("answer"))
elif msg_type == P.Score:
    result = RM.get_leaderboard(message.get("room_id"))
else:
    raise ValueError(f"Unknown message type: {msg_type}")

if result["ok"]:
    send_tcp(cid, {"type": P.Ack, "for": msg_type, **result})
else:
    raise ValueError(result["reason"])
```

Note: `tcp_server.py` line 217 currently references `P.start` (lowercase),
which does not exist in `protocol.py`. Member 1 should change it to `P.Start`
when integrating the dispatch above.

## 4. Messages emitted by Member 2's modules

| Type | Transport | Fields |
|---|---|---|
| `question` | TCP (room broadcast) | `room_id`, `question_id`, `number`, `total`, `prompt`, `choices`, `duration` |
| `answer_result` | TCP (to submitter) | `room_id`, `question_id`, `client_id`, `answer`, `correct_answer`, `correct_letter`, `correct`, `points`, `score` |
| `score` | TCP (room broadcast) | `room_id`, `final`, `leaderboard` (ranked `client_id`, `name`, `score`); question-close messages also include `question_id`, `correct_answer`, `correct_letter`, `results` |
| `countdown` | UDP (room broadcast) | `room_id`, `question_id`, `sequence`, `seconds_left` |
| `player_joined` / `player_left` | TCP (room broadcast) | `room_id`, `player` or `client_id`/`name`, `players` |
| `host_changed` | TCP (room broadcast) | `room_id`, `host_id`, `host_name` |

`answer_result`, `player_joined`, `player_left` and `host_changed` are new
type strings exported from `quiz_engine.py`. They are not yet added to
`protocol.py`, which is owned by Member 1.

The `question` message deliberately contains **no absolute deadline**:
the server clock is monotonic and meaningless on client machines. Clients
start their local countdown from `duration`; the server alone decides whether
an answer is late using its own deadline. UDP countdowns are advisory only.

Answers may be a zero-based integer index or a letter string (`"A"`, `"a"`).
All formats are normalised server-side before grading.

## 5. Design notes for the report

* One registry lock protects only the room dictionary; each room has its own
  `RLock` for players, scores, answers, deadline and countdown state.
* Socket writes are queued as events and performed after the room lock is
  released, so no callback can block or deadlock the game state.
* Each room has an independent timer thread that ticks once per second. It
  publishes UDP countdowns, finalises questions at the deadline and broadcasts
  the next question or the final leaderboard.
* Deadlines are exclusive (`now >= deadline` is late). Duplicate, invalid,
  mismatched and late answers never change a score.
* A disconnect removes the player from all rooms, transfers hosting to the
  earliest remaining joiner, keeps the quiz alive for the rest, and closes an
  empty room (stopping its timer).
