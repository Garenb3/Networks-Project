"""
test_rooms.py - Several complete quizzes running at the same time.

Default: 3 rooms x 5 players. Checks unique PINs, the 5-player limit,
isolation between rooms (TCP and UDP), scores and final leaderboards.

Run:  python test_rooms.py --host SERVER_IP
The --questions file must be the same one the server loaded.
"""

import argparse
import threading

import protocol as P
from quiz_engine import load_questions
from Tests.testbot import Bot

failures = []
print_lock = threading.Lock()


def check(ok, text):
    """Print and record one PASS/FAIL result."""
    with print_lock:
        print(f"  [{'PASS' if ok else 'FAIL'}] {text}")
        if not ok:
            failures.append(text)


def play(bot, index, key, record):
    """
    Answer every question. Player number `index` answers the last `index`
    questions wrongly, so the players of a room end with different scores
    (as far as the number of questions allows).
    """
    try:
        total = len(key)
        expected = 0
        for number in range(1, total + 1):
            q = bot.question(timeout=max(x.duration for x in key.values()) + 15)
            item = key[q["question_id"]]
            right = number <= total - index
            choice = item.answer if right else (item.answer + 1) % len(item.choices)
            bot.send(type=P.Answer, question_id=q["question_id"],
                     answer=chr(65 + choice))
            reply = bot.ack(P.Answer)
            expected += item.points if right else 0
            assert reply["correct"] == right and reply["score"] == expected
        final = bot.event("final", timeout=item.duration + 15)
        record.update(expected=expected, final=final)
    except Exception as e:
        record["error"] = repr(e)


def main():
    """Set up the rooms, run all quizzes together and verify the results."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=5555)
    parser.add_argument("--rooms", type=int, default=3)
    parser.add_argument("--players", type=int, default=5)
    parser.add_argument("--questions", default="questions.json")
    args = parser.parse_args()
    key = {q.id: q for q in load_questions(args.questions)}

    rooms = []
    for r in range(args.rooms):
        bots = [Bot(args.host, args.port, f"R{r + 1}-P{p + 1}")
                for p in range(args.players)]
        pin = bots[0].create()
        for bot in bots[1:]:
            bot.join(pin)
        rooms.append((pin, bots))
        print(f"Room {r + 1}: PIN {pin}: " + ", ".join(b.name for b in bots))

    print("\n--- Setup checks ---")
    check(len({pin for pin, _ in rooms}) == args.rooms, "all room PINs are unique")
    if args.players == 5:
        extra = Bot(args.host, args.port, "Extra")
        extra.send(type=P.Join, room_id=rooms[0][0], name="Extra")
        reply = extra.error()
        check("full" in reply["reason"], f"6th player rejected: {reply['reason']}")
        extra.close()

    print(f"\n--- Starting all {args.rooms} quizzes together ---")
    records = [[{} for _ in bots] for _, bots in rooms]
    threads = [threading.Thread(target=play, args=(b, i, key, records[r][i]))
               for r, (_, bots) in enumerate(rooms) for i, b in enumerate(bots)]
    for t in threads:
        t.start()
    for _, bots in rooms:
        bots[0].send(type=P.Start)
    print(f"{len(threads)} players are playing, please wait...")
    for t in threads:
        t.join()

    for r, (pin, bots) in enumerate(rooms):
        print(f"\n--- Room {r + 1} (PIN {pin}) final leaderboard ---")
        errors = [x["error"] for x in records[r] if "error" in x]
        if errors:
            check(False, f"players failed: {errors}")
            continue
        board = records[r][0]["final"]["leaderboard"]
        for row in board:
            print(f"  #{row['rank']}  {row['name']:<8} {row['score']:>4}")
        check({x["name"] for x in board} == {b.name for b in bots},
              "leaderboard holds exactly this room's players")
        check(all(x["final"]["leaderboard"] == board for x in records[r]),
              "all players received the same final leaderboard")
        scores = {x["client_id"]: x["score"] for x in board}
        check(all(scores.get(b.cid) == records[r][i]["expected"]
                  for i, b in enumerate(bots)), "server scores match expected")
        check(all(m.get("room_id") == pin for b in bots for m in b.inbox
                  if "room_id" in m), "no leftover TCP message from another room")
        check(all(b.countdowns and all(c["room_id"] == pin for c in b.countdowns)
                  for b in bots), "every player got UDP countdowns for own room only")
        print(f"  UDP countdowns per player: {[len(b.countdowns) for b in bots]}")

    for _, bots in rooms:
        for bot in bots:
            bot.close()
    print("\nRESULT:", "ALL CHECKS PASSED" if not failures
          else f"{len(failures)} CHECK(S) FAILED")
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()