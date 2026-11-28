from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import protocol as P

DEFAULT_QUESTIONS_FILE = Path(__file__).with_name("questions.json")

DEFAULT_POINTS = 10

QUESTION = P.Question
ANSWER_RESULT = "answer_result"
SCORE = P.Score
COUNTDOWN = P.Countdown
PLAYER_JOINED = "player_joined"
PLAYER_LEFT = "player_left"
HOST_CHANGED = "host_changed"


@dataclass(frozen=True)
class Question:
    """One immutable quiz question."""

    id: str
    prompt: str
    choices: tuple[str, ...]
    answer: int
    duration: float
    points: int = DEFAULT_POINTS

    def is_correct(self, answer: int) -> bool:
        return answer == self.answer

    def correct_letter(self) -> str:
        return chr(ord("A") + self.answer)

    def to_message(self, room_id: str, number: int, total: int) -> dict[str, Any]:
        return {
            "type": QUESTION,
            "room_id": room_id,
            "question_id": self.id,
            "number": number,
            "total": total,
            "prompt": self.prompt,
            "choices": list(self.choices),
            "duration": self.duration,
        }


def _parse_answer(value: Any, choice_count: int) -> int | None:
    if isinstance(value, bool):
        return None

    if isinstance(value, int):
        index = value
    elif isinstance(value, str):
        text = value.strip().upper()

        if len(text) == 1 and "A" <= text <= "Z":
            index = ord(text) - ord("A")
        elif text.isdigit():
            index = int(text)
        else:
            return None
    else:
        return None

    if 0 <= index < choice_count:
        return index

    return None


def parse_questions(data: Any) -> tuple:
    if isinstance(data, dict):
        data = data.get("questions")

    if not isinstance(data, list) or not data:
        raise ValueError("Question data must be a non-empty list of questions")

    questions: list[Question] = []
    seen_ids: set[str] = set()

    for position, item in enumerate(data, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"Question {position} must be a JSON object")

        question_id = item.get("id")
        if not isinstance(question_id, str) or not question_id.strip():
            raise ValueError(f"Question {position} needs a non-empty string id")
        question_id = question_id.strip()

        if question_id in seen_ids:
            raise ValueError(f"Duplicate question id: {question_id}")
        seen_ids.add(question_id)

        prompt = item.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError(f"Question {question_id} needs a non-empty prompt")

        raw_choices = item.get("choices")
        if (not isinstance(raw_choices, list) or len(raw_choices) < 2
                or any(not isinstance(c, str) or not c.strip()
                       for c in raw_choices)):
            raise ValueError(
                f"Question {question_id} needs at least two non-empty choices")

        choices = tuple(c.strip() for c in raw_choices)
        if len({c.casefold() for c in choices}) != len(choices):
            raise ValueError(f"Question {question_id} has duplicate choices")

        answer = _parse_answer(item.get("answer"), len(choices))
        if answer is None:
            raise ValueError(
                f"Question {question_id} needs an answer index in "
                f"[0, {len(choices) - 1}]")

        duration = item.get("duration")
        if (isinstance(duration, bool) or not isinstance(duration, (int, float))
                or not 0 < duration <= 3600):
            raise ValueError(
                f"Question {question_id} needs a duration in (0, 3600]")

        points = item.get("points", DEFAULT_POINTS)
        if isinstance(points, bool) or not isinstance(points, int) or points <= 0:
            raise ValueError(f"Question {question_id} needs positive integer points")

        questions.append(Question(
            id=question_id,
            prompt=prompt.strip(),
            choices=choices,
            answer=answer,
            duration=float(duration),
            points=points,
        ))

    return tuple(questions)


def load_questions(path: str | Path = DEFAULT_QUESTIONS_FILE) -> tuple[Question, ...]:
    with open(path, "r", encoding="utf-8") as question_file:
        data = json.load(question_file)

    return parse_questions(data)


def deadline_for(start: float, duration: float) -> float:
    return start + duration


def is_late(deadline: float | None, now: float) -> bool:
    return deadline is None or now >= deadline


def seconds_left(deadline: float, now: float) -> int:
    return max(0, math.ceil(deadline - now))


class QuizEngine:
    def __init__(self, questions: Any = None) -> None:
        """
        Build an engine from Question objects, decoded JSON, or a file path.
        Args:
            questions: A sequence of Question objects, decoded JSON data,
                       a path to a JSON file, or None to use questions.json.
        Raises:
            ValueError: If the questions are invalid or empty.
        """
        if questions is None:
            parsed = load_questions()
        elif isinstance(questions, (str, Path)):
            parsed = load_questions(questions)
        elif all(isinstance(q, Question) for q in questions):
            parsed = tuple(questions)
        else:
            parsed = parse_questions(questions)

        if not parsed:
            raise ValueError("A quiz needs at least one question")

        self._questions: tuple[Question, ...] = parsed

    @classmethod
    def from_file(cls, path: str | Path = DEFAULT_QUESTIONS_FILE) -> QuizEngine:
        return cls(load_questions(path))

    @property
    def questions(self) -> tuple[Question, ...]:
        return self._questions

    def __len__(self) -> int:
        return len(self._questions)

    def question_at(self, index: int) -> Question | None:
        if 0 <= index < len(self._questions):
            return self._questions[index]
        return None

    def normalize_answer(self, value: Any, question: Question) -> int | None:
        return _parse_answer(value, len(question.choices))

    def grade(self, question: Question, answer: int) -> tuple[bool, int]:
        correct = question.is_correct(answer)
        return correct, question.points if correct else 0
