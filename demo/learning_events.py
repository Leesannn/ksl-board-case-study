"""Wire format for the iOS app's v1 event batches."""
import re
from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator

Text = Annotated[str, Field(strict=True, min_length=1, max_length=256, pattern=r"\S")]
Count = Annotated[int, Field(strict=True, ge=0)]
Attempt = Annotated[int, Field(strict=True, ge=1)]
Flag = Annotated[bool, Field(strict=True)]
Probability = Annotated[float, Field(strict=True, ge=0, le=1, allow_inf_nan=False)]
Outcome = Literal["correct", "read", "wrong_word", "unsure", "unknown", "hands_unseen", "no_hands", "too_short"]


def parse_utc(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)", value
    ):
        raise ValueError("An ISO 8601 UTC timestamp is required")
    datetime.fromisoformat(value)
    return value


Utc = Annotated[str, BeforeValidator(parse_utc)]


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID
    schema_version: Annotated[int, Field(strict=True, ge=1, le=1)]
    event_time: Utc
    seq: Count
    user_id: UUID
    session_id: UUID
    app_version: Text
    model_version: Text
    device: Text


class LessonEvent(Event):
    source: Literal["practice"] | None = None
    lesson_id: Text
    word: Text


class LessonStarted(LessonEvent):
    event_type: Literal["lesson_started"]


class PracticeAttempt(LessonEvent):
    event_type: Literal["practice_attempt"]
    attempt: Attempt


class Retry(LessonEvent):
    event_type: Literal["retry"]
    attempt: Attempt
    previous_outcome: Outcome


class LessonSummary(LessonEvent):
    event_type: Literal["lesson_completed", "lesson_ended"]
    total_attempts: Count
    success_count: Count

    @model_validator(mode="after")
    def validate_counts(self):
        if self.success_count > self.total_attempts:
            raise ValueError("Success count exceeds attempt count")
        return self


class RecognitionResult(Event):
    event_type: Literal["recognition_result"]
    source: Literal["practice", "translate"]
    outcome: Outcome
    lesson_id: Text | None = None
    attempt: Attempt | None = None
    is_correct: Flag | None = None
    word: Text | None = None
    predicted_word: Text | None = None
    confidence: Probability | None = None
    target_probability: Probability | None = None
    probabilities: Annotated[dict[Text, Probability], Field(max_length=6)] | None = None
    duration_ms: Count | None = None
    hand_missing_ratio: Probability | None = None
    reading_id: Text | None = None
    sample_id: Text | None = None

    @model_validator(mode="after")
    def validate_source(self):
        if self.source == "practice" and (
            self.lesson_id is None or self.attempt is None or self.word is None
        ):
            raise ValueError("Practice results require lesson_id, attempt and word")
        return self


class AnswerSelected(Event):
    event_type: Literal["answer_selected"]
    source: Literal["translate"] | None = None
    reading_id: Text
    predicted_word: Text | None = None
    selected_word: Text
    was_corrected: Flag
    confidence: Probability | None = None
    probabilities: Annotated[dict[Text, Probability], Field(max_length=6)] | None = None
    sample_id: Text | None = None


LearningEvent = Annotated[
    LessonStarted | PracticeAttempt | RecognitionResult | Retry | LessonSummary | AnswerSelected,
    Field(discriminator="event_type"),
]


class EventBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sent_at: Utc
    count: Annotated[int, Field(strict=True, ge=1, le=100)]
    events: Annotated[list[LearningEvent], Field(min_length=1, max_length=100)]

    @model_validator(mode="after")
    def validate_count(self):
        if self.count != len(self.events):
            raise ValueError("Count must match the number of events")
        return self
