from __future__ import annotations

import asyncio
import logging
import random
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Optional

from .models import DeviceType, EventType, MovieEventIn
from .producer import KafkaEventProducer

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MovieCatalogItem:
    movie_id: str
    title: str
    duration_seconds: int
    weight: float


# Realistic cinema catalog with Zipf-like popularity weights
MOVIE_CATALOG: list[MovieCatalogItem] = [
    MovieCatalogItem("movie-001", "Interstellar", 10140, 14.0),
    MovieCatalogItem("movie-002", "Dune: Part Two", 9960, 12.5),
    MovieCatalogItem("movie-003", "Inception", 8880, 11.0),
    MovieCatalogItem("movie-004", "Oppenheimer", 10800, 9.5),
    MovieCatalogItem("movie-005", "The Dark Knight", 9120, 8.5),
    MovieCatalogItem("movie-006", "Blade Runner 2049", 9840, 7.2),
    MovieCatalogItem("movie-007", "Arrival", 6960, 6.4),
    MovieCatalogItem("movie-008", "Parasite", 7920, 5.8),
    MovieCatalogItem("movie-009", "Spider-Man: Across the Spider-Verse", 8400, 5.1),
    MovieCatalogItem("movie-010", "The Matrix", 8160, 4.6),
    MovieCatalogItem("movie-011", "Whiplash", 6420, 3.8),
    MovieCatalogItem("movie-012", "Ex Machina", 6480, 3.3),
    MovieCatalogItem("movie-013", "Mad Max: Fury Road", 7200, 2.9),
    MovieCatalogItem("movie-014", "Her", 7560, 2.5),
    MovieCatalogItem("movie-015", "Tenet", 9000, 2.1),
    MovieCatalogItem("movie-016", "Severance Pilot", 3420, 1.8),
    MovieCatalogItem("movie-017", "Andor S1E1", 2520, 1.5),
    MovieCatalogItem("movie-018", "The Prestige", 7800, 1.3),
    MovieCatalogItem("movie-019", "Sicario", 7260, 1.1),
    MovieCatalogItem("movie-020", "Dune: Part One", 9300, 1.0),
]

DEVICE_WEIGHTS: list[tuple[DeviceType, float]] = [
    (DeviceType.TV, 0.36),
    (DeviceType.DESKTOP, 0.28),
    (DeviceType.MOBILE, 0.25),
    (DeviceType.TABLET, 0.11),
]

# Typical returning probability curve by day_offset (Day 1..Day 7+)
DEFAULT_RETENTION_CURVE: dict[int, float] = {
    1: 0.64,
    2: 0.52,
    3: 0.44,
    4: 0.37,
    5: 0.32,
    6: 0.28,
    7: 0.25,
}


def _pick_movie(rng: random.Random) -> MovieCatalogItem:
    weights = [m.weight for m in MOVIE_CATALOG]
    return rng.choices(MOVIE_CATALOG, weights=weights, k=1)[0]


def _pick_device(rng: random.Random) -> DeviceType:
    devices = [d for d, _ in DEVICE_WEIGHTS]
    weights = [w for _, w in DEVICE_WEIGHTS]
    return rng.choices(devices, weights=weights, k=1)[0]


def generate_viewing_session(
    user_id: str,
    start_time: datetime,
    rng: random.Random,
    device_type: Optional[DeviceType] = None,
    movie: Optional[MovieCatalogItem] = None,
    session_id: Optional[str] = None,
) -> list[MovieEventIn]:
    """Generate a coherent single playback session preserving domain invariants:
    - Optional SEARCHED occurs before VIEW_STARTED (progress_seconds = 0).
    - VIEW_STARTED always precedes VIEW_PAUSED, VIEW_RESUMED, and VIEW_FINISHED.
    - Playback progress_seconds strictly increases across playback lifecycle events:
      VIEW_STARTED < VIEW_PAUSED < VIEW_RESUMED < VIEW_FINISHED.
    - Timestamps are strictly non-decreasing (strictly increasing for playback steps).
    """
    chosen_movie = movie or _pick_movie(rng)
    chosen_device = device_type or _pick_device(rng)
    sid = session_id or f"sess-{uuid.UUID(int=rng.getrandbits(128))}"

    events: list[MovieEventIn] = []
    cursor_time = start_time.astimezone(timezone.utc)

    # 35% of viewing sessions start with a catalog search
    if rng.random() < 0.35:
        search_time = cursor_time - timedelta(seconds=rng.randint(15, 180))
        events.append(
            MovieEventIn(
                event_id=str(uuid.UUID(int=rng.getrandbits(128))),
                user_id=user_id,
                movie_id=chosen_movie.movie_id,
                event_type=EventType.SEARCHED,
                timestamp=search_time,
                device_type=chosen_device,
                session_id=sid,
                progress_seconds=0,
            )
        )

    # VIEW_STARTED always initiates playback at progress_seconds = 0
    progress = 0
    events.append(
        MovieEventIn(
            event_id=str(uuid.UUID(int=rng.getrandbits(128))),
            user_id=user_id,
            movie_id=chosen_movie.movie_id,
            event_type=EventType.VIEW_STARTED,
            timestamp=cursor_time,
            device_type=chosen_device,
            session_id=sid,
            progress_seconds=progress,
        )
    )

    duration = max(600, chosen_movie.duration_seconds)

    # 55% of sessions experience 1..2 pause/resume cycles
    pause_cycles = rng.choices([0, 1, 2], weights=[0.45, 0.40, 0.15], k=1)[0]
    for cycle in range(pause_cycles):
        max_next = int(duration * (0.35 + 0.25 * cycle))
        min_next = progress + 120
        if min_next >= max_next:
            break
        watched_delta = rng.randint(min_next, max_next) - progress
        progress += watched_delta
        cursor_time += timedelta(seconds=watched_delta)
        events.append(
            MovieEventIn(
                event_id=str(uuid.UUID(int=rng.getrandbits(128))),
                user_id=user_id,
                movie_id=chosen_movie.movie_id,
                event_type=EventType.VIEW_PAUSED,
                timestamp=cursor_time,
                device_type=chosen_device,
                session_id=sid,
                progress_seconds=progress,
            )
        )

        # Resume after a pause, advancing playback position slightly so progress strictly increases
        pause_duration = rng.randint(10, 420)
        resume_step = rng.randint(1, 15)
        progress = min(duration - 30, progress + resume_step)
        cursor_time += timedelta(seconds=pause_duration + resume_step)
        events.append(
            MovieEventIn(
                event_id=str(uuid.UUID(int=rng.getrandbits(128))),
                user_id=user_id,
                movie_id=chosen_movie.movie_id,
                event_type=EventType.VIEW_RESUMED,
                timestamp=cursor_time,
                device_type=chosen_device,
                session_id=sid,
                progress_seconds=progress,
            )
        )

    # ~68% completion rate -> realistic view conversion metric
    if rng.random() < 0.68:
        finish_floor = max(progress + 60, int(duration * 0.72))
        finish_ceil = duration
        finish_progress = (
            rng.randint(finish_floor, finish_ceil)
            if finish_floor < finish_ceil
            else finish_ceil
        )
        watch_remaining = max(10, finish_progress - progress)
        progress = finish_progress
        cursor_time += timedelta(seconds=watch_remaining)
        events.append(
            MovieEventIn(
                event_id=str(uuid.UUID(int=rng.getrandbits(128))),
                user_id=user_id,
                movie_id=chosen_movie.movie_id,
                event_type=EventType.VIEW_FINISHED,
                timestamp=cursor_time,
                device_type=chosen_device,
                session_id=sid,
                progress_seconds=progress,
            )
        )

        # ~38% of finished views result in a LIKED event
        if rng.random() < 0.38:
            cursor_time += timedelta(seconds=rng.randint(3, 45))
            events.append(
                MovieEventIn(
                    event_id=str(uuid.UUID(int=rng.getrandbits(128))),
                    user_id=user_id,
                    movie_id=chosen_movie.movie_id,
                    event_type=EventType.LIKED,
                    timestamp=cursor_time,
                    device_type=chosen_device,
                    session_id=sid,
                    progress_seconds=progress,
                )
            )

    return events


def generate_cohort_history(
    days: int = 14,
    users_per_day: int = 30,
    end_date: Optional[date] = None,
    seed: Optional[int] = 42,
) -> list[MovieEventIn]:
    """Generate multi-day realistic history with distinct first-seen user cohorts.

    Each day in [end_date - (days - 1), end_date] acquires `users_per_day` new users
    who watch on Day 0 and return on subsequent days following a realistic retention
    decay curve, giving non-zero D1/D7 retention and a full Retention Cohort Heatmap.
    """
    rng = random.Random(seed)
    target_end = end_date or datetime.now(timezone.utc).date()
    start_day = target_end - timedelta(days=days - 1)
    now_utc = datetime.now(timezone.utc)

    all_events: list[MovieEventIn] = []

    for cohort_idx in range(days):
        cohort_date = start_day + timedelta(days=cohort_idx)
        cohort_tag = cohort_date.strftime("%Y%m%d")
        # Slight per-cohort quality factor (+/- 6%) for natural variation in heatmap rows
        cohort_modifier = rng.uniform(0.92, 1.08)

        cohort_users = [
            (f"user_{cohort_tag}_{u:03d}", _pick_device(rng))
            for u in range(1, users_per_day + 1)
        ]

        max_offset = (target_end - cohort_date).days
        for user_id, preferred_device in cohort_users:
            # User personal stickiness multiplier
            user_affinity = rng.uniform(0.75, 1.25)

            for offset in range(max_offset + 1):
                activity_date = cohort_date + timedelta(days=offset)
                if offset == 0:
                    active = True
                else:
                    base_prob = DEFAULT_RETENTION_CURVE.get(offset, 0.19)
                    prob = min(0.95, max(0.05, base_prob * cohort_modifier * user_affinity))
                    active = rng.random() < prob

                if not active:
                    continue

                sessions_today = 1 if rng.random() < 0.78 else 2
                for s_idx in range(sessions_today):
                    # Keep session times safely inside activity_date (and not in future for today)
                    hour_low = 8 if s_idx == 0 else 15
                    hour_high = 14 if s_idx == 0 else 20
                    session_dt = datetime.combine(
                        activity_date,
                        time(
                            hour=rng.randint(hour_low, hour_high),
                            minute=rng.randint(0, 59),
                            second=rng.randint(0, 59),
                        ),
                        tzinfo=timezone.utc,
                    )
                    if activity_date == now_utc.date() and session_dt > now_utc - timedelta(hours=3):
                        # Clamp today's sessions so VIEW_FINISHED doesn't cross into tomorrow
                        max_start = max(
                            datetime.combine(activity_date, time(0, 5, 0), tzinfo=timezone.utc),
                            now_utc - timedelta(hours=3, minutes=rng.randint(5, 60)),
                        )
                        session_dt = max_start

                    device = preferred_device if rng.random() < 0.85 else _pick_device(rng)
                    session_events = generate_viewing_session(
                        user_id=user_id,
                        start_time=session_dt,
                        rng=rng,
                        device_type=device,
                    )
                    # Guarantee every event remains on activity_date (so cohort day_offset is exact)
                    day_end = datetime.combine(
                        activity_date, time(23, 59, 50), tzinfo=timezone.utc
                    )
                    if session_events[-1].timestamp > day_end:
                        shift = session_events[-1].timestamp - day_end
                        session_events = [
                            ev.model_copy(update={"timestamp": ev.timestamp - shift})
                            for ev in session_events
                        ]

                    all_events.extend(session_events)

    all_events.sort(key=lambda e: e.timestamp)
    return all_events


class LiveEventGenerator:
    """Continuous background generator emitting realistic ongoing sessions."""

    def __init__(self, producer: KafkaEventProducer) -> None:
        self._producer = producer
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event = asyncio.Event()
        self.events_per_second: float = 2.0
        self.total_emitted: int = 0
        self._rng = random.Random()

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self, events_per_second: float = 2.0) -> bool:
        if self.is_running:
            return False
        self.events_per_second = events_per_second
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop())
        logger.info("Started live event generator at %.2f events/s", events_per_second)
        return True

    async def stop(self) -> bool:
        if not self.is_running:
            return False
        self._stop_event.set()
        assert self._task is not None
        try:
            await asyncio.wait_for(self._task, timeout=5.0)
        except asyncio.TimeoutError:
            self._task.cancel()
        self._task = None
        logger.info("Stopped live event generator (total_emitted=%d)", self.total_emitted)
        return True

    async def _run_loop(self) -> None:
        user_pool = [f"user_live_{idx:03d}" for idx in range(1, 61)]
        while not self._stop_event.is_set():
            try:
                user_id = self._rng.choice(user_pool)
                now = datetime.now(timezone.utc)
                session_events = generate_viewing_session(
                    user_id=user_id,
                    start_time=now - timedelta(minutes=self._rng.randint(5, 180)),
                    rng=self._rng,
                )
                # Shift end of session near current UTC timestamp
                shift = now - session_events[-1].timestamp
                adjusted = [
                    ev.model_copy(update={"timestamp": ev.timestamp + shift})
                    for ev in session_events
                ]
                for ev in adjusted:
                    if self._stop_event.is_set():
                        break
                    await asyncio.to_thread(self._producer.publish_event, ev)
                    self.total_emitted += 1
                    await asyncio.sleep(1.0 / max(0.1, self.events_per_second))
            except Exception as exc:
                logger.error("Live generator iteration failed: %s", exc)
                await asyncio.sleep(1.0)
