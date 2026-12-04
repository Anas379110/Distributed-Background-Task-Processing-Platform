"""Task engine: priority queue, worker threads, retry with exponential backoff, dead-letter queue.

State is kept in memory and mirrored to SQLite so finished and dead tasks survive a restart.
"""
import heapq
import itertools
import json
import random
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

PRIORITIES = {"high": 0, "normal": 1, "low": 2}


def _echo(payload: dict) -> dict:
    return {"echo": payload}


def _sleep(payload: dict) -> dict:
    time.sleep(min(float(payload.get("seconds", 0.01)), 5.0))
    return {"slept": payload.get("seconds", 0.01)}


def _flaky(payload: dict) -> dict:
    """Fails with the given probability; used to exercise retries."""
    if random.random() < float(payload.get("fail_rate", 0.5)):
        raise RuntimeError("flaky task failed")
    return {"ok": True}


def _fail(payload: dict) -> dict:
    raise RuntimeError(payload.get("message", "task always fails"))


def _sum(payload: dict) -> dict:
    return {"sum": sum(payload.get("numbers", []))}


HANDLERS: Dict[str, Callable[[dict], dict]] = {
    "echo": _echo, "sleep": _sleep, "flaky": _flaky, "fail": _fail, "sum": _sum,
}


@dataclass
class Task:
    id: str
    type: str
    payload: dict
    priority: str = "normal"
    max_retries: int = 3
    status: str = "queued"  # queued | running | done | retrying | dead
    attempts: int = 0
    result: Optional[dict] = None
    error: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id, "type": self.type, "payload": self.payload, "priority": self.priority,
            "max_retries": self.max_retries, "status": self.status, "attempts": self.attempts,
            "result": self.result, "error": self.error,
            "created_at": self.created_at, "finished_at": self.finished_at,
        }


class Engine:
    def __init__(self, workers: int = 4, backoff_base: float = 0.05, db_path: str = ":memory:"):
        self.backoff_base = backoff_base
        self._tasks: Dict[str, Task] = {}
        self._heap: List[tuple] = []
        self._counter = itertools.count()
        self._cv = threading.Condition()
        self._stop = False
        self._threads: List[threading.Thread] = []
        self._workers = workers
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        self._db_lock = threading.Lock()
        self._db.execute("CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, body TEXT)")
        self._load()

    def _load(self):
        with self._db_lock:
            rows = self._db.execute("SELECT body FROM tasks").fetchall()
        for (body,) in rows:
            d = json.loads(body)
            t = Task(**d)
            if t.status in ("queued", "running", "retrying"):
                t.status = "queued"
                self._push(t)
            self._tasks[t.id] = t

    def _persist(self, t: Task):
        with self._db_lock:
            self._db.execute("INSERT OR REPLACE INTO tasks VALUES (?, ?)", (t.id, json.dumps(t.to_dict())))
            self._db.commit()

    def _push(self, t: Task, delay: float = 0.0):
        ready = time.time() + delay
        heapq.heappush(self._heap, (ready, PRIORITIES[t.priority], next(self._counter), t.id))

    def start(self):
        for i in range(self._workers):
            th = threading.Thread(target=self._run, name=f"worker-{i}", daemon=True)
            th.start()
            self._threads.append(th)

    def stop(self):
        with self._cv:
            self._stop = True
            self._cv.notify_all()
        for th in self._threads:
            th.join(timeout=2)

    def submit(self, type_: str, payload: dict, priority: str = "normal", max_retries: int = 3) -> Task:
        if type_ not in HANDLERS:
            raise ValueError(f"unknown task type: {type_}")
        if priority not in PRIORITIES:
            raise ValueError(f"unknown priority: {priority}")
        t = Task(id=uuid.uuid4().hex[:12], type=type_, payload=payload, priority=priority, max_retries=max_retries)
        with self._cv:
            self._tasks[t.id] = t
            self._push(t)
            self._cv.notify()
        self._persist(t)
        return t

    def _next(self) -> Optional[Task]:
        """Pop the highest-priority task whose ready time has passed."""
        with self._cv:
            while not self._stop:
                if not self._heap:
                    self._cv.wait(timeout=0.5)
                    continue
                now = time.time()
                # choose best (priority, order) among ready entries
                ready = [e for e in self._heap if e[0] <= now]
                if not ready:
                    self._cv.wait(timeout=max(0.01, min(e[0] for e in self._heap) - now))
                    continue
                best = min(ready, key=lambda e: (e[1], e[2]))
                self._heap.remove(best)
                heapq.heapify(self._heap)
                t = self._tasks[best[3]]
                t.status = "running"
                return t
        return None

    def _run(self):
        while True:
            t = self._next()
            if t is None:
                return
            t.attempts += 1
            try:
                t.result = HANDLERS[t.type](t.payload)
                t.status, t.error, t.finished_at = "done", None, time.time()
            except Exception as exc:  # noqa: BLE001
                t.error = str(exc)
                if t.attempts > t.max_retries:
                    t.status, t.finished_at = "dead", time.time()
                else:
                    t.status = "retrying"
                    with self._cv:
                        self._push(t, delay=self.backoff_base * (2 ** (t.attempts - 1)))
                        self._cv.notify()
            self._persist(t)

    def get(self, id_: str) -> Optional[Task]:
        return self._tasks.get(id_)

    def list(self, status: Optional[str] = None, limit: int = 100) -> List[Task]:
        items = sorted(self._tasks.values(), key=lambda x: x.created_at, reverse=True)
        if status:
            items = [t for t in items if t.status == status]
        return items[:limit]

    def requeue_dead(self, id_: str) -> Optional[Task]:
        t = self._tasks.get(id_)
        if t is None or t.status != "dead":
            return None
        with self._cv:
            t.status, t.attempts, t.error, t.finished_at = "queued", 0, None, None
            self._push(t)
            self._cv.notify()
        self._persist(t)
        return t

    def stats(self) -> dict:
        counts = {s: 0 for s in ("queued", "running", "retrying", "done", "dead")}
        for t in list(self._tasks.values()):
            counts[t.status] = counts.get(t.status, 0) + 1
        return {"total": len(self._tasks), "workers": self._workers, **counts}
