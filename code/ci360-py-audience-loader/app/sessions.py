import secrets
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock, RLock
from time import monotonic

from app.models import Audience, Schema

SESSION_TTL = 2 * 60 * 60


@dataclass
class Session:
    directory: Path
    last_used: float = field(default_factory=monotonic)
    lock: Lock = field(default_factory=Lock)
    tenant_key: str | None = None
    upload_path: Path | None = None
    upload_id: str | None = None
    filename: str | None = None
    schema: Schema | None = None
    audience: Audience | None = None
    submission_attempted: bool = False
    status_refs: set[tuple[str, str]] = field(default_factory=set)

    def clear_upload(self) -> None:
        if self.upload_path is not None:
            self.upload_path.unlink(missing_ok=True)
        self.upload_path = None
        self.upload_id = None
        self.filename = None
        self.clear_schema()
        self.submission_attempted = False

    def clear_schema(self) -> None:
        self.schema = None
        self.audience = None


class SessionStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        self._sessions: dict[str, Session] = {}
        self.lock = RLock()

    def create(self) -> tuple[str, Session]:
        with self.lock:
            token = secrets.token_urlsafe(32)
            directory = self.root / secrets.token_hex(16)
            directory.mkdir(mode=0o700)
            session = Session(directory=directory)
            self._sessions[token] = session
            return token, session

    def get(self, token: str | None) -> Session | None:
        with self.lock:
            session = self._sessions.get(token) if token else None
            if session is None or monotonic() - session.last_used > SESSION_TTL:
                return None
            session.last_used = monotonic()
            return session

    def prune(self) -> None:
        with self.lock:
            for token, session in list(self._sessions.items()):
                if monotonic() - session.last_used <= SESSION_TTL:
                    continue
                if not session.lock.acquire(blocking=False):
                    continue
                try:
                    shutil.rmtree(session.directory)
                    del self._sessions[token]
                finally:
                    session.lock.release()
