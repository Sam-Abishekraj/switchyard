import hashlib
import sqlite3
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from switchyard.config import Settings


def current_period(now: datetime | None = None) -> str:
    moment = now or datetime.now(UTC)
    return moment.strftime("%Y-%m")


@dataclass(frozen=True)
class Team:
    id: int
    name: str
    token_budget: int
    cost_budget_usd: float
    rate_limit_rps: float
    rate_limit_burst: int


@dataclass(frozen=True)
class ApiKey:
    id: int
    team_id: int
    name: str
    prefix: str
    rate_limit_rps: float
    rate_limit_burst: int


@dataclass(frozen=True)
class Principal:
    team: Team
    key: ApiKey


@dataclass(frozen=True)
class UsageMonth:
    prompt_tokens: int
    completion_tokens: int
    cost_usd: float
    reserved_tokens: int
    reserved_cost_usd: float


@dataclass(frozen=True)
class Reservation:
    team_id: int
    period: str
    tokens: int
    cost: float


_SCHEMA = """
CREATE TABLE IF NOT EXISTS teams (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    token_budget INTEGER NOT NULL,
    cost_budget_usd REAL NOT NULL,
    rate_limit_rps REAL NOT NULL,
    rate_limit_burst INTEGER NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS api_keys (
    id INTEGER PRIMARY KEY,
    team_id INTEGER NOT NULL REFERENCES teams(id),
    name TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    key_prefix TEXT NOT NULL,
    rate_limit_rps REAL NOT NULL,
    rate_limit_burst INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    revoked_at TEXT
);

CREATE TABLE IF NOT EXISTS usage_monthly (
    team_id INTEGER NOT NULL REFERENCES teams(id),
    period TEXT NOT NULL,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    cost_usd REAL NOT NULL DEFAULT 0,
    reserved_tokens INTEGER NOT NULL DEFAULT 0,
    reserved_cost_usd REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (team_id, period)
);
"""


def hash_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode()).hexdigest()


class Database:
    """SQLite store for teams, keys, and monthly usage.

    One process, one writer. A lock serializes statements so concurrent requests
    cannot both pass a budget check for the last tokens.
    """

    def __init__(self, path: str) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA foreign_keys=ON")
            self.conn.execute("PRAGMA busy_timeout=2000")
            self.conn.executescript(_SCHEMA)
            self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def bootstrap(self, settings: Settings) -> None:
        name = settings.bootstrap_team_name.strip()
        raw_key = settings.bootstrap_api_key.strip()
        if not name or not raw_key:
            return
        with self._lock:
            existing = self.conn.execute("SELECT id FROM teams WHERE name = ?", (name,)).fetchone()
            if existing is not None:
                return
            team_id = self._insert_team(
                name,
                settings.bootstrap_token_budget,
                settings.bootstrap_cost_budget_usd,
                settings.bootstrap_team_rps,
                settings.bootstrap_team_burst,
            )
            self._insert_key(
                team_id,
                "bootstrap",
                raw_key,
                settings.bootstrap_key_rps,
                settings.bootstrap_key_burst,
            )
            self.conn.commit()

    def create_team(
        self,
        name: str,
        token_budget: int,
        cost_budget_usd: float,
        rate_limit_rps: float,
        rate_limit_burst: int,
    ) -> Team:
        with self._lock:
            try:
                team_id = self._insert_team(
                    name, token_budget, cost_budget_usd, rate_limit_rps, rate_limit_burst
                )
                self.conn.commit()
            except sqlite3.IntegrityError:
                self.conn.rollback()
                raise
            row = self.conn.execute("SELECT * FROM teams WHERE id = ?", (team_id,)).fetchone()
        return _team(row)

    def list_teams(self) -> list[Team]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM teams ORDER BY id").fetchall()
        return [_team(row) for row in rows]

    def get_team(self, team_id: int) -> Team | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM teams WHERE id = ?", (team_id,)).fetchone()
        return _team(row) if row else None

    def update_team(
        self,
        team_id: int,
        *,
        token_budget: int | None,
        cost_budget_usd: float | None,
        rate_limit_rps: float | None,
        rate_limit_burst: int | None,
    ) -> Team | None:
        current = self.get_team(team_id)
        if current is None:
            return None
        updated = Team(
            id=current.id,
            name=current.name,
            token_budget=current.token_budget if token_budget is None else token_budget,
            cost_budget_usd=current.cost_budget_usd if cost_budget_usd is None else cost_budget_usd,
            rate_limit_rps=current.rate_limit_rps if rate_limit_rps is None else rate_limit_rps,
            rate_limit_burst=current.rate_limit_burst
            if rate_limit_burst is None
            else rate_limit_burst,
        )
        with self._lock:
            self.conn.execute(
                """
                UPDATE teams
                SET token_budget = ?, cost_budget_usd = ?, rate_limit_rps = ?, rate_limit_burst = ?
                WHERE id = ?
                """,
                (
                    updated.token_budget,
                    updated.cost_budget_usd,
                    updated.rate_limit_rps,
                    updated.rate_limit_burst,
                    team_id,
                ),
            )
            self.conn.commit()
        return updated

    def create_key(
        self,
        team_id: int,
        name: str,
        raw_key: str,
        rate_limit_rps: float,
        rate_limit_burst: int,
    ) -> ApiKey | None:
        with self._lock:
            team = self.conn.execute("SELECT id FROM teams WHERE id = ?", (team_id,)).fetchone()
            if team is None:
                return None
            key_id = self._insert_key(team_id, name, raw_key, rate_limit_rps, rate_limit_burst)
            self.conn.commit()
            row = self.conn.execute("SELECT * FROM api_keys WHERE id = ?", (key_id,)).fetchone()
        return _key(row)

    def list_keys(self, team_id: int) -> list[ApiKey]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT * FROM api_keys
                WHERE team_id = ? AND revoked_at IS NULL
                ORDER BY id
                """,
                (team_id,),
            ).fetchall()
        return [_key(row) for row in rows]

    def revoke_key(self, team_id: int, key_id: int) -> bool:
        with self._lock:
            cur = self.conn.execute(
                """
                UPDATE api_keys
                SET revoked_at = ?
                WHERE id = ? AND team_id = ? AND revoked_at IS NULL
                """,
                (datetime.now(UTC).isoformat(), key_id, team_id),
            )
            self.conn.commit()
        return cur.rowcount == 1

    def authenticate(self, raw_key: str) -> Principal | None:
        digest = hash_key(raw_key)
        with self._lock:
            row = self.conn.execute(
                """
                SELECT
                    teams.id AS team_id,
                    teams.name AS team_name,
                    teams.token_budget AS token_budget,
                    teams.cost_budget_usd AS cost_budget_usd,
                    teams.rate_limit_rps AS team_rps,
                    teams.rate_limit_burst AS team_burst,
                    api_keys.id AS key_id,
                    api_keys.name AS key_name,
                    api_keys.key_prefix AS key_prefix,
                    api_keys.rate_limit_rps AS key_rps,
                    api_keys.rate_limit_burst AS key_burst
                FROM api_keys
                JOIN teams ON teams.id = api_keys.team_id
                WHERE api_keys.key_hash = ? AND api_keys.revoked_at IS NULL
                """,
                (digest,),
            ).fetchone()
        if row is None:
            return None
        team = Team(
            id=row["team_id"],
            name=row["team_name"],
            token_budget=row["token_budget"],
            cost_budget_usd=row["cost_budget_usd"],
            rate_limit_rps=row["team_rps"],
            rate_limit_burst=row["team_burst"],
        )
        key = ApiKey(
            id=row["key_id"],
            team_id=row["team_id"],
            name=row["key_name"],
            prefix=row["key_prefix"],
            rate_limit_rps=row["key_rps"],
            rate_limit_burst=row["key_burst"],
        )
        return Principal(team=team, key=key)

    def get_usage(self, team_id: int, period: str | None = None) -> UsageMonth:
        month = period or current_period()
        with self._lock:
            self._ensure_usage(team_id, month)
            row = self.conn.execute(
                "SELECT * FROM usage_monthly WHERE team_id = ? AND period = ?",
                (team_id, month),
            ).fetchone()
            self.conn.commit()
        return _usage(row)

    def reserve(
        self, team_id: int, tokens: int, cost: float, period: str | None = None
    ) -> Reservation | None:
        """Hold tokens and cost against this month's budget.

        The UPDATE matches only when used + reserved + this request still fits.
        Two concurrent requests cannot both take the last of the budget.
        """
        month = period or current_period()
        with self._lock:
            self._ensure_usage(team_id, month)
            team = self.conn.execute(
                "SELECT token_budget, cost_budget_usd FROM teams WHERE id = ?",
                (team_id,),
            ).fetchone()
            if team is None:
                return None
            cur = self.conn.execute(
                """
                UPDATE usage_monthly
                SET reserved_tokens = reserved_tokens + ?,
                    reserved_cost_usd = reserved_cost_usd + ?
                WHERE team_id = ? AND period = ?
                  AND prompt_tokens + completion_tokens + reserved_tokens + ? <= ?
                  AND cost_usd + reserved_cost_usd + ? <= ?
                """,
                (
                    tokens,
                    cost,
                    team_id,
                    month,
                    tokens,
                    team["token_budget"],
                    cost,
                    team["cost_budget_usd"],
                ),
            )
            self.conn.commit()
            if cur.rowcount != 1:
                return None
        return Reservation(team_id=team_id, period=month, tokens=tokens, cost=cost)

    def commit_usage(
        self, reservation: Reservation, prompt_tokens: int, completion_tokens: int, cost: float
    ) -> None:
        with self._lock:
            self.conn.execute(
                """
                UPDATE usage_monthly
                SET prompt_tokens = prompt_tokens + ?,
                    completion_tokens = completion_tokens + ?,
                    cost_usd = cost_usd + ?,
                    reserved_tokens = MAX(0, reserved_tokens - ?),
                    reserved_cost_usd = MAX(0, reserved_cost_usd - ?)
                WHERE team_id = ? AND period = ?
                """,
                (
                    prompt_tokens,
                    completion_tokens,
                    cost,
                    reservation.tokens,
                    reservation.cost,
                    reservation.team_id,
                    reservation.period,
                ),
            )
            self.conn.commit()

    def release(self, reservation: Reservation) -> None:
        with self._lock:
            self.conn.execute(
                """
                UPDATE usage_monthly
                SET reserved_tokens = MAX(0, reserved_tokens - ?),
                    reserved_cost_usd = MAX(0, reserved_cost_usd - ?)
                WHERE team_id = ? AND period = ?
                """,
                (reservation.tokens, reservation.cost, reservation.team_id, reservation.period),
            )
            self.conn.commit()

    def _insert_team(
        self,
        name: str,
        token_budget: int,
        cost_budget_usd: float,
        rate_limit_rps: float,
        rate_limit_burst: int,
    ) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO teams (
                name, token_budget, cost_budget_usd, rate_limit_rps, rate_limit_burst, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                name,
                token_budget,
                cost_budget_usd,
                rate_limit_rps,
                rate_limit_burst,
                datetime.now(UTC).isoformat(),
            ),
        )
        return int(cur.lastrowid)

    def _insert_key(
        self,
        team_id: int,
        name: str,
        raw_key: str,
        rate_limit_rps: float,
        rate_limit_burst: int,
    ) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO api_keys (
                team_id, name, key_hash, key_prefix, rate_limit_rps, rate_limit_burst, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                team_id,
                name,
                hash_key(raw_key),
                raw_key[:12],
                rate_limit_rps,
                rate_limit_burst,
                datetime.now(UTC).isoformat(),
            ),
        )
        return int(cur.lastrowid)

    def _ensure_usage(self, team_id: int, period: str) -> None:
        self.conn.execute(
            "INSERT OR IGNORE INTO usage_monthly (team_id, period) VALUES (?, ?)",
            (team_id, period),
        )


def _team(row: sqlite3.Row) -> Team:
    return Team(
        id=row["id"],
        name=row["name"],
        token_budget=row["token_budget"],
        cost_budget_usd=row["cost_budget_usd"],
        rate_limit_rps=row["rate_limit_rps"],
        rate_limit_burst=row["rate_limit_burst"],
    )


def _key(row: sqlite3.Row) -> ApiKey:
    return ApiKey(
        id=row["id"],
        team_id=row["team_id"],
        name=row["name"],
        prefix=row["key_prefix"],
        rate_limit_rps=row["rate_limit_rps"],
        rate_limit_burst=row["rate_limit_burst"],
    )


def _usage(row: sqlite3.Row) -> UsageMonth:
    return UsageMonth(
        prompt_tokens=row["prompt_tokens"],
        completion_tokens=row["completion_tokens"],
        cost_usd=row["cost_usd"],
        reserved_tokens=row["reserved_tokens"],
        reserved_cost_usd=row["reserved_cost_usd"],
    )
