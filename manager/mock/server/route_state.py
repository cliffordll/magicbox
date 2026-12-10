"""SQLite-backed route state used only by the Mock Agent Runtime."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path


class RouteStateError(Exception):
    """Base error for the Mock route state contract."""


class RouteStateUnavailableError(RouteStateError):
    """The external Mock state store could not be read safely."""


class RouteStateMissingError(RouteStateError):
    """A replacement attempted to recover a Route without committed state."""


class BindingEpochError(RouteStateError):
    def __init__(self, code: str, current_epoch: int | None) -> None:
        super().__init__(code)
        self.code = code
        self.current_epoch = current_epoch


class RequestConflictError(RouteStateError):
    """A request ID was reused with a different payload."""


@dataclass(frozen=True)
class RecoverySnapshot:
    route_id: str
    binding_epoch: int
    state_version: int
    message_count: int


@dataclass(frozen=True)
class CommittedReply:
    response: str
    state_version: int
    replayed: bool


class RouteStateStore:
    """Small transactional store that models an external Agent state service.

    The file must live outside a Runtime-specific directory so replacement
    processes can recover the same Route. It is a development contract stub,
    not a production state backend.
    """

    SCHEMA_VERSION = 1

    def __init__(self, path: Path) -> None:
        self.path = path

    def recover(self, route_id: str, binding_epoch: int) -> RecoverySnapshot:
        try:
            with self._connect() as connection:
                connection.execute("BEGIN IMMEDIATE")
                row = connection.execute(
                    """
                    SELECT binding_epoch, state_version, messages_json
                    FROM route_state
                    WHERE route_id = ?
                    """,
                    (route_id,),
                ).fetchone()
                if row is None:
                    if binding_epoch != 1:
                        raise RouteStateMissingError(route_id)
                    messages: list[dict[str, str]] = []
                    connection.execute(
                        """
                        INSERT INTO route_state(
                            route_id, binding_epoch, state_version, messages_json
                        ) VALUES (?, ?, 0, ?)
                        """,
                        (route_id, binding_epoch, json.dumps(messages)),
                    )
                    return RecoverySnapshot(route_id, binding_epoch, 0, 0)

                current_epoch = int(row["binding_epoch"])
                messages = self._load_messages(row["messages_json"])
                if binding_epoch < current_epoch:
                    raise BindingEpochError("stale_binding_epoch", current_epoch)
                if binding_epoch > current_epoch + 1:
                    raise BindingEpochError("binding_epoch_gap", current_epoch)
                if binding_epoch == current_epoch + 1:
                    connection.execute(
                        "UPDATE route_state SET binding_epoch = ? WHERE route_id = ?",
                        (binding_epoch, route_id),
                    )
                    current_epoch = binding_epoch
                return RecoverySnapshot(
                    route_id,
                    current_epoch,
                    int(row["state_version"]),
                    len(messages),
                )
        except RouteStateError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError) as exc:
            raise RouteStateUnavailableError(str(exc)) from exc

    def commit_message(
        self,
        route_id: str,
        binding_epoch: int,
        request_id: str,
        message: str,
        response_factory: Callable[[int], str],
    ) -> CommittedReply:
        try:
            with self._connect() as connection:
                connection.execute("BEGIN IMMEDIATE")
                route = connection.execute(
                    """
                    SELECT binding_epoch, state_version, messages_json
                    FROM route_state
                    WHERE route_id = ?
                    """,
                    (route_id,),
                ).fetchone()
                if route is None:
                    raise RouteStateMissingError(route_id)
                current_epoch = int(route["binding_epoch"])
                if binding_epoch != current_epoch:
                    code = (
                        "stale_binding_epoch"
                        if binding_epoch < current_epoch
                        else "route_not_recovered"
                    )
                    raise BindingEpochError(code, current_epoch)

                committed = connection.execute(
                    """
                    SELECT message, response, state_version
                    FROM request_result
                    WHERE route_id = ? AND request_id = ?
                    """,
                    (route_id, request_id),
                ).fetchone()
                if committed is not None:
                    if committed["message"] != message:
                        raise RequestConflictError(request_id)
                    return CommittedReply(
                        str(committed["response"]),
                        int(committed["state_version"]),
                        True,
                    )

                messages = self._load_messages(route["messages_json"])
                state_version = int(route["state_version"]) + 1
                response = response_factory(len(messages) + 1)
                messages.append(
                    {
                        "request_id": request_id,
                        "message": message,
                        "response": response,
                    }
                )
                connection.execute(
                    """
                    UPDATE route_state
                    SET state_version = ?, messages_json = ?
                    WHERE route_id = ? AND binding_epoch = ?
                    """,
                    (
                        state_version,
                        json.dumps(messages, ensure_ascii=False),
                        route_id,
                        binding_epoch,
                    ),
                )
                connection.execute(
                    """
                    INSERT INTO request_result(
                        route_id, request_id, binding_epoch, message, response, state_version
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        route_id,
                        request_id,
                        binding_epoch,
                        message,
                        response,
                        state_version,
                    ),
                )
                return CommittedReply(response, state_version, False)
        except RouteStateError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError) as exc:
            raise RouteStateUnavailableError(str(exc)) from exc

    def _connect(self) -> sqlite3.Connection:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(self.path, timeout=5)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA busy_timeout = 5000")
            version = int(connection.execute("PRAGMA user_version").fetchone()[0])
            if version not in {0, self.SCHEMA_VERSION}:
                connection.close()
                raise RouteStateUnavailableError(f"unsupported Mock route state schema: {version}")
            if version == 0:
                self._initialize(connection)
            return connection
        except RouteStateError:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise RouteStateUnavailableError(str(exc)) from exc

    def _initialize(self, connection: sqlite3.Connection) -> None:
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS route_state (
                route_id TEXT PRIMARY KEY,
                binding_epoch INTEGER NOT NULL,
                state_version INTEGER NOT NULL,
                messages_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS request_result (
                route_id TEXT NOT NULL,
                request_id TEXT NOT NULL,
                binding_epoch INTEGER NOT NULL,
                message TEXT NOT NULL,
                response TEXT NOT NULL,
                state_version INTEGER NOT NULL,
                PRIMARY KEY(route_id, request_id),
                FOREIGN KEY(route_id) REFERENCES route_state(route_id)
            );
            PRAGMA user_version = 1;
            """
        )
        connection.commit()

    @staticmethod
    def _load_messages(value: object) -> list[dict[str, str]]:
        parsed = json.loads(str(value))
        if not isinstance(parsed, list) or any(not isinstance(item, dict) for item in parsed):
            raise RouteStateUnavailableError("invalid Mock route state payload")
        return parsed
