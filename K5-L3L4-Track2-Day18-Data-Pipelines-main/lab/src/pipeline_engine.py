"""Zero-Key Local Data Pipeline Engine for LAB 18 (Day 18: Data Pipelines).

Provides deterministic, dependency-free local equivalents of:
- PostgreSQL OLTP with WAL (`wal_level=logical`), Publication filter, and Replication Slot tracking
- Partitioned Kafka Broker (deterministic MD5 key partitioning + consumer group offset tracking)
- Idempotent Merge (Upsert) Sink vs. Append Sink with canonical SHA-256 checksum verification
- Local Schema Registry store for compatibility checks

Runs on Python 3.9+ stdlib only (sqlite3, json, hashlib) — zero paid API keys, zero Docker required.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional, Tuple


class SimulatedCrashError(RuntimeError):
    """Raised to simulate a mid-batch consumer crash before Kafka offset commit."""


@dataclass
class KafkaMessage:
    topic: str
    partition: int
    offset: int
    key: str
    value: Optional[Dict[str, Any]]
    headers: Dict[str, str] = field(default_factory=dict)


class SourceDatabase:
    """SQLite-backed OLTP simulator with WAL, Publication, and Replication Slots."""

    PUBLICATION_TABLES = {"cod_shipments", "outbox_events", "debezium_heartbeat"}

    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:", isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self._in_tx = False
        self._wal_floor_lsn = 0
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE cod_shipments (
                shipment_id TEXT PRIMARY KEY,
                depot_id TEXT NOT NULL,
                cod_amount_vnd INTEGER NOT NULL,
                status TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );

            CREATE TABLE outbox_events (
                id TEXT PRIMARY KEY,
                aggregatetype TEXT NOT NULL,
                aggregateid TEXT NOT NULL,
                type TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL
            );

            CREATE TABLE debezium_heartbeat (
                id INTEGER PRIMARY KEY,
                updated_at_ms INTEGER NOT NULL
            );

            CREATE TABLE audit_noise (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                note TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL
            );

            CREATE TABLE wal_log (
                lsn INTEGER PRIMARY KEY AUTOINCREMENT,
                table_name TEXT NOT NULL,
                op TEXT NOT NULL,
                record_key TEXT NOT NULL,
                before_json TEXT,
                after_json TEXT,
                payload_bytes INTEGER NOT NULL,
                ts_ms INTEGER NOT NULL,
                in_publication INTEGER NOT NULL
            );

            CREATE TABLE replication_slots (
                slot_name TEXT PRIMARY KEY,
                active INTEGER NOT NULL,
                confirmed_flush_lsn INTEGER NOT NULL
            );
            """
        )

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Real ACID SQLite transaction context manager (commits or rolls back atomically)."""
        if self._in_tx:
            yield self.conn
            return
        self.conn.execute("BEGIN")
        self._in_tx = True
        try:
            yield self.conn
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        finally:
            self._in_tx = False

    def _append_wal(
        self,
        table_name: str,
        op: str,
        record_key: str,
        before: Optional[Dict[str, Any]],
        after: Optional[Dict[str, Any]],
        ts_ms: int,
        extra_bytes: int = 0,
    ) -> int:
        before_json = json.dumps(before, sort_keys=True) if before is not None else None
        after_json = json.dumps(after, sort_keys=True) if after is not None else None
        payload_bytes = (
            len(before_json.encode("utf-8")) if before_json else 0
        ) + (
            len(after_json.encode("utf-8")) if after_json else 0
        ) + 128 + extra_bytes
        in_pub = 1 if table_name in self.PUBLICATION_TABLES else 0
        cur = self.conn.execute(
            """
            INSERT INTO wal_log (table_name, op, record_key, before_json, after_json, payload_bytes, ts_ms, in_publication)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (table_name, op, record_key, before_json, after_json, payload_bytes, ts_ms, in_pub),
        )
        return int(cur.lastrowid)

    def insert_shipment(self, shipment: Dict[str, Any]) -> int:
        ts_ms = int(shipment.get("updated_at_ms", int(time.time() * 1000)))
        row = {
            "shipment_id": shipment["shipment_id"],
            "depot_id": shipment["depot_id"],
            "cod_amount_vnd": int(shipment["cod_amount_vnd"]),
            "status": shipment["status"],
            "updated_at_ms": ts_ms,
        }
        with self.transaction():
            self.conn.execute(
                """
                INSERT INTO cod_shipments (shipment_id, depot_id, cod_amount_vnd, status, updated_at_ms)
                VALUES (:shipment_id, :depot_id, :cod_amount_vnd, :status, :updated_at_ms)
                """,
                row,
            )
            return self._append_wal("cod_shipments", "c", row["shipment_id"], None, row, ts_ms)

    def update_shipment_status(self, shipment_id: str, new_status: str, updated_at_ms: int) -> int:
        with self.transaction():
            existing = self.conn.execute(
                "SELECT * FROM cod_shipments WHERE shipment_id = ?", (shipment_id,)
            ).fetchone()
            if existing is None:
                raise KeyError(f"Shipment {shipment_id} not found")
            before = dict(existing)
            after = dict(before)
            after["status"] = new_status
            after["updated_at_ms"] = int(updated_at_ms)
            self.conn.execute(
                "UPDATE cod_shipments SET status = ?, updated_at_ms = ? WHERE shipment_id = ?",
                (new_status, int(updated_at_ms), shipment_id),
            )
            return self._append_wal("cod_shipments", "u", shipment_id, before, after, int(updated_at_ms))

    def hard_delete_shipment(self, shipment_id: str, deleted_at_ms: int) -> int:
        with self.transaction():
            existing = self.conn.execute(
                "SELECT * FROM cod_shipments WHERE shipment_id = ?", (shipment_id,)
            ).fetchone()
            if existing is None:
                raise KeyError(f"Shipment {shipment_id} not found")
            before = dict(existing)
            self.conn.execute("DELETE FROM cod_shipments WHERE shipment_id = ?", (shipment_id,))
            return self._append_wal("cod_shipments", "d", shipment_id, before, None, int(deleted_at_ms))

    def insert_outbox_event(self, event: Dict[str, Any]) -> int:
        ts_ms = int(event.get("created_at_ms", int(time.time() * 1000)))
        payload_str = (
            event["payload"]
            if isinstance(event["payload"], str)
            else json.dumps(event["payload"], sort_keys=True)
        )
        row = {
            "id": event["id"],
            "aggregatetype": event["aggregatetype"],
            "aggregateid": event["aggregateid"],
            "type": event["type"],
            "payload": payload_str,
            "created_at_ms": ts_ms,
        }
        with self.transaction():
            self.conn.execute(
                """
                INSERT INTO outbox_events (id, aggregatetype, aggregateid, type, payload, created_at_ms)
                VALUES (:id, :aggregatetype, :aggregateid, :type, :payload, :created_at_ms)
                """,
                row,
            )
            return self._append_wal("outbox_events", "c", row["aggregateid"], None, row, ts_ms)

    def write_noise_events(self, count: int, bytes_each: int = 4096) -> None:
        """Simulate WAL growth from non-CDC tables (e.g., audit_noise) on the same Postgres cluster."""
        now_ms = int(time.time() * 1000)
        with self.transaction():
            for i in range(count):
                cur = self.conn.execute(
                    "INSERT INTO audit_noise (note, created_at_ms) VALUES (?, ?)",
                    (f"noise-{i}", now_ms + i),
                )
                self._append_wal(
                    "audit_noise",
                    "c",
                    str(cur.lastrowid),
                    None,
                    {"note": f"noise-{i}"},
                    now_ms + i,
                    extra_bytes=bytes_each,
                )

    def extract_nightly_batch(self, since_ts_ms: int = 0) -> List[Dict[str, Any]]:
        """Simulate nightly batch polling: SELECT * FROM cod_shipments WHERE updated_at_ms >= :watermark."""
        rows = self.conn.execute(
            "SELECT * FROM cod_shipments WHERE updated_at_ms >= ? ORDER BY shipment_id",
            (int(since_ts_ms),),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_all_orders(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM cod_shipments ORDER BY shipment_id").fetchall()
        return [dict(r) for r in rows]

    def get_all_outbox_events(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM outbox_events ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def current_wal_lsn(self) -> int:
        row = self.conn.execute("SELECT COALESCE(MAX(lsn), 0) AS max_lsn FROM wal_log").fetchone()
        return int(row["max_lsn"])

    def create_replication_slot(self, slot_name: str, start_lsn: int = 0) -> None:
        self.conn.execute(
            """
            INSERT OR REPLACE INTO replication_slots (slot_name, active, confirmed_flush_lsn)
            VALUES (?, 1, ?)
            """,
            (slot_name, int(start_lsn)),
        )

    def pause_connector(self, slot_name: str) -> None:
        """Stop connector without dropping slot (slot remains inactive and pins WAL!)."""
        self.conn.execute(
            "UPDATE replication_slots SET active = 0 WHERE slot_name = ?", (slot_name,)
        )

    def resume_connector(self, slot_name: str) -> None:
        self.conn.execute(
            "UPDATE replication_slots SET active = 1 WHERE slot_name = ?", (slot_name,)
        )

    def read_cdc_events(
        self,
        slot_name: str,
        include_tombstones: bool = True,
        advance_slot: bool = True,
    ) -> List[Dict[str, Any]]:
        """Read committed publication events from WAL as Debezium envelopes (+ optional tombstones)."""
        slot = self.conn.execute(
            "SELECT * FROM replication_slots WHERE slot_name = ?", (slot_name,)
        ).fetchone()
        if slot is None:
            raise KeyError(f"Replication slot '{slot_name}' does not exist")
        if not slot["active"]:
            return []

        last_lsn = int(slot["confirmed_flush_lsn"])
        rows = self.conn.execute(
            """
            SELECT * FROM wal_log
            WHERE lsn > ? AND in_publication = 1
            ORDER BY lsn ASC
            """,
            (last_lsn,),
        ).fetchall()

        events: List[Dict[str, Any]] = []
        max_seen_lsn = last_lsn
        for r in rows:
            max_seen_lsn = int(r["lsn"])
            if r["table_name"] == "debezium_heartbeat":
                continue
            envelope = {
                "key": r["record_key"],
                "value": {
                    "op": r["op"],
                    "lsn": int(r["lsn"]),
                    "ts_ms": int(r["ts_ms"]),
                    "before": json.loads(r["before_json"]) if r["before_json"] else None,
                    "after": json.loads(r["after_json"]) if r["after_json"] else None,
                    "source": {"db": "logix_ops", "table": r["table_name"]},
                },
            }
            events.append(envelope)
            if r["op"] == "d" and include_tombstones:
                events.append({"key": r["record_key"], "value": None})

        if advance_slot and max_seen_lsn > last_lsn:
            self.conn.execute(
                "UPDATE replication_slots SET confirmed_flush_lsn = ? WHERE slot_name = ?",
                (max_seen_lsn, slot_name),
            )
        return events

    def emit_heartbeat(self, slot_name: str) -> int:
        """Simulate Debezium heartbeat.action.query advancing confirmed_flush_lsn past non-CDC WAL."""
        now_ms = int(time.time() * 1000)
        with self.transaction():
            self.conn.execute(
                """
                INSERT INTO debezium_heartbeat (id, updated_at_ms) VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET updated_at_ms = excluded.updated_at_ms
                """,
                (now_ms,),
            )
            hb_lsn = self._append_wal(
                "debezium_heartbeat", "u", "1", None, {"id": 1, "updated_at_ms": now_ms}, now_ms
            )
        slot = self.conn.execute(
            "SELECT * FROM replication_slots WHERE slot_name = ?", (slot_name,)
        ).fetchone()
        if slot is not None and slot["active"]:
            self.conn.execute(
                "UPDATE replication_slots SET confirmed_flush_lsn = ? WHERE slot_name = ?",
                (hb_lsn, slot_name),
            )
        return hb_lsn

    def get_slot_lag_bytes(self, slot_name: str) -> int:
        slot = self.conn.execute(
            "SELECT * FROM replication_slots WHERE slot_name = ?", (slot_name,)
        ).fetchone()
        if slot is None:
            return 0
        row = self.conn.execute(
            "SELECT COALESCE(SUM(payload_bytes), 0) AS lag_bytes FROM wal_log WHERE lsn > ?",
            (int(slot["confirmed_flush_lsn"]),),
        ).fetchone()
        return int(row["lag_bytes"])

    def total_retained_wal_bytes(self) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(payload_bytes), 0) AS total_bytes FROM wal_log"
        ).fetchone()
        return int(row["total_bytes"])

    def drop_replication_slot(self, slot_name: str) -> None:
        self.conn.execute("DELETE FROM replication_slots WHERE slot_name = ?", (slot_name,))

    def reclaim_wal(self) -> int:
        """Reclaim WAL entries no longer pinned by any replication slot."""
        row = self.conn.execute(
            "SELECT MIN(confirmed_flush_lsn) AS min_lsn FROM replication_slots"
        ).fetchone()
        if row["min_lsn"] is None:
            cur = self.conn.execute("DELETE FROM wal_log")
            return cur.rowcount
        cur = self.conn.execute("DELETE FROM wal_log WHERE lsn <= ?", (int(row["min_lsn"]),))
        return cur.rowcount


class LocalKafkaBroker:
    """Deterministic partitioned Kafka broker simulator with consumer group offsets."""

    def __init__(self) -> None:
        self._topics: Dict[str, List[List[KafkaMessage]]] = {}
        self._offsets: Dict[Tuple[str, str, int], int] = {}

    def create_topic(self, topic: str, num_partitions: int = 6) -> None:
        if topic not in self._topics:
            self._topics[topic] = [[] for _ in range(num_partitions)]

    def partition_for_key(self, topic: str, key: str) -> int:
        if topic not in self._topics:
            self.create_topic(topic)
        num_partitions = len(self._topics[topic])
        digest = hashlib.md5(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % num_partitions

    def produce(
        self,
        topic: str,
        key: str,
        value: Optional[Dict[str, Any]],
        headers: Optional[Dict[str, str]] = None,
    ) -> KafkaMessage:
        if topic not in self._topics:
            self.create_topic(topic)
        part = self.partition_for_key(topic, key)
        log = self._topics[topic][part]
        msg = KafkaMessage(
            topic=topic,
            partition=part,
            offset=len(log),
            key=key,
            value=value,
            headers=dict(headers or {}),
        )
        log.append(msg)
        return msg

    def get_committed_offset(self, topic: str, group_id: str, partition: int) -> int:
        return self._offsets.get((group_id, topic, partition), 0)

    def commit_offset(self, topic: str, group_id: str, partition: int, next_offset: int) -> None:
        self._offsets[(group_id, topic, partition)] = int(next_offset)

    def poll_all_uncommitted(self, topic: str, group_id: str) -> List[KafkaMessage]:
        """Return uncommitted messages across partitions ordered deterministically by (partition, offset)."""
        if topic not in self._topics:
            return []
        result: List[KafkaMessage] = []
        for part_idx, log in enumerate(self._topics[topic]):
            start = self.get_committed_offset(topic, group_id, part_idx)
            result.extend(log[start:])
        return result

    def poll_ordered_by_lsn(self, topic: str, group_id: str) -> List[KafkaMessage]:
        """Return uncommitted messages ordered by partition offset (preserving per-key FIFO)."""
        msgs = self.poll_all_uncommitted(topic, group_id)

        def _sort_key(m: KafkaMessage) -> Tuple[int, int, int]:
            lsn = int(m.value["lsn"]) if isinstance(m.value, dict) and "lsn" in m.value else 10**9
            return (lsn, m.partition, m.offset)

        return sorted(msgs, key=_sort_key)

    def get_topic_messages(self, topic: str) -> List[KafkaMessage]:
        if topic not in self._topics:
            return []
        out: List[KafkaMessage] = []
        for log in self._topics[topic]:
            out.extend(log)
        return out


class CodSinkTable:
    """Analytical sink table supporting either Merge (Upsert) or Append semantics."""

    def __init__(self, mode: str = "merge") -> None:
        if mode not in {"merge", "append"}:
            raise ValueError("mode must be 'merge' or 'append'")
        self.mode = mode
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self._delete_lsn: Dict[str, int] = {}
        if mode == "merge":
            self.conn.execute(
                """
                CREATE TABLE cod_settlement (
                    shipment_id TEXT PRIMARY KEY,
                    depot_id TEXT NOT NULL,
                    cod_amount_vnd INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    last_lsn INTEGER NOT NULL
                )
                """
            )
        else:
            self.conn.execute(
                """
                CREATE TABLE cod_settlement (
                    row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    shipment_id TEXT NOT NULL,
                    depot_id TEXT NOT NULL,
                    cod_amount_vnd INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    last_lsn INTEGER NOT NULL
                )
                """
            )

    def upsert_shipment(
        self,
        shipment_id: str,
        depot_id: str,
        cod_amount_vnd: int,
        status: str,
        lsn: int,
    ) -> None:
        """Idempotent merge by shipment_id with monotonic LSN guard."""
        if self.mode != "merge":
            raise RuntimeError("upsert_shipment requires mode='merge'")
        # Keep delete watermarks separately: a replay must not resurrect a row.
        if int(lsn) <= self._delete_lsn.get(shipment_id, -1):
            return
        self.conn.execute(
            """
            INSERT INTO cod_settlement (shipment_id, depot_id, cod_amount_vnd, status, last_lsn)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(shipment_id) DO UPDATE SET
                depot_id = excluded.depot_id,
                cod_amount_vnd = excluded.cod_amount_vnd,
                status = excluded.status,
                last_lsn = excluded.last_lsn
            WHERE excluded.last_lsn >= cod_settlement.last_lsn
            """,
            (shipment_id, depot_id, int(cod_amount_vnd), status, int(lsn)),
        )
        self.conn.commit()

    def delete_shipment(self, shipment_id: str, lsn: int) -> None:
        if self.mode != "merge":
            raise RuntimeError("delete_shipment requires mode='merge'")
        self._delete_lsn[shipment_id] = max(int(lsn), self._delete_lsn.get(shipment_id, -1))
        self.conn.execute(
            "DELETE FROM cod_settlement WHERE shipment_id = ? AND last_lsn <= ?",
            (shipment_id, int(lsn)),
        )
        self.conn.commit()

    def append_shipment(
        self,
        shipment_id: str,
        depot_id: str,
        cod_amount_vnd: int,
        status: str,
        lsn: int,
    ) -> None:
        """Non-idempotent blind INSERT used to contrast Append Sink corruption during replay."""
        if self.mode != "append":
            raise RuntimeError("append_shipment requires mode='append'")
        self.conn.execute(
            """
            INSERT INTO cod_settlement (shipment_id, depot_id, cod_amount_vnd, status, last_lsn)
            VALUES (?, ?, ?, ?, ?)
            """,
            (shipment_id, depot_id, int(cod_amount_vnd), status, int(lsn)),
        )
        self.conn.commit()

    def snapshot_rows(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT shipment_id, depot_id, cod_amount_vnd, status, last_lsn
            FROM cod_settlement
            ORDER BY shipment_id ASC, last_lsn ASC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def row_count(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) FROM cod_settlement").fetchone()[0])

    def total_cod_vnd(self) -> int:
        val = self.conn.execute(
            "SELECT COALESCE(SUM(cod_amount_vnd), 0) FROM cod_settlement"
        ).fetchone()[0]
        return int(val)

    def sha256_checksum(self) -> str:
        canonical = json.dumps(self.snapshot_rows(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class LocalSchemaRegistry:
    """Lightweight Schema Registry simulator storing versions per subject."""

    def __init__(self, compatibility: str = "BACKWARD") -> None:
        self.compatibility = compatibility.upper()
        self._subjects: Dict[str, List[Dict[str, Any]]] = {}

    def get_latest_schema(self, subject: str) -> Optional[Dict[str, Any]]:
        versions = self._subjects.get(subject, [])
        return versions[-1] if versions else None

    def get_all_versions(self, subject: str) -> List[Dict[str, Any]]:
        return list(self._subjects.get(subject, []))

    def register_raw(self, subject: str, schema: Dict[str, Any]) -> int:
        self._subjects.setdefault(subject, []).append(schema)
        return len(self._subjects[subject])
