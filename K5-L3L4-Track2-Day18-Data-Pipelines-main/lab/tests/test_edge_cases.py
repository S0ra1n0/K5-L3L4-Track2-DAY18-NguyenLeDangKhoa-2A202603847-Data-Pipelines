import json
import math
from pathlib import Path
import pytest

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


def test_merge_sink_guards_against_stale_lsn_overwrite(engine):
    """Verify older LSN replay never overwrites a newer shipment status."""
    sink = engine.CodSinkTable(mode="merge")
    sink.upsert_shipment("LX-STALE-1", "HN-CG", 500000, "COD_COLLECTED", lsn=200)
    sink.upsert_shipment("LX-STALE-1", "HN-CG", 500000, "IN_TRANSIT", lsn=150)

    rows = sink.snapshot_rows()
    assert len(rows) == 1
    assert rows[0]["status"] == "COD_COLLECTED"
    assert rows[0]["last_lsn"] == 200

def test_tombstone_only_batch_does_not_crash_consumer(lab, engine):
    """Verify consumer gracefully commits offset on tombstone-only messages."""
    broker = engine.LocalKafkaBroker()
    topic = "logix.tombstone.test"
    broker.create_topic(topic, num_partitions=2)
    broker.produce(topic, key="LX-GHOST", value=None)

    sink = engine.CodSinkTable(mode="merge")
    processed = lab.consume_batch_with_sink(broker, topic, "tombstone-grp", sink)
    assert processed == 1
    assert sink.row_count() == 0
    assert broker.poll_all_uncommitted(topic, "tombstone-grp") == []

def test_multiple_crashes_still_match_golden_checksum(lab):
    """Crash after 2 events, then again after 6 events — Merge Sink stays exact."""
    res_early = lab.run_crash_and_replay_proof(crash_after_n=2)
    res_late = lab.run_crash_and_replay_proof(crash_after_n=8)
    assert res_early["merge_matches_golden"] is True
    assert res_late["merge_matches_golden"] is True
    assert res_early["merge_sha256"] == res_late["merge_sha256"]


def test_delete_watermark_blocks_stale_and_equal_lsn_resurrection(engine):
    sink = engine.CodSinkTable(mode="merge")
    sink.upsert_shipment("A", "HN-CG", 100, "OLD", 10)
    sink.delete_shipment("A", 20)
    sink.upsert_shipment("A", "HN-CG", 100, "OLD", 10)
    sink.upsert_shipment("A", "HN-CG", 100, "EQUAL", 20)
    assert sink.snapshot_rows() == []
    sink.upsert_shipment("A", "HN-CG", 100, "NEW", 21)
    sink.delete_shipment("A", 19)
    assert sink.snapshot_rows()[0]["last_lsn"] == 21

def test_append_control_isolates_replayed_rows(lab):
    result = lab.run_crash_and_replay_proof(crash_after_n=4)
    assert result["append_baseline_count"] == 12
    assert result["append_baseline_total_cod_vnd"] == 7850000
    assert result["append_count"] - result["append_baseline_count"] == 4
    assert result["replay_extra_rows"] == 4
    assert result["append_total_cod_vnd"] > result["append_baseline_total_cod_vnd"]
