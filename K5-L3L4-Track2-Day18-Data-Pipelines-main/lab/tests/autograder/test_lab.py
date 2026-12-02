import json
import math
from pathlib import Path
import pytest

RAW_DATA_DIR = Path(__file__).resolve().parents[2] / "raw-data"


def test_m1_batch_misses_hard_delete_and_intermediate_state(lab):
    res = lab.run_delete_visibility_drill()
    assert res["batch_saw_delete"] is False
    assert "LX-DEL-001" not in res["batch_shipment_ids"]
    assert res["batch_saw_intermediate_failed"] is False

def test_m1_cdc_captures_delete_tombstone_and_intermediate_hops(lab):
    res = lab.run_delete_visibility_drill()
    assert len(res["cdc_delete_events"]) == 1
    del_evt = res["cdc_delete_events"][0]
    assert del_evt["value"]["op"] == "d"
    assert del_evt["value"]["after"] is None
    assert del_evt["value"]["before"]["shipment_id"] == "LX-DEL-001"
    assert len(res["tombstone_events"]) == 1
    assert res["tombstone_events"][0]["value"] is None
    assert "DELIVERY_FAILED" in res["cdc_hop_statuses"]
    assert res["cdc_hop_statuses"][-1] == "COD_COLLECTED"

def test_m2_outbox_atomic_commit_writes_both_tables(lab, engine):
    db = engine.SourceDatabase()
    order = {
        "shipment_id": "LX-OBX-01",
        "depot_id": "HN-CG",
        "cod_amount_vnd": 620000,
        "status": "CREATED",
        "updated_at_ms": 1764665100000,
    }
    committed = lab.write_order_and_outbox_atomic(db, order, event_id="evt-obx-01")
    assert committed is True
    assert len(db.get_all_orders()) == 1
    assert len(db.get_all_outbox_events()) == 1
    assert db.get_all_outbox_events()[0]["aggregateid"] == "LX-OBX-01"

def test_m2_outbox_rolls_back_both_on_failure_preventing_dual_write(lab, engine):
    db = engine.SourceDatabase()
    order = {
        "shipment_id": "LX-OBX-FAIL",
        "depot_id": "HN-DD",
        "cod_amount_vnd": 990000,
        "status": "CREATED",
        "updated_at_ms": 1764665200000,
    }
    with pytest.raises(RuntimeError):
        lab.write_order_and_outbox_atomic(
            db, order, event_id="evt-obx-fail", fail_after_order=True
        )
    # Neither table may contain orphan data after rollback
    assert len(db.get_all_orders()) == 0
    assert len(db.get_all_outbox_events()) == 0

def test_m2_outbox_router_keys_by_aggregateid_for_partition_ordering(lab, engine):
    broker = engine.LocalKafkaBroker()
    broker.create_topic("logix.outbox.event.Shipment", num_partitions=6)

    msgs = []
    for idx, status in enumerate(["CREATED", "IN_TRANSIT", "COD_COLLECTED"], start=1):
        rec = {
            "id": f"evt-{idx}",
            "aggregatetype": "Shipment",
            "aggregateid": "LX-KEY-99",
            "type": f"Shipment{status}",
            "payload": json.dumps({"shipment_id": "LX-KEY-99", "status": status}),
        }
        msgs.append(lab.route_outbox_event(broker, rec, topic_prefix="logix"))

    assert all(m.topic == "logix.outbox.event.Shipment" for m in msgs)
    assert all(m.key == "LX-KEY-99" for m in msgs)
    assert len({m.partition for m in msgs}) == 1
    assert [m.value["status"] for m in msgs] == ["CREATED", "IN_TRANSIT", "COD_COLLECTED"]

def test_m3_crash_and_replay_merge_sink_matches_golden_checksum(lab):
    res = lab.run_crash_and_replay_proof(crash_after_n=4)
    assert res["golden_count"] == 5  # 6 created minus 1 hard-deleted (LX-2003)
    assert res["golden_total_cod_vnd"] == 2650000
    assert res["merge_count"] == res["golden_count"]
    assert res["merge_total_cod_vnd"] == res["golden_total_cod_vnd"]
    assert res["merge_sha256"] == res["golden_sha256"]
    assert res["merge_matches_golden"] is True

def test_m3_crash_and_replay_detects_append_sink_corruption(lab):
    res = lab.run_crash_and_replay_proof(crash_after_n=4)
    assert res["append_corrupted"] is True
    assert res["append_count"] > res["golden_count"]
    assert res["append_total_cod_vnd"] > res["golden_total_cod_vnd"]
    assert res["append_sha256"] != res["golden_sha256"]

def test_m4_slot_hygiene_alerts_on_wal_growth_and_recovers(lab):
    res = lab.run_slot_hygiene_drill(wal_alert_threshold_bytes=32768, noise_writes=12)
    assert res["lag_while_paused_bytes"] > 32768
    assert res["alert_triggered"] is True
    assert res["lag_after_heartbeat_bytes"] == 0
    assert res["retained_wal_after_drop_bytes"] == 0

def test_m5_schema_backward_accepts_additive_column_with_default(lab, engine):
    schemas = json.loads((RAW_DATA_DIR / "schema_versions.json").read_text(encoding="utf-8"))
    reg = engine.LocalSchemaRegistry(compatibility="BACKWARD")

    r1 = lab.check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
    assert r1["compatible"] is True
    assert r1["registered_version"] == 1

    r2 = lab.check_schema_evolution_backward(
        reg, schemas["subject"], schemas["v2_additive_with_default"]
    )
    assert r2["compatible"] is True
    assert r2["registered_version"] == 2
    assert r2["breaking_fields"] == []

def test_m5_schema_backward_rejects_required_column_without_default_and_type_change(lab, engine):
    schemas = json.loads((RAW_DATA_DIR / "schema_versions.json").read_text(encoding="utf-8"))
    reg = engine.LocalSchemaRegistry(compatibility="BACKWARD")
    lab.check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
    lab.check_schema_evolution_backward(
        reg, schemas["subject"], schemas["v2_additive_with_default"]
    )

    r3 = lab.check_schema_evolution_backward(
        reg, schemas["subject"], schemas["v3_breaking_required_no_default"]
    )
    assert r3["compatible"] is False
    assert r3["registered_version"] is None
    assert "customs_clearance_code" in r3["breaking_fields"]

    r4 = lab.check_schema_evolution_backward(
        reg, schemas["subject"], schemas["v4_breaking_type_change"]
    )
    assert r4["compatible"] is False
    assert "cod_amount_vnd" in r4["breaking_fields"]
