-- Reference dbt incremental merge model for LogiX-VN COD Settlement (Day 18)
-- Demonstrates:
--   1. Idempotent MERGE via unique_key='shipment_id'
--   2. Safe additive schema evolution via on_schema_change='append_new_columns'
--   3. Deduplication + LSN monotonic ordering before MERGE

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='shipment_id',
        on_schema_change='append_new_columns'
    )
}}

with raw_cdc as (
    select
        shipment_id,
        depot_id,
        cod_amount_vnd,
        status,
        op,
        lsn,
        ts_ms
    from {{ source('logix_bronze', 'cod_shipments_cdc') }}
    where op is not null  -- Ignore Kafka tombstone records (value IS NULL)
    {% if is_incremental() %}
      and lsn > (select coalesce(max(last_lsn), 0) from {{ this }})
    {% endif %}
),

ranked as (
    select
        shipment_id,
        depot_id,
        cod_amount_vnd,
        status,
        op,
        lsn as last_lsn,
        ts_ms,
        row_number() over (
            partition by shipment_id
            order by lsn desc, ts_ms desc
        ) as rn
    from raw_cdc
)

select
    shipment_id,
    depot_id,
    cod_amount_vnd,
    case when op = 'd' then 'DELETED' else status end as status,
    (op = 'd') as is_deleted,
    last_lsn,
    ts_ms as updated_at_ms
from ranked
where rn = 1
