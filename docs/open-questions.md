# Open questions before this touches a real platform

Things the scaffold had to assume. Each one is a decision for the platform owner (พี่) or for us; none is settled.

1. **Platform schema.** The mock platform uses the same table and column names as the rice side, in schema
   `rice_insurance`, partitioned by `year_ad` 2020–2026 with no default partition. Is that what the real platform has?
   Different names → only `TableSpec`/`PLATFORM_SCHEMA` change. Who creates the 2027 partition, and when?
2. **Credentials and role.** Needs a role with DML only (no DDL) on those tables; `public_status_history` insert-only
   as in production. Direct connection or PgBouncer? The advisory lock needs session pooling.
3. **Personal data.** `farmer_info` carries national id, name and address (`pii: true` in `GET /tables`). Should the
   platform receive it at all, masked, or hashed? Until decided the service keeps values out of logs (`hide_parameters`)
   and out of reject/refusal reasons (keys and fixed phrases only), but it *does* copy it.
4. **Deletes.** Today: `mirror` mode (guarded) and explicit `/delete`; `rnr` and `public_status_history` never delete.
   Does the platform want hard deletes, soft deletes, or "flood/registration exit" flags (as drought does)?
5. **Province name format.** The RNR docs say Thai names as in `agriculturist_registration`; the drought docs show
   upper-case English slugs. The service accepts Thai/Latin letters and does not whitelist the 77 provinces. Should it?
6. **Who calls it and when.** Assumed: Dagster after each pipeline step (and ops by hand), one call per
   table × year × province per day, delta semantics. Initial loads (millions of rows) need a COPY path, not `/sync`.
7. **Auth.** One shared `X-Service-Token` like common-db-service. Per-caller tokens or mTLS if the platform wants to
   tell callers apart.
8. **Tables not moved.** `master_rice_age` (no key, reference data), `*_grid_ref` and `flood_gistda` (large spatial
   index tables owned by common-db-prod), `doae_ingest_checkpoint`, `flood_assessment_processing_state`, `drought_run`
   (bookkeeping). Confirm none of them is expected on the platform.
9. **Generated columns.** Production `rnr` and `flood_events` have generated area columns (rai/ngan/wa); the platform
   computes them, the service does not send them. The mock leaves them out.
10. **Limits to agree**: 20% reject ratio, 20% delete ratio, 1000 rows per payload call, 500-row batches, 2020 as the
    first year. All in `app/core/config.py`, all env-overridable.
