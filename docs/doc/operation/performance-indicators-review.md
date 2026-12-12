# Performance indicators: review of the current implementation

This page lists the problems found in the computation of the performance indicators (PI) and the decisions to
take before fixing them. It describes the code of `develop` at
[`b5cff33`](https://github.com/RS-PYTHON/rs-client-libraries/tree/b5cff33194a578fafc02c873bd7f54c8e34c39d8) and the
task tables of rs-dpr-service at
[`937ed95`](https://github.com/RS-PYTHON/rs-dpr-service/tree/937ed95b1c9bffc8ef6486d45c5d1a4411c742ce/config).
It was triggered by an S1 ARD NRB processing that succeeded but logged the error
`Unexpected product type S01SIWNRB: marked all as unexpected`.

The [Performance indicators](performance-indicators.md) page describes the intended behaviour. This page describes
the gap between the two.

[`record_performance.py`]: https://github.com/RS-PYTHON/rs-client-libraries/blob/b5cff33194a578fafc02c873bd7f54c8e34c39d8/rs_workflows/record_performance.py
[`dpr_flow.py`]: https://github.com/RS-PYTHON/rs-client-libraries/blob/b5cff33194a578fafc02c873bd7f54c8e34c39d8/rs_workflows/dpr_flow.py
[`init_pi_db_flow.py`]: https://github.com/RS-PYTHON/rs-client-libraries/blob/b5cff33194a578fafc02c873bd7f54c8e34c39d8/rs_workflows/init_pi_db_flow.py

## Summary

| # | Area | Problem | Effect |
|---|---|---|---|
| 1 | Coverage | Expected products are only defined for `s3_l0` | No completeness indicator for any other processor |
| 2 | False errors | Every product of another processor is flagged `unexpected` and logged as an error | Polluted logs and indicators on every S1 ARD, S1 L0, S3 OLCI L1/L2, CRI… run |
| 3 | Bug | Expected products are derived from the *realised* products | A missing product type is never detected, even for `s3_l0` |
| 4 | Bug | The sensing start of the expected products is read from task table input identifiers | `product_expected.sensing_start_datetime` is NULL |
| 5 | Bug | PI categories are guessed from the mission prefix only | Wrong category and delay for most products, none for CRI |
| 6 | Bug | Timeliness uses the sensing time as `t0` and a date taken before publication as `tf` | Delays wrong by the processing duration and by the whole sensing-to-processing gap |
| 7 | Bug | CRI products have no PI category, so the timeliness computation crashes | PI error logged on every CRI run |
| 8 | Bug | The flow run is recorded `OK` before processing and never updated on failure | Failed processings count as successful |
| 9 | Missing info | Flow type, processor version and unit, Dask version, input STAC items are defaults or wrong values | `flow_run` metadata is unusable |
| 10 | Robustness | No real transaction, one DB engine per call | Partial writes, misleading logs, connection leak |
| 11 | Missing config | The task tables give neither product counts nor EOPF product types | Expected counts must come from somewhere else |

## How the PI are recorded today

`run_processor` in [`dpr_flow.py`] calls the `record_performance_indicators` task twice: before triggering the
processor, and after the processing but before the catalog publication, which happens later in `dpr_processing`.

```mermaid
sequenceDiagram
    participant F as dpr_processing flow
    participant R as run_processor
    participant PI as record_performance_indicators
    participant DB as PI database
    participant DPR as rs-dpr-service
    participant CAT as rs-catalog

    F->>R: payload, processor
    R->>PI: start_date, status="OK"
    PI->>DB: insert flow_run (status OK)
    PI->>DB: record_product_expected: eopf_types=None, nothing inserted
    R->>DPR: run_process + wait_for_job
    alt processing fails
        DPR-->>R: exception
        Note over DB: flow_run stays OK, no stop date
    else processing succeeds
        R->>R: update_eopf_assets (realised products)
        R->>PI: stop_date, status="OK", stac_items, eopf_types=realised types
        PI->>DB: update flow_run
        PI->>DB: record_product_expected(realised types) — s3_l0 only
        PI->>DB: record_product_realised (tf = now)
        PI->>DB: validate_products
        PI->>DB: update_timeliness_fields
        R-->>F: processed items
        F->>CAT: publish (real storage date)
    end
```

`validate_products` then compares the expected and the realised product types:

```mermaid
flowchart TD
    A[realised types of the flow run] --> C{type in product_expected?}
    C -- yes --> D{realised count vs min/max}
    D -- "< min" --> E[insert product_missing]
    D -- "> max" --> F["unexpected = true<br/>ERROR Too many products"]
    D -- within --> G[OK]
    C -- no --> H["unexpected = true<br/>ERROR Unexpected product type"]
    X[processor != s3_l0] -->|no product_expected row| H
```

## Problems in detail

### 1. Only `s3_l0` has expected products

`record_product_expected` ([`record_performance.py`] l.430) holds a hard-coded table of the S3 L0 product types with
their minimum and maximum counts. For any other processor it returns without inserting anything.

| Processor | Task table outputs (final products) | Expected products recorded |
|---|---|---|
| `s3_l0` | 13 or 14 types depending on the pipeline | yes, hard-coded counts |
| `s1_l0` | 18 outputs, several product types each (e.g. `S01SSRAW` matches `S01SS[1-6]RAW`) | no |
| `s3_l1olci` | `S03OLCEFR`, `S03OLCERR` | no |
| `s3_l2olci` | `S3OLCIL2` | no |
| `s1_ard` | `cslcs`, `gslcs` or `nrb`, depending on the pipeline | no |
| S3 L1 SLSTR, S2 L1/L2 MSI, CRI L0 | see their task tables | no |

### 2. False "unexpected product" errors

Because of problem 1, `validate_products` finds no expected type for the other processors. It flags all their
realised products `unexpected = true` and logs `Unexpected product type <type>: marked all as unexpected` at the
**error** level, while the processing and the publication succeeded.

### 3. Expected products are derived from the realised ones

The second call passes `eopf_types = [asset.product_type for asset in items_metadata]`, the types that were actually
generated ([`dpr_flow.py`] l.651), and `record_product_expected` only inserts these types. So:

- a mandatory product type that is **not** generated is never expected, hence never reported as missing;
- `product_missing` can only be filled when fewer products than `min_count` are generated for a type that was
  generated at least once;
- a generated type missing from the hard-coded table raises a `KeyError`, which aborts the rest of the PI recording.

The first call, before the processing, has `eopf_types=None` and records nothing.

### 4. Sensing start of the expected products is NULL

`extract_min_datetime` looks for a date in `payload.workflow[0].inputs.values()`. These values are task table
input identifiers (e.g. `slcs` for S1 ARD), not product names, so no date is found. The input STAC items are in
`payload.io.input_products` (and their `source_item_hrefs`).

### 5. PI categories are guessed from the mission prefix

`get_pi_category_id` ([`record_performance.py`] l.113) maps a product type to a category with its first three
characters only:

| Prefix | Category used | Problem |
|---|---|---|
| `S01` | `S1 / L12-NRT` (3 h) | Also used for L0 (`L0-SEG-NRT`, `L0-NRT`, `L0-HKGP`, `L0-WV`), WV and NTC products. S1 ARD products are NTC (`product:timeliness_category = NTC`, `P24D`), so `L12-NTC` at best, maybe a new ARD category |
| `S02` | `S2 / L1C` | Also used for L2A |
| `S03` | `S3 / NRT` (1 h) | Also used for HKTM/NAT (`HKAN`), STC and NTC products |
| `CR` | `CRI / FTD` | **No such category**: the seeded names are `L0-FTD`, `L1A-FTD`… so CRI products get no category |

The `None` categories (product outside any PI) are never used.

### 6. Timeliness is computed on the wrong dates

The documented indicator is `tf - t0`, with `t0` the availability of the input data and `tf` the storage date in the
catalog. The code uses:

- `origin_date = properties["datetime"]`: the **sensing** time, not `eopf:origin_datetime`, which
  `update_eopf_assets` sets on the same items;
- `catalog_stored_datetime = datetime.now()` at PI recording time, **before** the catalog publication, in naive
  local time while `datetime` is a UTC string.

Example: the S1 ARD NRB run of 2026-12-08 of an acquisition of 2026-04-20 got a delay of 20 060 697 s (232 days),
measured from the sensing time. Any on-demand processing or reprocessing of past data is reported as late. Whether
such runs should count at all is decision D6 below.

### 7. Timeliness crashes for products without category

When `pi_category_id` is NULL (all CRI products, see problem 5), `max_delay_seconds` is `None` and
`delay <= max_delay_seconds` raises a `TypeError`. It is caught by `record_performance_indicators`, which logs
`Error in record_performance_indicators… rolled back`, but the previous steps are already committed (see problem 10).

### 8. Failed processings are recorded as successful

The status is set to `OK` **before** the processing. If `wait_for_job` raises, the second call never happens: the
`flow_run` keeps `dpr_processing_status = OK` and no stop date. No code path ever records another status.

### 9. Wrong or default `flow_run` metadata

| Column | Value recorded | Expected value |
|---|---|---|
| `flow_type` | default `systematic`: the `workflow_type` of `DprProcessIn` (`on-demand`, `systematic`, `benchmarking`) is never passed | `dpr_input.workflow_type` |
| `dpr_processor_version` | default `v1.0` | `dpr_input.processor_version` (e.g. `1.2.0`) |
| `dpr_processor_unit` | default `DPR_PU` | the pipeline or unit run |
| `dask_version` | hard-coded `1.0` (TODO in the code) | Dask version of the cluster |
| `dpr_processing_input_stac_items` | path of the payload file | the input STAC items |

### 10. No transaction, one DB engine per call

`record_performance_indicators` opens a session that it never uses: each step opens its own session and commits on
its own. The final `Transaction committed successfully!` and the `rolled back` message on error are therefore wrong,
and an error in a late step leaves the earlier rows in place. `get_db_session` creates a new SQLAlchemy engine on each
call and never disposes it; `get_pi_category_id` does it once per product.

### 11. The task tables do not give what the PI need

The `OutputProduct` of the task table schema only has `name`, `mode`, `mandatory`, `final_product` and `regex`:

| Processor | Output names | `mandatory` | Output name = EOPF product type? |
|---|---|---|---|
| S1 L0 (`s1_l0_full`) | `S01SARISP`, `S01SIWRAW`, `S01SSRAW`… (18) | all `false` | no: `S01SSRAW` covers `S01SS[1-6]RAW` |
| S3 L0 (`s3_l0_full`, `s3_l0_lazy`) | `S03OLCL0`, `S03SRAL0`… | `true` except `S03SRAL0C`, `S03OLCCR0/1` | almost: `S03OLCL0` → `S03OLCL0_` |
| S3 L1 OLCI (`ol1_eo`) | `S03OLCEFR`, `S03OLCERR` | `false` | yes |
| S3 L2 OLCI (`ol2`) | `S3OLCIL2` | `true` | no, logical name |
| S1 ARD (`SLC__1_NRB__1`…) | `cslcs`, `gslcs`, `nrb` | `true` | no: `nrb` → `S01S{IW,EW,SM}NRB` depending on the instrument mode |

So the task table can tell **which** outputs are expected and whether they are mandatory, but not **how many**
products each output gives, nor their product type. The product type comes from
`generated_product_to_collection_identifier`, filtered by instrument mode with `select_generated_products`, as for
the catalog publication. The realised products already carry the task table output name
(`DprProcessedItemMetadata.output_product_id`).

## Possible target

Record the expected products **before** the processing, from the outputs of the pipeline run, and compare them to
the realised products **per output name**:

```mermaid
flowchart LR
    TT[task table<br/>pipeline outputs, mandatory, final_product] --> EXP
    GEN[generated_product_to_collection_identifier<br/>filtered by instrument mode] --> EXP
    CNT[expected counts<br/>see decision D2] --> EXP
    EXP[product_expected<br/>per output: type, min, max] --> VAL
    REAL["realised products<br/>output_product_id, product:type,<br/>eopf:origin_datetime"] --> VAL
    PUB[catalog publication date] --> TIME
    VAL{validate} --> MISS[product_missing]
    VAL --> UNEXP[unexpected flag]
    REAL --> TIME[timeliness<br/>tf - t0 vs category delay]
    CAT[PI category<br/>per product type, see D4] --> TIME
```

- `min_count = 1` for a mandatory output, `0` otherwise; `max_count` from the counts configuration or NULL (no upper
  bound, allowed by the `max_count >= min_count` constraint, but `validate_products` must handle it).
- The flow run status is set to `KO` (or similar) when the processing fails, and the stop date is always set.
- The timeliness is computed after the catalog publication, from `eopf:origin_datetime` to the publication date.

## Decisions to take

| # | Question | Options |
|---|---|---|
| D1 | Granularity of the expected products | One row per task table **output** (needs an `output_name` column in `product_expected` and `product_realised`, i.e. a schema migration) / one row per **EOPF product type** (approximate for `S01SSRAW`, `nrb`, `S3OLCIL2`) |
| D2 | Where do the expected **counts** come from? | Dropped (min 0/1, no max) / a PI configuration per processor and output, outside the task table / new fields in the task table (the task table is the processor contract: to be agreed with the processor teams) |
| D3 | Keep the S3 L0 counts (`S03OLCL0_` 22–24, `S03SLSL0_` 15–22, `S03MWRL0_` 3…)? | Where they come from and whether they depend on the session duration is unknown |
| D4 | Mapping product type → PI category | Explicit table per product type (or regex) / per processor and output / store the category in the collection or the product type mapping of rs-config. Includes: which category for S1 ARD (`L12-NTC` or a new one), S1 L0, S3 HKAN/STC/NTC, S2 L2A, CRI |
| D5 | Definition of `t0` and `tf` | `t0 = eopf:origin_datetime`? `tf` = catalog publication (`published` of the item) or end of the processing? |
| D6 | Which runs count in the PI? | Only `systematic` runs, `on-demand` and `benchmarking` runs with `excluded_from_pi = true`? Who sets `excluded_from_pi` for reprocessings? |
| D7 | S1 L0: all outputs have `mandatory: false` | Intended (outputs depend on the acquisition mode)? If so, S1 L0 completeness can only rely on counts (D2) |
| D8 | Use of the task table `mode` (`always`…) | Filter the expected outputs by the `processing_mode` of the run? |
| D9 | What is one "product" for S1 ARD NRB? | One Zarr store per run (current count: 1) or one per MGRS tile group (14 groups in the example run) |
| D10 | Non-final outputs (`final_product: false`, e.g. S1 ARD `cslcs`/`gslcs` in the NRB pipeline) | Ignored by the PI (current behaviour, they are not published) — to confirm |
| D11 | Status values of `flow_run.dpr_processing_status` | `OK`/`KO`? Also record cancelled runs and timeouts? |
| D12 | Log level of PI anomalies | A missing or unexpected product is a production anomaly, not a flow error: `warning` level, and alerting through Grafana on the PI tables? |
| D13 | Processors in scope | S1 L0, S3 L0, S3 L1/L2 OLCI, S1 ARD first; S3 L1 SLSTR, S2 L1/L2 MSI, CRI L0 later? |
