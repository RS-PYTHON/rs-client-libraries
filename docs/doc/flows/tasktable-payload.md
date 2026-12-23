# Task tables and payload file

The DPR processors are run by the generic processing flow, `process-generic`, that doesn't contain any code specific
to a mission or a processing level: everything it needs to know about a processor is read from its **task table**,
and it generates the **payload file** that triggers the processor. This page explains these two files and how the
payload is built. The parameters of `process-generic` are described in
[Customise the DPR processing](../advanced/customise-dpr-flow.md).

## Task table

A [task table](https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/processor-orchestration-guide/tasktables.html) is
delivered with each DPR processor by the [EOPF](https://eof.esa.int/eopf/) project. It describes the processing
units of the processor, their inputs and outputs, the rules to select their auxiliary data files (ADFs), and the
pipelines that chain the units. The task tables of the processors integrated in RS-Python are in the
[config](https://github.com/RS-PYTHON/rs-dpr-service/tree/develop/config) folder of rs-dpr-service. The flows get
them from the `GET /dpr/processes/{processor}` endpoint.

A task table contains the following sections:

| Section | Content |
|---|---|
| `tasktable` | Name and version of the task table, and of the specification it follows. |
| `external_variables` | Variables given by the orchestrator, used in the queries, e.g. `start_datetime`, `end_datetime`, `satellite`. |
| `units` | The processing units: name, Python `module`, minimum resources (`resources_min`: Dask workers, CPU, RAM, disk), and the lists of `input_products`, `input_adfs` and `output_products`. Each input or output has a `mode` (`always`, `nrt`, `ntc`, `reprocessing`, `subs`) and a `mandatory` flag. |
| `io` | The details of each input, ADF and output, in the `input`, `adfs` and `output` lists: `type` (`file`, `folder`, `regex`) and `engine` (`cpm_zarr`, `cpm_safe`, `cadu`, `s3_cache`). For the ADFs, the ordered `alternatives` to find them, each one with a `query` and a `timeout_seconds`. |
| `queries` | The named queries used by the alternatives: their parameters and the STAC search request (with a [CQL2](https://docs.ogc.org/is/21-065r2/21-065r2.html) filter) to find the files. |
| `pipelines` | The pipelines: ordered `steps`, each one running a unit, with the origin of its inputs (`pipeline_input` or the output of a previous step) and the target of its outputs (`pipeline_output` or `pipeline_internal`). |

For example, an excerpt of the Sentinel-3 OLCI Level-1 task table:

```json
{
  "external_variables": ["start_datetime", "end_datetime", "satellite"],
  "units": [{
    "name": "OL1Processor",
    "module": "s3olci.s3_ol1.ol1_processor",
    "input_products": [{"name": "S3OLCIL0_1", "mode": "always", "mandatory": true}, "..."],
    "input_adfs": [
      {"name": "FRO", "mode": "always", "mandatory": true},
      {"name": "ECMWF", "mode": "nrt", "mandatory": true},
      {"name": "ECMWA", "mode": "ntc", "mandatory": true}, "..."],
    "output_products": [{"name": "S03OLCEFR", "mode": "always", "mandatory": false}, "..."]
  }],
  "io": {"adfs": [{
    "name": "FRO",
    "type": "file",
    "engine": "cpm_zarr",
    "alternatives": [
      {"order": 1, "timeout_seconds": 180, "query": {"name": "LatestValCover", "parameters": {
        "product_type": "AX___FRO_AX", "satellite": "{external_variable.satellite}",
        "start_datetime": "{external_variable.start_datetime}", "end_datetime": "{external_variable.end_datetime}",
        "dTa": 8.8, "dTb": 8.8}}},
      {"order": 2, "timeout_seconds": 180, "query": {"name": "LatestValCover", "parameters": {
        "product_type": "AX___FPO_AX", "...": "..."}}}
    ]
  }, "..."], "...": "..."},
  "queries": [{
    "name": "LatestValCover",
    "parameters": ["product_type", "satellite", "start_datetime", "end_datetime", "dTa", "dTb"],
    "stac": {
      "filter": {"op": "and", "args": [
        {"op": "=", "args": [{"property": "product:type"}, "{product_type}"]},
        {"op": "=", "args": [{"property": "platform"}, "{satellite}"]},
        {"op": "t_contains", "args": [
          {"interval": [{"property": "start_datetime"}, {"property": "end_datetime"}]},
          {"interval": [{"op": "-", "args": ["{start_datetime}", "{dTa}"]},
                        {"op": "+", "args": ["{end_datetime}", "{dTb}"]}]}]}]},
      "sortby": [{"field": "created", "direction": "desc"}],
      "limit": 1
    }
  }],
  "pipelines": [{
    "name": "ol1_eo",
    "steps": [{"unit_name": "OL1Processor", "step_id": 1,
      "input_products": {"S3OLCIL0_1": "pipeline_input", "...": "..."},
      "output_products": {"S03OLCEFR": "pipeline_output", "S03OLCERR": "pipeline_output"}}]
  }]
}
```

## Payload file

The payload file is the [YAML file that triggers an EOPF processor](https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/processor-orchestration-guide/triggering-usage.html).
Its main sections are:

| Section | Content |
|---|---|
| `general_configuration` | General options, e.g. the logging level. |
| `workflow` | The processing units to run, in order: module, class, inputs, ADFs and outputs of each one. |
| `io` | The location and format of the `input_products`, `adfs` and `output_products`: S3 paths with their credentials, shared or local disk paths. |
| `context_managers`, `dask_config` | The Dask cluster to use, as a `DaskContext` context manager (filled by rs-dpr-service), and the Dask configuration. |
| `logging`, `config`, `secret`, `eoqc` | Optional configuration files and quality control. |

```yaml
general_configuration:
  logging:
    level: INFO
workflow:
- name: OL1Processor.1
  active: true
  module: s3olci.s3_ol1.ol1_processor
  processing_unit: OL1Processor
  inputs:
    S3OLCIL0_1: S3OLCIL0_1
    # ...
  adfs:
    FRO: FRO
    # ...
  outputs:
    S03OLCEFR: S03OLCEFR
io:
  input_products:
  - id: S3OLCIL0_1
    path: s3://<bucket>/<owner>/<collection>/<product>.zarr
    type: file
    engine: cpm_zarr
    reader_params:
      storage_options: {key: "...", secret: "...", client_kwargs: {endpoint_url: "...", region_name: "..."}}
  adfs:
  - id: FRO
    path: s3://<bucket>/<owner>/<aux-collection>/<adf>.zarr
    adf_params: {}
  output_products:
  - id: S03OLCEFR
    path: s3://<bucket>/<owner>/<output-collection>/
    type: folder
    engine: cpm_zarr
    writer_params:
      mode: w
```

The payload is published as the `dpr-payload` [Prefect artifact](index.md#artifacts) of each run (without the
secrets), and the task table as the `dpr-task-table` artifact.

## How the payload is built

```mermaid
flowchart TD
    tt["Get the task table<br/>GET /dpr/processes/{processor}"]
    units["1. Build the list of units<br/>from the pipeline or unit"]
    adfs["2. Find and stage<br/>the auxiliary files"]
    payload["3. Assemble the payload<br/>(storage configuration,<br/>bucket configuration)"]
    run["Run the processor<br/>POST /dpr/processes/{processor}/execution"]
    publish["Publish the generated<br/>products in the catalog"]
    tt --> units --> adfs --> payload --> run --> publish
```

### 1. Build the list of units

- **Pipeline mode** (the usual case, `pipeline` parameter): the units are taken from the `steps` of the pipeline,
  ordered by `step_id`, with their `module` from the `units` section. The origin of each input is either
  `pipeline_input` (an input product given to the flow) or the output of a previous step
  (`<unit>.<step_id>.<output>`), and the target of each output is `pipeline_output` (a product published in the
  catalog) or `pipeline_internal` (an intermediate product).
- **Unit mode** (for advanced users, `unit` parameter): only the given unit is run, with all its inputs given to
  the flow and all its outputs published.

In both modes, the inputs, ADFs and outputs are filtered with their `mode`: the ones with mode `always` are kept,
and the other ones only if their mode is in the `processing_mode` parameter of the flow (e.g. `nrt` or `ntc`).
Their details are read from the `io` section, and the external variables (`{external_variable.start_datetime}`...)
are replaced by the values of the flow parameters.

### 2. Find and stage the auxiliary files

For each ADF of each unit, the flow tries its `alternatives` in their `order`:

1. it gets the query of the alternative from the `queries` section and builds the STAC request, by replacing the
   parameters in the CQL2 filter,
2. it chooses where to search the files and in which catalog collection to stage them, from the
   `auxiliary_product_to_collection_identifier` parameter of the flow (see
   [Customise the DPR processing](../advanced/customise-dpr-flow.md#auxiliary-files)),
3. it searches the files in the source (AUXIP, catalog, PRIP, CDSE...) and stages the new ones in the catalog, with
   the `stage-aux-cql2` flow, within `timeout_seconds`,
4. if at least one file is found, it stops, otherwise it tries the next alternative. If the search or the staging
   fails (e.g. the source rejects the request), it logs a warning and tries the next alternative too.

If no alternative returns a file, the flow fails with the error of the first failed alternative if any. Otherwise it
fails for a mandatory ADF, and only logs a warning for an ADF whose `mandatory` flag is `false`, which is then not
given to the processor.

When the `io` entry of an ADF has `"folder_multiplicity": "one_per_input"`, the ADF is searched and staged once per
input product it refers to: the `{<input>.<property>}` parameters of the query (e.g. `{slcs.start_datetime}`,
`{slcs.platform}`) are replaced by the properties of the STAC item of each input product. It is used for instance by
the `ETAD` and `ORBIT` ADFs of the [Sentinel-1 ARD](sentinel1-flows.md#analysis-ready-data-ard) processor.

At the end of this step, the S3 path of each ADF is known.

### 3. Assemble the payload

The payload is assembled from:

| Information | Source |
|---|---|
| Units, their modules, inputs, ADFs and outputs | The task table, see step 1. |
| Paths of the input products | The STAC items of the input products given to the flow (`input_products` parameter), searched in the catalog. |
| Paths of the ADFs | Step 2. |
| Paths of the output products | The bucket given by the [bucket configuration](https://github.com/RS-PYTHON/rs-documentation/blob/develop/docs/administration/update-rs-server.md#object-storage-buckets-and-data-lifecycle) for the owner, collection and product type of each output (`generated_product_to_collection_identifier` parameter). |
| Storage of each input, ADF and output (S3, shared disk, local disk) and the credentials | The [storage configuration](../advanced/customise-dpr-flow.md#storage-configuration). |
| Logging level, processing options | The flow parameters. |
| Engine and upload options of the zarr outputs | The `process` field of `env_args`, see [below](#options-of-the-processing-in-the-payload). |

The Dask worker checks that the processor can access its products before triggering it, see the
[payload file](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/docs/doc/index.md#payload-file) section of
rs-dpr-service. The flow doesn't check it: the Prefect worker doesn't see the disks and the files of the Dask workers
(e.g. the configuration files of the L0 processors in their image).

The payload is written in the `<absolute_path>/<owner>/<timestamp>` folder of the first `shared_disk` storage of the
[storage configuration](../advanced/customise-dpr-flow.md#storage-configuration): this disk is mounted both on the Prefect
workers and on the Dask workers. Then the processor is
run by rs-dpr-service on the Dask cluster, and the payload file is deleted at the end of the run.
When it is completed, the flow creates the STAC items of the generated products, with `derived_from` links to their
inputs and ADFs, and publishes them in the catalog collections given by the
`generated_product_to_collection_identifier` parameter.

Before publishing, the flow fixes the content of the items that the processors generate and that the STAC schemas
reject, with a warning for each fix: empty geometry or bbox, invalid providers, classification classes without
integer `value`, `proj:shape` given as a list of named grids, STAC extensions declared without any of their fields.
Each item is added as a `stac-item-<item id>` [artifact](index.md#artifacts) of the run. When an item cannot be
prepared or the catalog rejects it, the error is logged and the other items are published anyway: the events of the
published products are emitted, so the next processings of the chain start from them, the quicklooks of the
published products are requested (S3 OLCI, S1 ARD), then the run fails.

### Options of the processing in the payload

The `process` field of the `env_args` parameter ([`FlowEnvProcess`](index.md#common-parameters)) sets the options of
the [EOPF CPM](https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/processor-orchestration-guide/triggering-payload-reference.html)
that write the output products. An option that is not set (the default) is not written in the payload, so the task
table and the CPM defaults apply.

| Option | Payload section | Effect |
|---|---|---|
| `write_engine` (`cpm_zarr` or `fast_zarr`) | `engine` of each entry of `io.output_products` | Replaces the writer of the task table. Only the outputs written with a zarr writer (`cpm_zarr`, `fast_zarr`) are changed. |
| `use_obstore` (`true` or `false`) | `writer_params.use_obstore` of each entry of `io.output_products` | Uploads the zarr with obstore (`true`) or fsspec (`false`). It has priority over the `writer_params` of the task table, and is only set for the outputs written with a zarr writer. |
| `triggering__stage_s3_upload_max_concurrency` (integer, at least 1) | `general_configuration.triggering__stage_s3_upload_max_concurrency` | Maximum number of files uploaded concurrently to S3 when the outputs are staged (`triggering__stage_s3_outputs`). `1` is a single recursive fsspec upload. |

For example, with `write_engine: fast_zarr`, `use_obstore: true` and `triggering__stage_s3_upload_max_concurrency: 64`:

```yaml
general_configuration:
  triggering__stage_s3_upload_max_concurrency: 64
  # ...
io:
  output_products:
  - id: S03OLCEFR
    path: s3://<bucket>/<owner>/<output-collection>/
    type: folder
    engine: fast_zarr
    writer_params:
      mode: w
      use_obstore: true
```

Optional task table outputs (`mandatory: false`) are included in `io.output_products` only when their name is
present in `generated_product_to_collection_identifier`. Outputs with `mandatory: true`, or without a `mandatory`
flag, require a mapping; payload generation fails if it is missing. The workflow step's `outputs` section also
includes only names present in `generated_product_to_collection_identifier`, retaining their task table regexes.

### Published and intermediate outputs

The target of an output in a pipeline step decides if it is published in the catalog:

| Target in the step | Storage section | Published in the catalog |
|---|---|---|
| `pipeline_output` | `pipeline_output` (or `other`), usually an S3 bucket | Yes, in the collection given by `generated_product_to_collection_identifier`. |
| `pipeline_internal` | `pipeline_internal` (or `other`), usually a shared disk | No, it is an intermediate product, unless the unit output has `final_product: true`. |

The `final_product` flag of a unit output in the task table applies to all the pipelines using the unit: with
`final_product: true`, the output is published in all the pipelines where it is intermediate, so its
`pipeline_internal` storage must be an S3 bucket. With `final_product: false`, a `pipeline_internal` output is a
snapshot kept on the shared disk for the next steps of the run, see
[Sentinel-3 L0 workflow outputs](#sentinel-3-l0-workflow-outputs).

To publish a product that is intermediate in only some pipelines, add a pipeline in the task table of the processor where
the step that writes it targets `pipeline_output`. The next steps can still read it, with the
`<unit>.<step_id>.<output>` origin. Then call the flow with this pipeline, and map the product to its collection in
`generated_product_to_collection_identifier`: the flow checks that the collection exists before the processing,
and the payload generation fails if the mapping is missing. For example, a Sentinel-1 ARD pipeline that publishes
both the coregistered (`cslcs`) and the geocoded (`gslcs`) products, where the `SLC__1_GSL__1` pipeline only
publishes `gslcs`:

```json
{
  "name": "SLC__1_CSL__1_GSL__1",
  "steps": [
    "... (Calibration, ReferenceDEM and ReferenceGeometry as in SLC__1_GSL__1)",
    {"unit_name": "Coregistration", "step_id": 4,
     "input_products": {"slcs": "Calibration.1.slcs", "dem": "ReferenceDEM.2.DEM",
                        "simulation_ref": "ReferenceGeometry.3.simulation_ref"},
     "output_products": {"cslcs": "pipeline_output"}},
    {"unit_name": "Geocoding", "step_id": 5,
     "input_products": {"slcs": "Coregistration.4.slcs", "simulation_ref": "ReferenceGeometry.3.simulation_ref"},
     "output_products": {"gslcs": "pipeline_output"}}
  ]
}
```

## Auxiliary data selection policies

The queries of the task tables implement the input retrieval policies defined by ESA for the Copernicus processors.
The ADFs cover a validity period `[start_datetime, end_datetime]`, and each query compares it with the time
interval of the processed data `[t0, t1]`, possibly enlarged by `dTa` before and `dTb` after it (in seconds):
`[t0 - dTa, t1 + dTb]`. They are translated into STAC searches with CQL2 filters, the temporal operators being
those of the [CQL2 specification](https://docs.ogc.org/is/21-065r2/21-065r2.html#temporal-functions):

| Policy | Description | STAC search |
|---|---|---|
| `ValCover` | All the files that entirely cover the interval. | `t_contains(interval(start_datetime, end_datetime), interval(t0 - dTa, t1 + dTb))` |
| `LatestValCover` | The most recent file (latest creation date) that entirely covers the interval. | `ValCover` filter, `sortby=-created`, `limit=1` |
| `ValIntersect` | All the files that partly cover the interval. | `t_intersects(interval(start_datetime, end_datetime), interval(t0 - dTa, t1 + dTb))` |
| `LatestValIntersect` | The most recent file that partly covers the interval. | `ValIntersect` filter, `sortby=-created`, `limit=1` |
| `LatestValidity` | The most recent file of the product type, whatever its validity. | `sortby=-created`, `limit=1` |
| `LatestValCoverNewestValidity` | `LatestValCover`, or `LatestValidity` if no file is found. | Two alternatives of the task table. |
| `ByItemId` | A file given by its identifier. | `id = '<identifier>'` |

The queries also filter the product type (`product:type`) and, when relevant, the satellite (`platform`): some task
tables define variants of the same policy with or without the satellite filter. The policies of the ESA
specification that select the file whose validity is the closest to a date (e.g. `ClosestStartValidity`,
`BestCenteredCover`, `LargestOverlap`) have no equivalent in the standard CQL2 temporal functions, and are not
supported by the catalog.

Other policies can be added in the task tables with the same mechanism, as long as they can be expressed as a STAC
search.

## Shared temporary paths

When an active step declares `temporary_path`, payload generation replaces its
value with `<absolute_path>/<run-uuid>/workflow-temporary/<attempt-uuid>` from the `shared_disk` store selected by
`product.default.pipeline` section `other`. Steps without the parameter are
unchanged. The directory is unique per run and must be writable and accessible
at the same path from all processing workers. The processor creates it when needed. When `autoclean: true`, the flow
attempts to remove the directory after a DPR error, including a lost connection; Dask writers may still be active.
The flow does not remove this directory after a successful run. When `autoclean: false`, it is retained.

## Sentinel-3 L0 workflow outputs

The `s3_l0_full` pipeline retains the original S3L0Processor and remains the
default. `s3_l0_lazy` and `s3_l0_olci_shared_disk_test` both leave the optional
`GranuleFormatting` step inactive. For smoke tests,
`CheckManoeuvring` is also inactive, so maneuvering quality metadata is not
added. Both read `S3ACADUS`. `s3_l0_lazy` passes data directly between steps
without writing intermediates. `s3_l0_olci_shared_disk_test` is an OLCI smoke test: it
selects the first available OLCI EFR granule, passes it through the active
units, and targets only `S03OLCL0` in S3, from `MergeAndConsolidation`.

For `s3_l0_olci_shared_disk_test`, configure `product.default.pipeline` with a
`pipeline_internal` section pointing to a `shared_disk` storage. Its mount must
be visible to CPM and Dask. A task table input of the form
`pipeline_store.<output-id>.<input-key>` connects the unit's input key to an
earlier shared output, which CPM reopens by its output ID. With `autoclean: false`,
the shared products remain under `<absolute_path>/<run-id>/<output-id>/`.
Do not add them to the collection mappings.

The shared test also writes and reopens the CADU processing outputs before APID
filtering. Its `APID_INTERMEDIATE` output sets `reopen_params: {chunks: null}`
so granule processing reads it without Dask chunking and can serialize the GPS
start time as a scalar in the product metadata.

`GRANULE_INTERMEDIATE` also reopens with `chunks: null` so default sorting
compares NumPy scalars rather than computing individual Dask scalar tasks.
The shared test skips `CheckISPs` because its missing-packet metadata contains
NumPy integers that the current CPM writer cannot serialize. `MetadataProcessing`
reads `SORTING_INTERMEDIATE` directly, so the resulting product does not include
the packet quality checks from `CheckISPs`.

The final `S03OLCL0` writer also accepts `FORMATTING_0_last`, the output key
that merge emits for the single OLCI granule reopened from shared disk.

The `s3_l0_lazy` pipeline still requires native support for wildcard
upstream references and stable L0 unit identifiers. The shared smoke test
uses only exact references in the active units and does not require the
wildcard resolver.

Declare `cadu_chunk_size` and `isp_chunk_size` once under the pipeline's
`parameters`. Each step receives an independent copy; step parameters override
whole parameter groups. For older task tables, the client also inherits chunk
defaults from the CADU and MergeAndConsolidation definitions, including inactive
units. Inactive units do not stage ADFs or resolve input/output storage.
