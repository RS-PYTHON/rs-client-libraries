# Copyright 2023-2026 Airbus, CS Group
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Utility module for the Prefect flows."""

import logging
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum
from typing import Literal
from uuid import uuid4

from opentelemetry import trace
from opentelemetry.trace import Span, SpanContext
from opentelemetry.util._decorator import _agnosticcontextmanager
from pydantic import UUID4, BaseModel, Field, field_validator, model_validator
from pystac import Item

from rs_client.ogcapi.dpr_client import DprPipeline, DprProcessor
from rs_client.rs_client import RsClient
from rs_common import init_opentelemetry, prefect_utils
from rs_workflows.utils.prefect import get_logger

ARCHIVE_SUFFIXES = (".zip", ".tar", ".tgz", ".tar.gz")
DEFAULT_ROOT_LOGGING_LEVEL = os.getenv("PREFECT_LOGGING_ROOT_LEVEL", "INFO")


class Priority(str, Enum):
    """
    Priority for the cluster dask to be able to prioritise task execution.
    """

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class WorkflowType(str, Enum):
    """
    Workflow type.
    """

    BENCHMARKING = "benchmarking"
    ON_DEMAND = "on-demand"
    SYSTEMATIC = "systematic"

    @classmethod
    def of_run(cls, force_systematic: bool) -> "WorkflowType":
        """
        Workflow of a run started by a user (on-demand), or by an automation of the systematic processing
        (`force_systematic`): the automations start the next processing of the chain only from a systematic one.
        """
        return cls.SYSTEMATIC if force_systematic else cls.ON_DEMAND


class ProcessingMode(str, Enum):
    """
    List of mode to be applied when calling the DPR processor.
    """

    NRT = "nrt"
    NTC = "ntc"
    REPROCESSING = "reprocessing"
    SUBS = "subs"
    ALWAYS = "always"


class InstrumentMode(str, Enum):
    """Instrument mode"""

    EW = "EW"
    IW = "IW"
    SM = "SM"


class SentinelSatellite(str, Enum):
    """Sentinel satellite name"""

    # String value = STAC standardized value
    S1A = "sentinel-1a"
    S1B = "sentinel-1b"
    S1C = "sentinel-1c"
    S1D = "sentinel-1d"
    S2A = "sentinel-2a"
    S2B = "sentinel-2b"
    S2C = "sentinel-2c"
    S3A = "sentinel-3a"
    S3B = "sentinel-3b"
    CRA = "cristal-a"


class AdfType(str, Enum):
    """ADF type"""

    S00__ADF_ECMWA = "S00__ADF_ECMWA"
    S00__ADF_ECMWF = "S00__ADF_ECMWF"
    S00__ADF_FPOAX = "S00__ADF_FPOAX"
    S00__ADF_FROAX = "S00__ADF_FROAX"
    S00__ADF_GETAS = "S00__ADF_GETAS"
    S00__ADF_OSFAX = "S00__ADF_OSFAX"
    S00__ADF_WATER = "S00__ADF_WATER"
    S01__ADF_CALIB = "S01__ADF_CALIB"
    S03_ADF_OLCAL = "S03_ADF_OLCAL"
    S03_ADF_OLEOP = "S03_ADF_OLEOP"
    S03_ADF_OLINS = "S03_ADF_OLINS"
    S03_ADF_OLLUT = "S03_ADF_OLLUT"
    S03_ADF_OLPRG = "S03_ADF_OLPRG"
    S03_ADF_OLRAC = "S03_ADF_OLRAC"
    S03_ADF_OLSPC = "S03_ADF_OLSPC"
    S03_ADF_OLPPP = "S03_ADF_OLPPP"
    S03_ADF_OLPCP = "S03_ADF_OLPCP"
    S03_ADF_OLCLP = "S03_ADF_OLCLP"
    S03_ADF_OLWVP = "S03_ADF_OLWVP"
    S03_ADF_OLVGP = "S03_ADF_OLVGP"
    S03_ADF_SL1PP = "S03_ADF_SL1PP"
    S03_ADF_SLADJ = "S03_ADF_SLADJ"
    S03_ADF_SLANC = "S03_ADF_SLANC"
    S03_ADF_SLCDP = "S03_ADF_SLCDP"
    S03_ADF_SLCLO = "S03_ADF_SLCLO"
    S03_ADF_SLCLP = "S03_ADF_SLCLP"
    S03_ADF_SLGEC = "S03_ADF_SLGEC"
    S03_ADF_SLGEO = "S03_ADF_SLGEO"
    S03_ADF_SLVIC = "S03_ADF_SLVIC"
    S03_ADF_TIRCD = "S03_ADF_TIRCD"
    S03_ADF_VSWCD = "S03_ADF_VSWCD"


class LoggingLevel(str, Enum):
    """Logging level allowed by eopf.logging module"""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class AuxiliarySource(str, Enum):
    """STAC source for auxiliary product search."""

    LTA = "lta"
    PRIP = "prip"
    CADIP = "cadip"
    AUXIP = "auxip"
    CDSE = "cdse"
    CATALOG = "catalog"
    EARTHDATAHUB = "earthdatahub"


class WriteEngine(str, Enum):
    """
    Engine used to write the zarr products:

    Attributes:
        cpm_zarr: default zarr writer.
        fast_zarr: inspired by the ACRI-ST FastZarrStore idea, it writes DataTree products through direct Zarr
        API calls and is intended for metadata-heavy products where xarray metadata creation dominates the write time.
    """

    CPM_ZARR = "cpm_zarr"
    FAST_ZARR = "fast_zarr"


class FlowEnvProcess(BaseModel):
    """
    Prefect flow environment arguments, specific to the DPR processing.

    Attributes:
        write_engine: Engine used to write the zarr products. Written in the `engine` of the zarr output products of
            the payload. None to keep the engine of the task table.
        use_obstore: Use obstore or fsspec (if False) for the final upload to the S3-backed zarr store. Written in
            the `writer_params` of the zarr output products of the payload. True by default, None to keep the CPM
            default.
        triggering__stage_s3_upload_max_concurrency: Maximum concurrency of the S3 uploads when staging. Written in
            the `general_configuration` of the payload. 7 by default, None to keep the CPM default.
        force_systematic: Run the processing as a systematic one, so that the automations start the next processing
            of the chain from the events of the generated products.
        verbose: not used yet.
    """

    write_engine: WriteEngine | None = Field(
        default=None,
        description="Engine used to write the zarr products. If not set, the engine of the task table is used.",
    )
    use_obstore: bool | None = Field(
        default=True,
        description="Use obstore or fsspec (if False) for the final upload to the S3-backed zarr store.",
    )
    triggering__stage_s3_upload_max_concurrency: int | None = Field(
        default=7,
        ge=1,
        description="Maximum number of concurrent S3 file uploads used by the CPM staging.",
    )
    force_systematic: bool = Field(
        default=False,
        description=(
            "Run the processing as a systematic one, so that the automations start the next processing "
            "of the chain from the events of the generated products."
        ),
    )
    verbose: bool = Field(default=False, description="Not used yet.")


class FlowEnvArgs(BaseModel):
    """
    Prefect flow environment arguments.

    Attributes:
        owner_id: User/owner ID (necessary to retrieve the user info: API key and OAuth2 cookie)
        from the right Prefect block. NOTE: may be useless after each user has their own prefect
        server because there will be only one block.
        calling_span (tuple): Serialized OpenTelemetry span of the calling flow, if any.
        service_name: OpenTelemetry service name
        process: Options of the flows that run a processor, see `FlowEnvProcess`.
    """

    owner_id: str = Field(
        description="User/owner ID (necessary to retrieve the user info) from the right Prefect block",
    )
    logging_level: LoggingLevel = Field(
        default=(
            LoggingLevel[DEFAULT_ROOT_LOGGING_LEVEL]
            if DEFAULT_ROOT_LOGGING_LEVEL in LoggingLevel
            else LoggingLevel.INFO
        ),
        title="Overall logging level",
        description="Level of logs wanted for this flow. Also applied to EOPF logs.",
    )
    calling_span: tuple[int, int, bool] | None = Field(
        default=None,
        description="Serialized OpenTelemetry span of the calling flow, if any",
    )
    service_name: str = Field(default="rs.workflows", description="OpenTelemetry service name")
    called_by: str = Field(
        default="",
        title="Called by",
        description="Any additional information on who or what called the flow",
    )
    process: FlowEnvProcess = Field(
        default_factory=FlowEnvProcess,
        description="Options of the flows that run a processor",
    )


class FlowEnv:
    """
    Prefect flow environment and reusable objects.

    Attributes:
        owner_id (str): User/owner ID
        calling_span (SpanContext | None): OpenTelemetry span of the calling flow, if any.
        this_span (SpanContext | None): Current OpenTelemetry span.
        rs_client (RsClient): RsClient instance
    """

    def __init__(self, args: FlowEnvArgs):
        """Constructor."""
        self.owner_id: str = args.owner_id
        self.calling_span: SpanContext | None = None
        self.this_span: SpanContext | None = None
        self.logging_level: str = args.logging_level.value
        self.process: FlowEnvProcess = args.process

        # Set root logging level to the one selected for this flow
        logging.getLogger().setLevel(self.logging_level)

        # Set logging level for flows and tasks
        logging.getLogger("prefect.flow_runs").setLevel(self.logging_level)
        logging.getLogger("prefect.task_runs").setLevel(self.logging_level)

        logger = get_logger()
        logger.info("Initializing FlowEnv with args: %r", args)

        # Deserialize the calling span, if any
        if args.calling_span:
            self.calling_span = SpanContext(*args.calling_span)

        # Read prefect blocks into env vars
        prefect_utils.read_prefect_blocks(self.owner_id, _sync=True)  # type: ignore
        logger.info("Prefect blocks read into env vars for owner_id=%r", self.owner_id)
        # Init opentelemetry traces
        init_opentelemetry.init_traces(args.service_name)

        # Init the RsClient instance from the env vars
        self.rs_client = RsClient(
            rs_server_href=os.getenv("RSPY_WEBSITE"),
            rs_server_api_key=os.getenv("RSPY_APIKEY"),
            owner_id=self.owner_id,
            logger=get_logger(),  # type: ignore
        )

    def serialize(self) -> FlowEnvArgs:
        """Serialize this object with Pydantic."""

        # The serialized object will be used by a new opentelemetry span.
        # Its calling span will be either the current span, or the current calling span.
        new_calling_span = self.this_span or self.calling_span
        if new_calling_span:
            # Only keep the first n attributes, the other need custom serialization
            serialized_span = (new_calling_span[0], new_calling_span[1], new_calling_span[2])
        else:
            serialized_span = None
        logging_level = LoggingLevel(self.logging_level) or LoggingLevel.INFO

        return FlowEnvArgs(
            owner_id=self.owner_id,
            calling_span=serialized_span,
            logging_level=logging_level,
            process=self.process,
        )  # type: ignore

    @_agnosticcontextmanager
    def start_span(
        self,
        instrumenting_module_name: str,
        name: str,
    ) -> Iterator[Span]:
        """
        Context manager for creating a new main or child OpenTelemetry span and set it
        as the current span in this tracer's context.

        Args:
            instrumenting_module_name: Caller module name, just pass __name__
            name: The name of the span to be created (use a custom name)

        Yields:
            The newly-created span.
        """
        # Create new span and save it
        with init_opentelemetry.start_span(  # pylint: disable=contextmanager-generator-missing-cleanup
            instrumenting_module_name,
            name,
            self.calling_span,
        ) as span:
            self.this_span = trace.get_current_span().get_span_context()
            yield span


class FlowInputProduct(BaseModel):
    """Represents one input product for the processor."""

    name: str = Field(description="Input product name.")
    item_id: str = Field(description="STAC item identifier.")
    collection_name: str = Field(description="Collection name.")

    def items(self):
        """Helper method to return the model fields as items, useful for logging."""
        return self.model_dump().items()


class FlowGeneratedProduct(BaseModel):
    """Represents one generated output product."""

    name: str = Field(description="Output product name.")
    product_type: str = Field(description="Product type.")
    collection_name: str | None = Field(
        default=None,
        description="Collection name. If not provided, it defaults to the product_type in lowercase.",
    )

    @property
    def target_collection(self) -> str:
        """
        Catalog collection of the product: the collection name if provided, otherwise the product type in
        lowercase, as the collections are in lowercase by convention while the product types are in uppercase,
        and the STAC collection identifiers are case sensitive.

        Raises:
            ValueError: If the product type is the '*' wildcard and the collection name is not provided.
        """
        if self.collection_name:
            return self.collection_name
        if self.product_type == "*":
            raise ValueError(
                "The product type in generated_product_to_collection_identifier "
                f"cannot be '*' if the collection name is not specified for product '{self.name}'",
            )
        return self.product_type.lower()

    def items(self):
        """Helper method to return the model fields as items, useful for logging."""
        return self.model_dump().items()


# Sentinel-1 product types of the EOPF naming rules, e.g. S01SIWCSL: MMMSSSPPP with the mission (S01), the sensor and
# sensor mode (SSS: S for SAR and the instrument mode), and the product (PPP), see
# https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/PSFD/3-product-types-naming-rules.html
S1_PRODUCT_TYPE_PATTERN = re.compile(r"S01S(?P<instrument_mode>IW|EW|SM|WV)[A-Z0-9_]{3}")


def get_instrument_mode(product_type: str) -> str | None:
    """Return the instrument mode of a Sentinel-1 SAR product type, e.g. IW for S01SIWCSL, else None."""
    match = S1_PRODUCT_TYPE_PATTERN.fullmatch(product_type)
    return match["instrument_mode"] if match else None


def select_generated_products(
    generated_products: list[FlowGeneratedProduct],
    instrument_mode: str | InstrumentMode | None,
) -> list[FlowGeneratedProduct]:
    """
    Return the generated products of a processing of the given instrument mode: without the products whose product
    type is of another instrument mode, e.g. S01SEWCSL and S01SSMCSL for the IW mode. So the products of an output of
    the task table are written and published in the collection of their instrument mode.

    Args:
        generated_products: generated_product_to_collection_identifier of the processing.
        instrument_mode: instrument mode of the processing. If None, all the generated products are returned.
    """
    if not instrument_mode:
        return generated_products
    mode = InstrumentMode(instrument_mode).value
    return [product for product in generated_products if get_instrument_mode(product.product_type) in (None, mode)]


class AuxiliaryProductMapping(BaseModel):
    """Represents mapping for auxiliary products."""

    product_type: str = Field(description="Product type or '*' wildcard.")
    collection_name: str = Field(description="Collection name.")
    source: AuxiliarySource = Field(
        default=AuxiliarySource.AUXIP,
        description="STAC source where auxiliary products are searched.",
    )
    selected_assets: list[str] | None = Field(
        default=None,
        description="Optional asset keys to stage.",
    )

    def items(self):
        """Helper method to return the model fields as items, useful for logging."""
        return self.model_dump().items()


class DprProcessIn(BaseModel):
    """
    Input parameters for executing dpr processing flows.

    This model defines all the configuration needed to run a DPR processor,
    including input datasets, generated outputs, auxiliary data mapping,
    processing modes, and scheduling parameters.
    """

    env: FlowEnvArgs = Field(
        title="Flow Environment",
        description="Environment configuration for Prefect flow. Includes identifiers like owner_id.",
    )

    processor_name: str | DprProcessor = Field(
        title="DPR Processor Name",
        description="Name of the DPR processor to run. Can be a string or DprProcessor enum.",
    )

    processor_version: str = Field(
        title="Processor Version",
        description="Version of the processor. If not relevant, can be empty string.",
    )

    dask_cluster_label: str = Field(
        title="Dask Cluster Label",
        description='Label of the Dask cluster to use, e.g. "dask-l0" for local testing.',
    )

    dask_cluster_instance: str | None = Field(
        default=None,
        title="Dask Cluster Instance",
        description="Optional Dask cluster instance ID used to build a direct dashboard URL.",
    )

    dask_task_timeout: int | None = Field(
        default=None,
        title="Dask task timeout",
        description="Default timeout on a submitted task",
    )

    temporary_shared: bool = Field(
        default=False,
        title="Temporary folder shared",
        description="Whether the temporary folder is reachable from the workers",
    )

    temporary_folder: str | None = Field(
        default=None,
        title="Temporary folder",
        description="Temporary folder path",
    )

    temporary_folder_local: str | None = Field(
        default=None,
        title="Temporary folder on workers",
        description="Temporary folder path on the Dask workers and scheduler",
    )

    triggering__stage_s3_outputs: bool = Field(
        default=True,
        title="Stage S3 Outputs",
        description=(
            "Experimental CPM feature: save S3 workflow outputs to a local temporary product, "
            "then upload it to S3. Disable to use direct S3 writes."
        ),
    )

    triggering__stage_s3_temporary_prefix: bool = Field(
        default=False,
        title="Stage S3 Temporary Prefix",
        description=(
            "Experimental CPM feature: when S3 output staging is enabled, upload to a temporary S3 prefix, "
            "copy to the final prefix, then remove the temporary prefix. Adds an S3 copy; promotion is not atomic."
        ),
    )

    triggering__stage_s3_memory_fit_safety_ratio: float = Field(
        default=0.0001,
        title="Stage S3 Memory Fit Safety Ratio",
        description=(
            "Fraction of available runner (client) memory used as the threshold for staged S3 Zarr outputs "
            "with a remote Dask scheduler. Products estimated to exceed this threshold use the experimental "
            "Sub-DataTree writer. Lower values select this mode for smaller products. "
            "The threshold uses runner memory, not scheduler memory."
        ),
    )

    triggering__stage_s3_outputs_min_size: int = Field(
        default=0,
        ge=0,
        title="Stage S3 Outputs Minimum Size",
        description=(
            "Minimum logical product size in bytes for experimental CPM S3 output staging. "
            "0 stages every S3 output; smaller products use direct writes."
        ),
    )

    s3_payload_file: str = Field(
        title="S3 Payload File",
        description="S3 or local path where the processor payload will be written for execution.",
    )

    job_identifier: UUID4 = Field(
        default_factory=uuid4,
        title="Job Identifier",
        description=(
            "Unique identifier of the processing run, used in the paths of its payload, temporary folder and "
            "shared-disk products so that concurrent runs never share them."
        ),
    )

    pipeline: str | DprPipeline | None = Field(
        default=None,
        title="Pipeline Name",
        description="Name of the processing pipeline. Must be provided if `unit` is not set.",
    )

    unit: str | None = Field(
        default=None,
        title="Unit Name",
        description="Processing unit name. Must be provided if `pipeline` is not set.",
    )

    priority: Priority = Field(
        default=Priority.LOW,
        title="Processing Priority",
        description="Priority to assign for processing on the Dask cluster.",
    )

    workflow_type: WorkflowType = Field(
        default=WorkflowType.ON_DEMAND,
        title="Workflow Type",
        description="Type of workflow: ON_DEMAND, BENCHMARKING, SYSTEMATIC.",
    )

    input_products: list[FlowInputProduct] = Field(
        title="Input Products",
        description=(
            "List of input products for the processor. Each item specifies the product name, "
            "the STAC item identifier, and the collection it belongs to."
        ),
        min_length=1,
    )

    generated_product_to_collection_identifier: list[FlowGeneratedProduct] = Field(
        title="Generated Products",
        description=(
            "List of generated products. Each item specifies a name, the product type, "
            "and the collection where the output will be stored."
        ),
        min_length=1,
    )

    auxiliary_product_to_collection_identifier: list[AuxiliaryProductMapping] = Field(
        title="Auxiliary Product Mapping",
        description=(
            "Mapping of auxiliary product types to collections. "
            "Use '*' as a wildcard to map all other auxiliary products."
        ),
        min_length=1,
    )

    processing_mode: list[ProcessingMode] = Field(
        default_factory=list,
        title="Processing Modes",
        description="List of processing modes that control DPR behavior, e.g., ALWAYS, CONDITIONAL.",
    )

    start_datetime: datetime | None = Field(
        default=None,
        title="Start Datetime",
        description="Start datetime for retrieving auxiliary data. ISO format.",
    )

    end_datetime: datetime | None = Field(
        default=None,
        title="End Datetime",
        description="End datetime for retrieving auxiliary data. ISO format.",
    )

    satellite: str | SentinelSatellite | None = Field(
        default=None,
        title="Satellite",
        description="Satellite identifier used in certain queries. Can be a string or SentinelSatellite enum.",
    )

    reference_date: date | None = Field(
        default=None,
        title="Reference Date",
        description="Date used to identify a specific reference/master input product within the list of inputs.",
    )

    instrument_mode: str | InstrumentMode | None = Field(
        default=None,
        title="Instrument Mode",
        description="Instrument mode used in certain queries. Can be a string or InstrumentMode enum.",
    )

    # -----------------------
    # Validators
    # -----------------------

    @field_validator("processor_name", mode="before")
    @classmethod
    def normalize_processor_name(cls, v):
        """Normalize processor name to string."""
        return v.value if hasattr(v, "value") else v

    @field_validator("satellite", mode="before")
    @classmethod
    def normalize_satellite_name(cls, v):
        """Normalize satellite name to string."""
        return v.value if hasattr(v, "value") else v

    @model_validator(mode="after")
    def check_model(self):
        """Ensure mutual exclusivity between pipeline and unit."""
        has_pipeline = bool(self.pipeline)
        has_unit = bool(self.unit)

        if has_pipeline == has_unit:
            raise ValueError("Exactly one of 'pipeline' or 'unit' must be provided.")

        return self


class AdfProcessIn(BaseModel):
    """
    Input parameters for executing the 'adf_conversion' flow.

    This model defines all the configuration needed to run an ADF conversion script.
    """

    env: FlowEnvArgs = Field(
        title="Flow Environment",
        description="Environment configuration for Prefect flow. Includes identifiers like owner_id.",
    )
    adf_type: str | AdfType = Field(
        title="ADF Type",
        description="Name of the ADF type to generate. Can be a string or AdfType enum.",
    )
    auxiliary_product_to_collection_identifier: list[AuxiliaryProductMapping] = Field(
        title="Auxiliary Product Mapping",
        description=(
            "Mapping of auxiliary product types to collections. "
            "Use '*' as a wildcard to map all other auxiliary products."
        ),
        min_length=1,
    )
    start_datetime: datetime | None = Field(
        default=None,
        title="Start Datetime",
        description="Start datetime for retrieving auxiliary data. ISO format.",
    )
    end_datetime: datetime | None = Field(
        default=None,
        title="End Datetime",
        description="End datetime for retrieving auxiliary data. ISO format.",
    )
    satellite: str | SentinelSatellite | None = Field(
        default=None,
        title="Satellite",
        description="Satellite identifier used in certain queries. Can be a string or SentinelSatellite enum. "
        "Mandatory for the mission-dependent ADF types (orbit files).",
    )
    cql2_filter: dict | None = Field(
        default=None,
        title="CQL2 Filter",
        description="CQL2 filter for retrieving auxiliary data."
        "If provided, start_datetime, end_datetime, and satellite will be ignored for auxiliary data retrieval.",
    )

    @field_validator("adf_type", mode="before")
    @classmethod
    def normalize_adf_type(cls, v):
        """Normalize ADF type to string."""
        return v.value if hasattr(v, "value") else v

    @field_validator("satellite", mode="before")
    @classmethod
    def normalize_satellite_name(cls, v):
        """Normalize satellite name to string."""
        return v.value if hasattr(v, "value") else v


@dataclass
class DprProcessOut:
    """
    Output parameters for the 'dpr-process' flow
    """

    status: bool
    product_identifier: list[Item] = field(default_factory=list)


@dataclass
class DprProcessedItemMetadata:
    """Metadata for a DPR processed item."""

    output_product_id: str
    product_type: str | None
    stac_item: Item


class RetryConfig(BaseModel):
    """
    Args:
        staging_retries: Number of retry attempts for staging operations
        staging_retry_delay: Delay in seconds between retry attempts.
    """

    staging_retries: int = Field(3, description="Number of retry attempts for staging operations.")
    staging_retry_delay: int = Field(60, description="Delay in seconds between retry attempts.")


class ConversionIn(BaseModel):
    """
    Input parameters for the 'convert-safe' Prefect flow, implemented by 'on_demand_conversion'.

    Defines the configuration needed to convert a legacy SAFE product to its EOPF (Zarr)
    counterpart on demand, including the input product, output collection, Dask cluster,
    and output Zarr format.
    """

    env: FlowEnvArgs = Field(
        title="Flow Environment",
        description="Environment configuration for Prefect flow. Includes identifiers like owner_id.",
    )
    stac_input: str | dict = Field(
        title="STAC Input Product",
        description=("Input product for the conversion. Specifies the STAC item or href."),
    )
    generated_product_to_collection_identifier: FlowGeneratedProduct = Field(
        title="Generated Product",
        description=(
            "Generated product. Specifies a name, the product type, and the collection where the output will be stored."
        ),
    )
    dask_cluster_label: str = Field(
        title="Dask Cluster Label",
        description="Label of the Dask cluster to use for SAFE conversion.",
    )
    dask_cluster_instance: str | None = Field(
        default=None,
        title="Dask Cluster Instance",
        description="Optional Dask cluster instance ID used by the DPR conversion service.",
    )
    selected_assets: list[str] | None = Field(
        default=None,
        title="Selected Assets",
        description=("Set of selected asset keys to stage. If not provided, all assets will be converted"),
    )
    zarr_format: Literal[2, 3] = Field(
        default=2,
        title="Zarr format (default: 2)",
        description="Output Zarr format. Defaults to 2 when omitted. ",
    )
