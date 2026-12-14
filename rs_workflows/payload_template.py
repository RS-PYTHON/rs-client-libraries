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

"""
This file defines the schema for the payload template. The following link has been used to create it
https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/processor-orchestration-guide/triggering-usage.html
The schema is based on Pydantic (standard for schema + validation + autocompletion).
"""

from typing import Any, cast
from uuid import UUID

from pydantic import (  # , Configdict
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    field_validator,
    model_validator,
)

DEFAULT_CLUSTER_CONFIG = cast(
    dict[str, str | int | bool],
    {
        "n_workers": 6,
        "threads_per_worker": 1,
    },
)

DEFAULT_DASK_CONFIG = cast(
    dict[str, str | int | bool],
    {
        "distributed.worker.local_directory": "~/eopf/output",
    },
)


class BasePayloadModel(BaseModel):
    """Base class shared by all the schema models"""

    model_config = ConfigDict(
        # Allow using field names even when aliases are set
        populate_by_name=True,
        # Optional: disable validation errors
        validate_assignment=False,
        arbitrary_types_allowed=True,
        extra="allow",  # ignore unknown fields
    )

    @model_validator(mode="before")
    def fill_defaults(cls, values):  # pylint: disable=no-self-argument
        """Ensure defaults and nested models are properly initialized.
        Thus, when creating any model, the defaults should be written in the payload
        IF not provided and IF a default (except NONE) exists
        """
        if not isinstance(values, dict):
            return values
        # Pydantic v2/v3-safe
        # follow the official Pydantic v2 recommended access pattern
        # https://docs.pydantic.dev/latest/migration/#model-fields
        # https://docs.pydantic.dev/latest/migration/#validator-and-root_validator-are-deprecated
        # So normally this should work in Pydantic v3. But it seems it isn't working in v2
        # NOTE when Pydantic v3 is released, we should be able to use:
        # fields = type(cls).model_fields
        # and then iterate over fields.items() instead of cls.model_fields.items()
        for name, field in cls.model_fields.items():
            # Value missing → set default
            if name not in values:
                values[name] = field.get_default(call_default_factory=True)
                continue

            # Value is explicitly None → also replace with default
            if values[name] is None:
                values[name] = field.get_default(call_default_factory=True)

        return values

    @classmethod
    def _mask_secrets(cls, obj: Any) -> Any:
        if isinstance(obj, SecretStr):
            return "********"

        if isinstance(obj, dict):
            return {k: cls._mask_secrets(v) for k, v in obj.items()}

        if isinstance(obj, list):
            return [cls._mask_secrets(v) for v in obj]

        return obj

    @classmethod
    def _unwrap_secrets(cls, obj: Any) -> Any:
        if isinstance(obj, SecretStr):
            return obj.get_secret_value()

        if isinstance(obj, dict):
            return {k: cls._unwrap_secrets(v) for k, v in obj.items()}

        if isinstance(obj, list):
            return [cls._unwrap_secrets(v) for v in obj]

        return obj

    def dump(self, reveal_secrets: bool = False, **kwargs):
        """Custom dump that:
        - skips None fields by default.
        - skips all unset
        - use the alias for fields by default
        """
        data = self.model_dump(
            by_alias=True,
            exclude_none=True,
            exclude_unset=True,
            serialize_as_any=True,
            **kwargs,
        )
        if reveal_secrets:
            return self._unwrap_secrets(data)

        return self._mask_secrets(data)


# Utility / Common classes


class StorageOptions(BasePayloadModel):
    """Options to access a storage backend"""

    # The field name is excluded to avoid including it in the payload
    # Otherwise, the processor yelds an error when trying to parse the store params
    name: str = Field(exclude=True)
    key: SecretStr
    secret: SecretStr
    client_kwargs: dict[str, SecretStr]
    config_kwargs: dict[str, Any] | None = None
    max_concurrency: int | None = None
    # Other options are extra fields from the storage configuration.


class StoreParams(BasePayloadModel):
    """
    Flexible store params (reader_params or adf_params or writer_params or breakpoints_params)
    representation for payloads
    """

    # Storage is either a simple S3 secret alias
    s3_secret_alias: str | None = None
    # Or a storage options used for s3
    storage_options: StorageOptions | None = None

    # Allow extra fields, copy/pasted from the tasktable
    model_config = ConfigDict(extra="allow")


# Main sections


class GeneralConfiguration(BasePayloadModel):
    """General configuration options for EOConfiguration behavior"""

    triggering__id: str | None = None
    triggering__load_default_logging: bool | None = None
    triggering__use_basic_logging: bool | None = None
    triggering__progress_logging: bool | None = None
    logging__progress_level: str | None = "DEBUG"
    logging__level: str | None = None
    logging__progress_format: str | None = None
    triggering__wait_before_exit: int | None = 10
    triggering__use_datatree: bool | None = None
    triggering__use_default_filename: bool | None = None
    dask__export_graphs: str | None = None
    dask_utils__timeout: int | None = None
    breakpoints__folder: str | None = None
    triggering__create_temporary: bool | None = None
    triggering__temporary_shared: bool | None = None
    triggering__stage_s3_outputs: bool | None = None
    triggering__stage_s3_temporary_prefix: bool | None = None
    triggering__stage_s3_memory_fit_safety_ratio: float | None = None
    triggering__stage_s3_outputs_min_size: int | None = Field(default=None, ge=0)
    triggering__stage_s3_upload_max_concurrency: int | None = Field(default=None, ge=1)
    triggering__validate_run: bool | None = None
    triggering__dry_run: bool | None = None
    triggering__output_generator_consumption: str | None = None
    triggering__validate_mode: str | None = None
    triggering__error_policy: str | None = None
    temporary__folder: str | None = None
    temporary__folder_s3_secret: str | None = None
    temporary__folder_local: str | None = None
    temporary__folder_create_folder: bool | None = None
    # Excluded from serialization: unknown to the processor. True if temporary__folder is a folder of this run, that
    # the flow deletes after the run (see run_temporary_folder in payload_generator)
    autoclean_temporary_folder: bool = Field(default=False, exclude=True)
    triggering__dask_monitor__enabled: bool | None = None
    triggering__dask_monitor__cancel: bool | None = None
    triggering__dask_monitor__cancel_state: str | None = None
    zarr__format: int = 3
    consolidated: bool | None = False


class ExternalModule(BasePayloadModel):
    """Definition of an external module to import dynamically"""

    name: str
    alias: str | None = None
    star_import: bool | None = None
    folder: str | None = None


class Breakpoints(BasePayloadModel):
    """Configuration for debugging breakpoints"""

    activate_all: bool | None = None
    folder: str | None = None
    breakpoints_params: StoreParams | None = None
    ids: list[str] | None = None


class WorkflowStep(BasePayloadModel):
    """Definition of a workflow step (processing unit)"""

    name: str
    active: bool | None = True
    validate_output: bool | None = Field(default=None, alias="validate")
    step: int | None = None
    module: str | None = None
    processing_unit: str | None = None
    inputs: dict[str, str] | None = None
    outputs: dict[str, str] | None = None
    adfs: dict[str, str] | None = None
    parameters: None | (
        dict[
            str,
            (str | int | float | bool | list[int] | list[str] | dict),
        ]
    ) = None


class InputProduct(BasePayloadModel):
    """Definition of an input product in the I/O configuration"""

    id: str
    path: str
    type: str | None = Field(default="file")
    engine: str
    reader_params: StoreParams | None = None
    # Selection of several products in the path folder, only used by EOPF when type is "regex"
    regex: str | None = None
    multiplicity: str | int | None = None
    # STAC self links used for lineage only; never serialized to the EOPF payload.
    source_item_hrefs: list[str] = Field(default_factory=list, exclude=True)

    @field_validator("multiplicity")
    @classmethod
    def validate_multiplicity(cls, v):
        """Validation of multiplicity field"""
        if v is None:
            return v
        if isinstance(v, str) and v not in {"exactly_one", "at_least_one", "more_than_one"}:
            raise ValueError('multiplicity must be "exactly_one", "at_least_one", "more_than_one" or an integer')
        if not isinstance(v, (str, int)):
            raise ValueError("multiplicity must be a string or an integer")
        return v


class OutputProduct(BasePayloadModel):
    """Definition of an output product in the I/O configuration"""

    id: str
    path: str
    engine: str
    writer_params: StoreParams | None = None
    reopen_params: dict[str, Any] | None = None
    type: str | None = Field(default="file")
    apply_eoqc: bool | None = Field(default=False)
    autoclean: bool | None = Field(default=False, exclude=True)
    # Excluded from serialization by default
    # This is because the "final product" concept exists only in the tasktable and
    # is is not recognized by the processor. The processor simply fails if it finds an unknown
    # field in the payload. So we need to exclude this field from the payload, but we want to
    # keep it in the model for internal use in the run_processor task.
    final_product: bool | None = Field(default=True, exclude=True)


class AdfConfig(BasePayloadModel):
    """Definition of an ADF configuration entry"""

    id: str
    path: str | SecretStr
    adf_params: StoreParams | None = None


class IOConfig(BasePayloadModel):
    """Input/output configuration"""

    input_products: list[InputProduct] = []
    output_products: list[OutputProduct] = []
    adfs: list[AdfConfig] = []


class DaskContextParameters(BasePayloadModel):
    """Configuration for the DaskContext"""

    cluster_type: str | None = "local"  # Optional but if not available "address" is mandatory
    address: str | None = None
    cluster_config: dict[str, str | int | bool] | None = DEFAULT_CLUSTER_CONFIG
    client_config: dict[str, str | int | bool] | None = {}
    performance_report_file: str | None = "report.html"


class ContextManager(BasePayloadModel):
    """Configuration for a ContextManager"""

    module: str = "eopf.dask_utils.dask_context_manager"
    context_manager: str = "DaskContext"
    parameters: list[DaskContextParameters]


class EOQCConfig(BasePayloadModel):
    """Configuration for the EOQC processor"""

    config_folder: str | None = Field(default="default")
    parameters: dict[str, str | int | float | bool] | None = Field(default_factory=dict)
    update_attrs: bool | None = Field(default=True)
    report_path: str | None = None
    config_path: str | None = None
    additional_config_folders: list[str] | None = None


# Root payload model


class PayloadSchema(BasePayloadModel):
    """Root payload schema containing all configuration sections"""

    temporary_job_id: UUID | None = Field(default=None, exclude=True)
    temporary_attempt_id: UUID | None = Field(default=None, exclude=True)
    autoclean_workflow_temporary_paths: list[str] = Field(default_factory=list, exclude=True)
    dotenv: list[str] | None = None
    general_configuration: GeneralConfiguration | None = None
    external_modules: list[ExternalModule] | None = None
    breakpoints: Breakpoints | None = None
    workflow: list[WorkflowStep] | None = None
    io: IOConfig | None = None
    context_managers: list[ContextManager] = []
    dask_config: dict[str, str | int | bool] | None = DEFAULT_DASK_CONFIG
    logging: list[str] | None = None
    config: list[str] | None = None
    secret: list[str] | None = None
    eoqc: EOQCConfig | None = None


# Disable validation globally. Do we want this? If yes, uncomment the import of Configdict

# BasePayloadModel.model_config = Configdict(validate_assignment=False, extra='allow', arbitrary_types_allowed=True)
