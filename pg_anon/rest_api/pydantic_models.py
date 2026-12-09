from typing import Any, Self

from pydantic import BaseModel, Field, field_validator, model_validator

from pg_anon.common.enums import VerboseOptions
from pg_anon.dicts.rules import mask_error
from pg_anon.rest_api.enums import DumpMode, RestoreMode, ScanMode


#############################################
# Handbooks
#############################################
class TaskStatus(BaseModel):
    id: int
    title: str


class ScanType(BaseModel):
    title: str


class DumpType(BaseModel):
    title: str


class RestoreType(BaseModel):
    title: str


#############################################
# Stateless | Common
#############################################
class DictProblemModel(BaseModel):
    file: str = Field(description="The file name, or the dictionary name of the request.")
    path: list[str | int] | None = Field(description="Keys and numbers from the root of the dictionary.")
    line: int | None = Field(description="Line of the problem, from 1.")
    column: int | None = Field(description="Column of the problem in characters, from 1.")
    error: str = Field(description="What is wrong.")


class ErrorResponse(BaseModel):
    error_code: str
    message: str
    details: list[DictProblemModel] = Field(
        default_factory=list, description="Problems of the input dictionaries; empty for other errors."
    )


class DbConnectionParams(BaseModel):
    host: str
    port: int
    db_name: str

    user_login: str
    user_password: str


class StatelessRunnerRequest(BaseModel):
    operation_id: str
    db_connection_params: DbConnectionParams
    webhook_status_url: str
    webhook_metadata: Any | None = None  # data what will be sent on webhook "as is"
    webhook_extra_headers: dict[str, str] | None = None
    webhook_verify_ssl: bool = True
    web_debug: bool = False
    log_level: VerboseOptions | None = Field(
        None, description="Log verbosity of the pg_anon run. Defaults to pg_anon's own default (info)."
    )
    conn_count: int | None = Field(None, description="Number of concurrent database connections.")
    proc_conn_count: int | None = Field(None, description="Deprecated alias of conn_count.", deprecated=True)

    @model_validator(mode="before")
    @classmethod
    def apply_deprecated_aliases(cls, data: Any) -> Any:  # noqa: ANN401
        """Accept the pre-1.11 field names, letting the current ones win when both are sent."""
        if isinstance(data, dict) and data.get("conn_count") is None and data.get("proc_conn_count") is not None:
            data["conn_count"] = data["proc_conn_count"]
        return data


class StatelessRunnerResponse(BaseModel):
    operation_id: str
    internal_operation_id: str | None = None
    status_id: int
    status: str
    webhook_metadata: Any | None = None  # data what will be sent on webhook "as is"
    started: str | None = None
    ended: str | None = None
    error: str | None = None
    error_code: str | None = None
    error_details: list[DictProblemModel] | None = Field(
        None, description="Problems of the input dictionaries; empty for other errors, null without an error."
    )
    run_options: dict[str, Any] | None = None


class DictionaryMetadata(BaseModel):
    name: str
    additional_info: str | None = None  # specific data for integrations purposes


class DictionaryContent(DictionaryMetadata):
    content: str


class DictCheckRequest(BaseModel):
    dict_contents: list[DictionaryContent] = Field(min_length=1)


#############################################
# Stateless | Scan
#############################################
class ScanRequest(StatelessRunnerRequest):
    type: ScanMode

    meta_dict_contents: list[DictionaryContent]
    sens_dict_contents: list[DictionaryContent] = Field(default_factory=list)
    no_sens_dict_contents: list[DictionaryContent] = Field(default_factory=list)

    need_no_sens_dict: bool = False
    keep_unmatched_prepared_rules: bool = Field(
        False,
        description="Keep all rules of the sensitive dictionaries as they are, also for tables and fields "
        "that the database does not have",
    )

    depth: int | None = None
    proc_count: int | None = Field(None, description="Deprecated: has no effect.", deprecated=True)
    save_dicts: bool = False


class ScanStatusResponse(StatelessRunnerResponse):
    sens_dict_content: str | None = None
    no_sens_dict_content: str | None = None


#############################################
# Stateless | Dump
#############################################
class DumpRequest(StatelessRunnerRequest):
    type: DumpMode
    sens_dict_contents: list[DictionaryContent]
    partial_tables_dict_contents: list[DictionaryContent] | None = None
    partial_tables_exclude_dict_contents: list[DictionaryContent] | None = None
    schema_names: list[str] | None = None
    schema_masks: list[str] | None = None
    exclude_schema_names: list[str] | None = None
    exclude_schema_masks: list[str] | None = None
    output_path: str
    validated_output_path: str | None = Field(default=None, exclude=True)

    pg_dump_path: str | None = None
    pg_dump_options: str | None = None
    allow_fdw_credentials: bool = False

    proc_count: int | None = Field(None, description="Deprecated: has no effect.", deprecated=True)
    save_dicts: bool = False
    ignore_privileges: bool = False

    @model_validator(mode="after")
    def validate_model(self) -> Self:
        """Validate and resolve the output path."""
        from pg_anon.rest_api.utils import get_full_dump_path  # noqa: PLC0415

        if self.output_path:
            self.validated_output_path = get_full_dump_path(self.output_path)
        return self


class DumpStatusResponse(StatelessRunnerResponse):
    size: int | None = None


class DumpDeleteRequest(BaseModel):
    path: str
    validated_path: str | None = Field(default=None, exclude=True)

    @model_validator(mode="after")
    def validate_model(self) -> Self:
        """Validate and resolve the dump path."""
        from pg_anon.rest_api.utils import get_full_dump_path  # noqa: PLC0415

        if self.path:
            self.validated_path = get_full_dump_path(self.path)
        return self


#############################################
# Stateless | Restore
#############################################
class RestoreRequest(StatelessRunnerRequest):
    type: RestoreMode
    input_path: str
    validated_input_path: str | None = Field(default=None, exclude=True)
    partial_tables_dict_contents: list[DictionaryContent] | None = None
    partial_tables_exclude_dict_contents: list[DictionaryContent] | None = None
    schema_names: list[str] | None = None
    schema_masks: list[str] | None = None
    exclude_schema_names: list[str] | None = None
    exclude_schema_masks: list[str] | None = None
    pg_restore_path: str | None = None
    pg_restore_options: str | None = None
    keep_fdw_user_mappings: bool = False
    drop_custom_check_constr: bool = False
    clean_db: bool = False
    drop_db: bool = False
    save_dicts: bool = False
    ignore_privileges: bool = False

    @model_validator(mode="after")
    def validate_model(self) -> Self:
        """Validate restore options and resolve the input path."""
        from pg_anon.rest_api.utils import get_full_dump_path  # noqa: PLC0415

        if self.clean_db and self.drop_db:
            raise ValueError("Only one of `clean_db` or `drop_db` can be set.")

        if self.input_path:
            self.validated_input_path = get_full_dump_path(self.input_path)

        return self


#############################################
# Stateless | Preview
#############################################
class PreviewSchemasRequest(BaseModel):
    db_connection_params: DbConnectionParams
    schema_filter: str | None = None


class PreviewSchemasResponse(BaseModel):
    status_id: int
    status: str
    content: list[str] | None = None


class PreviewSchemaTablesRequest(BaseModel):
    db_connection_params: DbConnectionParams
    sens_dict_contents: list[DictionaryContent]

    limit: int = 20
    offset: int = 0

    table_filter: str | None = None
    view_only_sensitive_tables: bool = False


class PreviewFieldContent(BaseModel):
    field_name: str
    type: str
    is_sensitive: bool = False
    rule: str | None = None


class PreviewTableContent(BaseModel):
    table_name: str
    is_sensitive: bool
    is_excluded: bool
    fields: list[PreviewFieldContent] | None = None


class PreviewSchemaTablesResponse(BaseModel):
    status_id: int
    status: str
    content: list[PreviewTableContent] | None = None


#############################################
# Stateless | Preview | View fields
#############################################
class ViewFieldsRequest(BaseModel):
    db_connection_params: DbConnectionParams
    sens_dict_contents: list[DictionaryContent]

    schema_name: str | None = None
    schema_mask: str | None = None
    table_name: str | None = None
    table_mask: str | None = None

    view_only_sensitive_fields: bool = False
    fields_limit_count: int | None = None

    orm_dict_content: str | None = None

    @field_validator("schema_mask", "table_mask")
    @classmethod
    def check_mask(cls, value: str | None) -> str | None:
        """Reject a broken regular expression before the request runs; "*" means all names."""
        error = mask_error(value) if value else None
        if error:
            raise ValueError(error)
        return value


class ViewFieldsContent(BaseModel):
    schema_name: str
    table_name: str
    field_name: str
    type: str
    dict_data: DictionaryMetadata | None = None
    rule: str | None = None


class ViewFieldsResponse(BaseModel):
    status_id: int
    status: str
    content: list[ViewFieldsContent] | None = None


#############################################
# Stateless | Preview | View data
#############################################
class ViewDataRequest(BaseModel):
    db_connection_params: DbConnectionParams
    sens_dict_contents: list[DictionaryContent]

    schema_name: str
    table_name: str

    limit: int = 10
    offset: int = 0


class ViewDataContent(BaseModel):
    schema_name: str
    table_name: str
    field_names: list[str]
    total_rows_count: int
    table_rows_count: int
    rows_before: list[list[str]]
    rows_after: list[list[str]]


class ViewDataResponse(BaseModel):
    status_id: int
    status: str
    content: ViewDataContent | None = None


#############################################
# Stateless | Operations
#############################################
class OperationDataResponse(BaseModel):
    run_status: dict[str, Any]
    run_options: dict[str, Any]
    dictionaries: dict[str, Any]
    extra_data: dict[str, Any] | None = None
