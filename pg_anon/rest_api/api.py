import json
from datetime import date, datetime, UTC
from pathlib import Path
from typing import Annotated

from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from pg_anon.common.constants import (
    LOGS_DIR_NAME,
    RUNS_BASE_DIR,
    SAVED_DICTS_INFO_FILE_NAME,
    SAVED_RUN_OPTIONS_FILE_NAME,
    SAVED_RUN_STATUS_FILE_NAME,
)
from pg_anon.common.db_utils import check_db_connection
from pg_anon.common.dto import ConnectionParams
from pg_anon.common.enums import AnonMode
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.common.utils import get_folder_size
from pg_anon.dicts.problems import DictError
from pg_anon.dicts.reader import check_sources
from pg_anon.rest_api.callbacks import dump_callback, restore_callback, scan_callback
from pg_anon.rest_api.dependencies import date_range_filter, get_operation_run_dir
from pg_anon.rest_api.enums import DumpMode, ResponseStatus, RestoreMode, ScanMode
from pg_anon.rest_api.logging_context import setup_rest_api_logging
from pg_anon.rest_api.pydantic_models import (
    DbConnectionParams,
    DictCheckRequest,
    DumpRequest,
    DumpType,
    ErrorResponse,
    PreviewSchemasRequest,
    PreviewSchemasResponse,
    PreviewSchemaTablesRequest,
    PreviewSchemaTablesResponse,
    RestoreRequest,
    RestoreType,
    ScanRequest,
    ScanType,
    TaskStatus,
    ViewDataRequest,
    ViewDataResponse,
    ViewFieldsRequest,
    ViewFieldsResponse,
)
from pg_anon.rest_api.runners.direct import ViewFieldsRunner
from pg_anon.rest_api.runners.direct.preview import PreviewRunner
from pg_anon.rest_api.runners.direct.view_data import ViewDataRunner
from pg_anon.rest_api.utils import content_sources, delete_folder, error_details, read_json_file, read_logs_from_tail

setup_rest_api_logging()

app = FastAPI(title="Stateless web service for pg_anon")


@app.exception_handler(PgAnonError)
async def pganon_error_handler(request: Request, exc: PgAnonError) -> JSONResponse:  # noqa: ARG001
    """Handle PgAnonError exceptions and return a 400 JSON response."""
    return JSONResponse(
        status_code=400,
        content=jsonable_encoder(ErrorResponse(error_code=exc.code, message=exc.message, details=error_details(exc))),
    )


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:  # noqa: ARG001
    """Handle uncaught exceptions and return a 500 JSON response."""
    return JSONResponse(
        status_code=500,
        content=jsonable_encoder(ErrorResponse(error_code=ErrorCode.INTERNAL_ERROR, message=str(exc))),
    )


def generate_openapi_doc_file() -> None:
    """Generate and write the OpenAPI schema to a JSON file."""
    output_path = Path(__file__).parent / "openapi.json"
    with Path.open(output_path, "w") as f:
        json.dump(app.openapi(), f, indent=2)


@app.post(
    "/api/stateless/check_db_connection",
    tags=["Stateless"],
    summary="Check DB connections with credentials",
    description="Check DB connections with credentials",
    status_code=200,
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def db_connection_check(request: DbConnectionParams) -> JSONResponse:
    """Verify database connectivity using the provided credentials."""
    connection_is_ok = await check_db_connection(
        connection_params=ConnectionParams(
            host=request.host,
            port=request.port,
            database=request.db_name,
            user=request.user_login,
            password=request.user_password,
        )
    )

    if not connection_is_ok:
        return JSONResponse(
            status_code=400,
            content=jsonable_encoder(
                ErrorResponse(error_code=ErrorCode.DB_CONNECTION_FAILED, message="Connection is unreachable")
            ),
        )
    return JSONResponse(status_code=200, content={"status": "ok"})


@app.post(
    "/api/stateless/dict/check",
    tags=["Stateless"],
    summary="Check dictionaries without a database",
    description="Check each dictionary on its own. The kind of each dictionary is found by its sections.",
    status_code=200,
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def dict_check(request: DictCheckRequest) -> JSONResponse:
    """Check dictionaries and return all their problems."""
    problems = check_sources(content_sources(request.dict_contents))
    if problems:
        raise DictError(problems)
    return JSONResponse(status_code=200, content={"status": "ok"})


@app.post(
    "/api/stateless/scan",
    tags=["Stateless"],
    summary="Create new scanning operation",
    description="Create new scanning operation",
    status_code=201,
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_scan_start(request: ScanRequest, background_tasks: BackgroundTasks) -> None:
    """Start a scanning operation as a background task."""
    background_tasks.add_task(scan_callback, request)


@app.post(
    "/api/stateless/view-fields",
    tags=["Stateless"],
    summary="Render preview rules by fields",
    description="Rendering of preview rules by fields",
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_view_fields(request: ViewFieldsRequest) -> ViewFieldsResponse:
    """Render a preview of masking rules by database fields."""
    runner = ViewFieldsRunner(request)
    data = await runner.run()

    return ViewFieldsResponse(
        status_id=ResponseStatus.SUCCESS.value, status=ResponseStatus.SUCCESS.name.lower(), content=data
    )


@app.post(
    "/api/stateless/preview",
    tags=["Stateless | Preview"],
    summary="Render preview rules by fields",  # TODO: Update
    description="Rendering of preview rules by fields",  # TODO: Update
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_preview_schemas(request: PreviewSchemasRequest) -> PreviewSchemasResponse:
    """Return a list of database schemas for preview."""
    data = await PreviewRunner.get_schemas(request)

    return PreviewSchemasResponse(
        status_id=ResponseStatus.SUCCESS.value, status=ResponseStatus.SUCCESS.name.lower(), content=data
    )


@app.post(
    "/api/stateless/preview/{schema}",
    tags=["Stateless | Preview"],
    summary="Preview rules by fields",  # TODO: Update
    description="Rendering of preview rules by fields",  # TODO: Update
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_preview_schema_tables(
    schema: str, request: PreviewSchemaTablesRequest
) -> PreviewSchemaTablesResponse:
    """Return tables and their fields for a given schema with sensitivity info."""
    data = await PreviewRunner.get_schema_tables(schema, request)

    return PreviewSchemaTablesResponse(
        status_id=ResponseStatus.SUCCESS.value, status=ResponseStatus.SUCCESS.name.lower(), content=data
    )


@app.post(
    "/api/stateless/view-data",
    tags=["Stateless"],
    summary="Render preview data by rules",
    description="Rendering of preview data by rules",
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_view_data(request: ViewDataRequest) -> ViewDataResponse:
    """Render a preview of masked data for a given table."""
    runner = ViewDataRunner(request)
    data = await runner.run()

    return ViewDataResponse(
        status_id=ResponseStatus.SUCCESS.value, status=ResponseStatus.SUCCESS.name.lower(), content=data
    )


@app.post(
    "/api/stateless/dump",
    tags=["Stateless"],
    summary="Create new dump operation",
    description="Create new dump operation",
    status_code=201,
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_dump_start(request: DumpRequest, background_tasks: BackgroundTasks) -> None:
    """Start a dump operation as a background task."""
    background_tasks.add_task(dump_callback, request)


@app.post(
    "/api/stateless/restore",
    tags=["Stateless"],
    summary="Run restore operation",
    description="Run restore operation",
    status_code=201,
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def stateless_restore_start(request: RestoreRequest, background_tasks: BackgroundTasks) -> None:
    """Start a restore operation as a background task."""
    background_tasks.add_task(restore_callback, request)


#############################################
# Operations
#############################################


@app.get(
    "/operation",
    tags=["Operations"],
    summary="List of operations",
)
async def stateless_operations_list(  # noqa: C901
    filters: Annotated[dict[str, date | None], Depends(date_range_filter)],
) -> list[str]:  # noqa: C901
    """List saved operations, optionally filtered by date range."""
    date_before = filters["date_before"]
    date_after = filters["date_after"]

    operations: list[str] = []

    if not RUNS_BASE_DIR.exists():
        return operations

    for year_dir in RUNS_BASE_DIR.iterdir():
        if not year_dir.is_dir() or not year_dir.name.isdigit():
            continue

        for month_dir in sorted(year_dir.iterdir()):
            if not month_dir.is_dir() or not month_dir.name.isdigit():
                continue

            for day_dir in sorted(month_dir.iterdir()):
                if not day_dir.is_dir() or not day_dir.name.isdigit():
                    continue

                try:
                    run_date = date(int(year_dir.name), int(month_dir.name), int(day_dir.name))
                except ValueError:
                    continue

                if date_after and run_date < date_after:
                    continue
                if date_before and run_date > date_before:
                    continue

                # Return only operations run with "--save-dict"
                operations.extend(
                    str(operation_dir.relative_to(RUNS_BASE_DIR))
                    for operation_dir in day_dir.iterdir()
                    if (operation_dir / SAVED_DICTS_INFO_FILE_NAME).exists()
                )

    return operations


@app.get(
    "/operation/{internal_operation_id}",
    tags=["Operations"],
    summary="Operation details",
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Operation run directory not found"},
    },
)
async def stateless_operation_data(operation_run_dir: Annotated[Path, Depends(get_operation_run_dir)]) -> dict:
    """Return detailed information about a specific operation run."""
    saved_dicts_info_file_path = operation_run_dir / SAVED_DICTS_INFO_FILE_NAME
    run_options_file_path = operation_run_dir / SAVED_RUN_OPTIONS_FILE_NAME
    run_status_file_path = operation_run_dir / SAVED_RUN_STATUS_FILE_NAME

    if not (saved_dicts_info_file_path.exists() and run_options_file_path.exists() and run_status_file_path.exists()):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Operation run directory have a wrong structure",
        )

    run_options_data = read_json_file(run_options_file_path)
    run_status_data = read_json_file(run_status_file_path)
    saved_dicts_info_data = read_json_file(saved_dicts_info_file_path)

    operation_status = ResponseStatus.SUCCESS if run_status_data["result_code"] == "done" else ResponseStatus.ERROR
    extra_data = None
    if run_options_data["mode"] in (
        AnonMode.DUMP.value,
        AnonMode.SYNC_DATA_DUMP.value,
        AnonMode.SYNC_STRUCT_DUMP.value,
    ):
        extra_data = {"dump_size": get_folder_size(run_options_data["output_dir"])}

    return {
        "run_status": {
            "status_id": operation_status.value,
            "status": operation_status.name.lower(),
            "started": datetime.fromtimestamp(float(run_status_data["started"]), tz=UTC)
            .replace(microsecond=0)
            .isoformat(),
            "ended": datetime.fromtimestamp(float(run_status_data["ended"]), tz=UTC).replace(microsecond=0).isoformat(),
        },
        "run_options": run_options_data,
        "dictionaries": saved_dicts_info_data,
        "extra_data": extra_data,
    }


@app.get(
    "/operation/{internal_operation_id}/logs",
    tags=["Operations"],
    summary="Logs of operation",
)
async def stateless_operation_logs(
    operation_run_dir: Annotated[Path, Depends(get_operation_run_dir)],
    tail_lines: Annotated[int, Query(gt=0, description="Number of log lines to read from the end of the file")] = 1000,
) -> list[str]:
    """Return the tail of log files for a specific operation."""
    logs_file_path = operation_run_dir / LOGS_DIR_NAME
    return read_logs_from_tail(logs_file_path, tail_lines)


@app.delete(
    "/operation/{internal_operation_id}",
    tags=["Operations"],
    summary="Delete operation data",
    description="Delete operation data",
    status_code=204,
    responses={
        "400": {"model": ErrorResponse},
        "500": {"model": ErrorResponse},
    },
)
async def remove_operation(
    background_tasks: BackgroundTasks, operation_run_dir: Annotated[Path, Depends(get_operation_run_dir)]
) -> None:
    """Delete operation data and associated dump files in the background."""
    run_options_file_path = operation_run_dir / SAVED_RUN_OPTIONS_FILE_NAME
    run_options_data = read_json_file(run_options_file_path)

    if run_options_data["mode"] in (
        AnonMode.DUMP.value,
        AnonMode.SYNC_DATA_DUMP.value,
        AnonMode.SYNC_STRUCT_DUMP.value,
    ):
        dump_path = Path(run_options_data["output_dir"])
        background_tasks.add_task(delete_folder, dump_path)
    background_tasks.add_task(delete_folder, operation_run_dir)


#############################################
# Handbooks
#############################################


@app.get(
    "/handbook/task-statuses",
    tags=["Handbooks"],
    summary="List of task statuses",
)
async def task_statuses() -> list[TaskStatus]:
    """Return the list of available task statuses."""
    return [TaskStatus(id=s.value, title=s.name.lower()) for s in ResponseStatus]


@app.get(
    "/handbook/dump-types",
    tags=["Handbooks"],
    summary="List of dump types",
)
async def dump_types() -> list[DumpType]:
    """Return the list of available dump types."""
    return [DumpType(title=t.value) for t in DumpMode]


@app.get(
    "/handbook/restore-types",
    tags=["Handbooks"],
    summary="List of restore types",
)
async def restore_types() -> list[RestoreType]:
    """Return the list of available restore types."""
    return [RestoreType(title=t.value) for t in RestoreMode]


@app.get(
    "/handbook/scan-types",
    tags=["Handbooks"],
    summary="List of scan types",
)
async def scan_types() -> list[ScanType]:
    """Return the list of available scan types."""
    return [ScanType(title=t.value) for t in ScanMode]
