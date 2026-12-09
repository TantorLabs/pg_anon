import asyncio
import json
import logging
import multiprocessing
import queue as std_queue
import shutil
import tempfile
from collections import deque
from pathlib import Path

import aioprocessing

from pg_anon.cli import run_pg_anon
from pg_anon.common.constants import QUEUE_POLL_TIMEOUT
from pg_anon.common.dto import PgAnonResult
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.common.utils import simple_slugify, validate_exists_mode
from pg_anon.dicts.kinds import DictKind
from pg_anon.dicts.literal import ParsedDict
from pg_anon.dicts.problems import DictError
from pg_anon.dicts.reader import DictReader
from pg_anon.dicts.source import DictSource, source_from_content
from pg_anon.rest_api.constants import DUMP_STORAGE_BASE_DIR, SUBPROCESS_TERMINATE_TIMEOUT
from pg_anon.rest_api.pydantic_models import DictionaryContent, DictionaryMetadata

logger = logging.getLogger(__name__)


def get_full_dump_path(dump_path: str) -> str:
    """Resolve and validate a dump path against the storage base directory."""
    full_dump_path = Path(DUMP_STORAGE_BASE_DIR / dump_path.lstrip("/")).resolve()
    if not str(full_dump_path).startswith(str(DUMP_STORAGE_BASE_DIR)) or full_dump_path == DUMP_STORAGE_BASE_DIR:
        raise PgAnonError(ErrorCode.INVALID_PATH, f"Invalid path: {dump_path}")

    return str(full_dump_path)


def content_sources(contents: list[DictionaryContent] | None) -> list[DictSource]:
    """Dictionaries of a request to read; problems name them by "name" from the request."""
    return [source_from_content(item.name, item.content) for item in contents or []]


def read_dict_contents(kind: DictKind, contents: list[DictionaryContent] | None) -> list[ParsedDict]:
    """Read the dictionaries of one request option; raise DictError with all their problems."""
    reader = DictReader()
    parsed = reader.read(kind, content_sources(contents))
    reader.raise_problems()
    return parsed


def check_dict_contents(groups: list[tuple[DictKind, list[DictionaryContent] | None]]) -> None:
    """Check the dictionaries of a request, each option with its kind; raise DictError with all problems."""
    reader = DictReader()
    for kind, contents in groups:
        reader.read(kind, content_sources(contents))
    reader.raise_problems()


def write_dictionary_contents(
    dictionary_contents: list[DictionaryContent], base_dir: Path
) -> dict[str, DictionaryMetadata]:
    """Write dictionary contents to files and return a mapping of paths to metadata."""
    file_names = {}
    base_dir.mkdir(parents=True, exist_ok=True)

    for dictionary_content in dictionary_contents:
        file_name = _free_file_name(base_dir, simple_slugify(dictionary_content.name))
        file_name.write_text(dictionary_content.content, encoding="utf-8")

        file_names[str(file_name)] = DictionaryMetadata(
            name=dictionary_content.name,
            additional_info=dictionary_content.additional_info,
        )

    return file_names


def _free_file_name(base_dir: Path, stem: str) -> Path:
    """A file name not taken yet in the folder: sens-a.py, then sens-a-2.py, sens-a-3.py."""
    # different names may give one stem ("Sens A" and "sens.a"), and lists of one request share the folder
    file_name = base_dir / f"{stem}.py"
    number = 2
    while file_name.exists():
        file_name = base_dir / f"{stem}-{number}.py"
        number += 1
    return file_name


def make_request_temp_dir(base_dir: Path) -> Path:
    """Create the temporary folder of one request, so that requests at the same time do not share files."""
    base_dir.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(dir=base_dir))


def write_orm_dict_content(orm_dict_content: str, base_dir: Path) -> str:
    """Write the ORM structure JSON content to a file and return its path."""
    base_dir.mkdir(parents=True, exist_ok=True)
    file_name = base_dir / "orm_dict.json"
    file_name.write_text(orm_dict_content, encoding="utf-8")

    return str(file_name)


def read_dictionary_contents(file_path: str | Path) -> str:
    """Read and return the full text content of a dictionary file."""
    with Path(file_path).open() as dictionary_file:
        return dictionary_file.read()


def read_json_file(file_path: str | Path) -> dict:
    """Read and parse a JSON file into a dictionary."""
    with Path(file_path).open() as file:
        return json.loads(file.read())


def read_logs_from_tail(logs_path: str | Path, lines_count: int) -> list[str]:
    """Read the last N lines from rotated log files in a directory."""

    def log_sort_key(file_path: Path) -> int:
        parts = file_path.name.split(".")
        try:
            return int(parts[-1])
        except ValueError:
            return 0

    log_files = sorted(Path(logs_path).glob("*"), key=log_sort_key)

    result_lines: deque[str] = deque(maxlen=lines_count)
    block_size = 1024
    for log_file in log_files:
        if len(result_lines) >= lines_count:
            break
        buffer = bytearray()

        with log_file.open("rb") as f:
            f.seek(0, 2)
            pointer = f.tell()

            while pointer > 0 and len(result_lines) < lines_count:
                read_size = min(block_size, pointer)
                pointer -= read_size
                f.seek(pointer)
                buffer[:0] = f.read(read_size)
                log_lines = buffer.split(b"\n")
                for idx, line in enumerate(reversed(log_lines[1:])):
                    if idx == 0 and line == b"":
                        continue

                    result_lines.appendleft(line.decode("utf-8", errors="replace"))
                    if len(result_lines) >= lines_count:
                        break

                buffer = log_lines[0]

            if buffer and len(result_lines) < lines_count:
                result_lines.appendleft(buffer.decode("utf-8", errors="replace"))

    return list(result_lines)


def delete_folder(folder_path: Path) -> None:
    """Recursively delete a folder and log the result."""
    try:
        shutil.rmtree(folder_path)
    except Exception:
        logger.exception("Error deleting folder %s", folder_path)
    else:
        logger.info("Folder %s deleted successfully", folder_path)


def run_pg_anon_subprocess_wrapper(queue: aioprocessing.AioQueue, cli_run_params: list[str]) -> None:
    """Run pg_anon in a subprocess event loop and put the result into a queue."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        # Выполняем асинхронную функцию внутри нового event loop
        result = loop.run_until_complete(run_pg_anon(cli_run_params))
        queue.put(result)
    except Exception as ex:
        failed_result = PgAnonResult()
        failed_result.fail(ex)
        queue.put(failed_result)
    finally:
        queue.put(None)  # Завершаем процесс
        queue.close()
        loop.close()


async def _terminate_subprocess(p: aioprocessing.AioProcess) -> None:
    if not p.is_alive():
        return

    p.terminate()
    try:
        await asyncio.wait_for(p.coro_join(), timeout=SUBPROCESS_TERMINATE_TIMEOUT)
    except TimeoutError:
        p.kill()
        await p.coro_join()


def _ensure_spawn_start_method() -> None:
    if multiprocessing.get_start_method(allow_none=True) != "spawn":
        multiprocessing.set_start_method("spawn", force=True)


async def run_pg_anon_worker(mode: str, operation_id: str, cli_run_params: list[str]) -> PgAnonResult:
    """Spawn a pg_anon worker process and await its result via an async queue."""
    if not validate_exists_mode(mode):
        raise PgAnonError(ErrorCode.UNKNOWN_MODE, f"Invalid mode: {mode}")

    application_name_suffix = f"worker__{mode}__{operation_id}"
    cli_run_params.append(f"--application-name-suffix={application_name_suffix}")

    _ensure_spawn_start_method()
    result_queue = aioprocessing.AioQueue()

    p = aioprocessing.AioProcess(
        name=f"pg_anon_{application_name_suffix}",
        target=run_pg_anon_subprocess_wrapper,
        args=(result_queue, [mode, *cli_run_params]),
    )
    p.start()

    result: PgAnonResult | None = None
    try:
        while True:
            try:
                coro_result = await result_queue.coro_get(timeout=QUEUE_POLL_TIMEOUT)
            except std_queue.Empty:
                if not p.is_alive():
                    raise PgAnonError(
                        ErrorCode.OPERATION_FAILED,
                        f"pg_anon worker process terminated unexpectedly (exit code: {p.exitcode})",
                    ) from None
                continue

            if coro_result is None:
                break
            result = coro_result
        await p.coro_join()
    except BaseException:
        await _terminate_subprocess(p)
        raise

    if result is None:
        raise PgAnonError(ErrorCode.OPERATION_FAILED, "Worker process completed without producing a result")

    return result


def normalize_headers(headers: dict[str, str] | None) -> dict[str, str] | None:
    """Normalize header keys to lowercase and ensure content-type is set."""
    if not headers:
        return None

    headers = {k.lower(): v for k, v in headers.items()}
    headers.setdefault("content-type", "application/json")
    return headers


def error_details(exc: Exception) -> list[dict]:
    """Problems of the input dictionaries for an error answer; empty for other errors."""
    if isinstance(exc, DictError):
        return [problem.to_dict() for problem in exc.problems]
    return []
