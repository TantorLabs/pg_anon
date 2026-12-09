import uuid
from pathlib import Path

from pg_anon.common.constants import BASE_DIR, LOGS_DIR_NAME
from pg_anon.common.dto import PgAnonResult
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.common.utils import make_run_dir
from pg_anon.dicts.kinds import DictKind
from pg_anon.rest_api.constants import BASE_TEMP_DIR
from pg_anon.rest_api.pydantic_models import DictionaryContent, StatelessRunnerRequest
from pg_anon.rest_api.utils import check_dict_contents, run_pg_anon_worker


class BaseRunner:
    mode: str  # set by subclasses

    def __init__(self, request: StatelessRunnerRequest) -> None:
        self.request = request
        self.operation_id: str = request.operation_id
        self.internal_operation_id = str(uuid.uuid4())
        self.run_dir = Path(make_run_dir(self.internal_operation_id))
        self.log_dir = self.run_dir / LOGS_DIR_NAME
        self.cli_params: list[str] = []
        self.result: PgAnonResult | None = None
        self.base_tmp_dir = BASE_TEMP_DIR / f"{self.operation_id}__{uuid.uuid4()}"
        self._prepare_cli_params()

    def _prepare_db_credentials_cli_params(self) -> None:
        self.cli_params.extend(
            [
                f"--db-host={self.request.db_connection_params.host}",
                f"--db-port={self.request.db_connection_params.port}",
                f"--db-user={self.request.db_connection_params.user_login}",
                f"--db-user-password={self.request.db_connection_params.user_password}",
                f"--db-name={self.request.db_connection_params.db_name}",
            ]
        )

    def _prepare_config(self) -> None:
        config_file_path = BASE_DIR / "config.yml"
        if config_file_path.exists():
            self.cli_params.extend(
                [
                    f"--config={config_file_path!s}",
                ]
            )

    def _prepare_verbosity_cli_params(self) -> None:
        if self.request.log_level:
            self.cli_params.append(f"--verbose={self.request.log_level.value}")

    def _prepare_cli_params(self) -> None:
        self.cli_params = [
            f"--internal-operation-id={self.internal_operation_id}",
        ]
        self._prepare_db_credentials_cli_params()
        self._prepare_config()

    def _request_dicts(self) -> list[tuple[DictKind, list[DictionaryContent] | None]]:
        """Return the kind and the contents of each dictionary option, in the order of the mode."""
        return []

    def check_dicts(self) -> None:
        """Check the dictionaries of the request before the operation connects to the database."""
        check_dict_contents(self._request_dicts())

    async def run(self) -> PgAnonResult:
        """Execute the pg_anon operation in a subprocess and return the result."""
        if not self.mode:
            raise PgAnonError(ErrorCode.UNKNOWN_MODE, "Mode is not set")

        self.result = await run_pg_anon_worker(
            mode=self.mode, operation_id=self.operation_id, cli_run_params=self.cli_params
        )

        if not self.result:
            raise PgAnonError(ErrorCode.OPERATION_FAILED, "Operation not completed successfully")

        return self.result
