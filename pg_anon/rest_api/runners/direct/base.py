import shutil
from typing import Any

from pg_anon.cli import build_run_options
from pg_anon.common.db_utils import require_anon_utils_db_schema
from pg_anon.context import Context
from pg_anon.dicts.kinds import DictKind
from pg_anon.rest_api.constants import BASE_TEMP_DIR
from pg_anon.rest_api.pydantic_models import DictionaryContent
from pg_anon.rest_api.utils import check_dict_contents, make_request_temp_dir


class DirectRunner:
    """Base of the runners that run a mode inside the request: it owns the temporary folder of the request."""

    def __init__(self, request: Any) -> None:  # noqa: ANN401
        self.request = request
        self.cli_params: list[str] = []
        self._temp_dir = make_request_temp_dir(BASE_TEMP_DIR)
        try:
            # problems name the dictionaries of the request, not the temporary files
            check_dict_contents(self._request_dicts())
            self._prepare_cli_params()
            self._init_context()
            self._init_executor()
        except BaseException:
            self._remove_temp_dir()
            raise

    def _remove_temp_dir(self) -> None:
        shutil.rmtree(self._temp_dir, ignore_errors=True)

    def _request_dicts(self) -> list[tuple[DictKind, list[DictionaryContent] | None]]:
        """Return the kind and the contents of each dictionary option of the request."""
        raise NotImplementedError

    def _prepare_cli_params(self) -> None:
        raise NotImplementedError

    def _init_executor(self) -> None:
        raise NotImplementedError

    async def _run_executor(self) -> Any:  # noqa: ANN401
        """Run the mode and return the result of the runner."""
        raise NotImplementedError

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

    def _init_context(self) -> None:
        options = build_run_options(self.cli_params)
        self.context = Context(options)

    async def run(self) -> Any:  # noqa: ANN401
        """Check the database, run the mode, and remove the temporary folder at the end."""
        try:
            await require_anon_utils_db_schema(
                connection_params=self.context.connection_params, server_settings=self.context.server_settings
            )
            return await self._run_executor()
        finally:
            self._remove_temp_dir()
