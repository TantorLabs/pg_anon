from pg_anon.dicts.kinds import DictKind
from pg_anon.modes.view_data import ViewDataMode
from pg_anon.rest_api.pydantic_models import DictionaryContent, ViewDataContent
from pg_anon.rest_api.runners.direct.base import DirectRunner
from pg_anon.rest_api.utils import write_dictionary_contents


class ViewDataRunner(DirectRunner):
    def _request_dicts(self) -> list[tuple[DictKind, list[DictionaryContent] | None]]:
        return [(DictKind.SENS, self.request.sens_dict_contents)]

    def _prepare_dictionaries_cli_params(self) -> None:
        file_names = write_dictionary_contents(self.request.sens_dict_contents, self._temp_dir)
        self.cli_params.append(f"--prepared-sens-dict-file={','.join(file_names.keys())}")

    def _prepare_filters_cli_params(self) -> None:
        self.cli_params.append(
            f"--schema-name={self.request.schema_name}",
        )

        self.cli_params.append(
            f"--table-name={self.request.table_name}",
        )

    def _prepare_pagination_cli_params(self) -> None:
        if self.request.limit:
            self.cli_params.append(
                f"--limit={self.request.limit}",
            )

        if self.request.offset:
            self.cli_params.append(
                f"--offset={self.request.offset}",
            )

    def _prepare_json_cli_params(self) -> None:
        self.cli_params.append(
            "--json",
        )

    def _prepare_cli_params(self) -> None:
        self.cli_params = ["view-data"]
        self._prepare_db_credentials_cli_params()
        self._prepare_dictionaries_cli_params()
        self._prepare_filters_cli_params()
        self._prepare_pagination_cli_params()
        self._prepare_json_cli_params()

    def _init_executor(self) -> None:
        self._executor = ViewDataMode(self.context)

    def _format_output(self) -> ViewDataContent:
        def _format_data_to_str(records: list[list[str]]) -> list[list[str]]:
            return [[str(data) for data in record] for record in records]

        rows_before = _format_data_to_str(self._executor.raw_data or [])
        rows_after = _format_data_to_str(self._executor.data or [])

        return ViewDataContent(
            schema_name=self.request.schema_name,
            table_name=self.request.table_name,
            field_names=self._executor.raw_field_names,
            total_rows_count=self._executor.rows_count,
            table_rows_count=self._executor.table_rows_count,
            rows_before=rows_before,
            rows_after=rows_after,
        )

    async def _run_executor(self) -> ViewDataContent:
        await self._executor.run()
        await self._executor.load_rows_counts()
        return self._format_output()
