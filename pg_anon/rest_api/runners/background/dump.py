from pg_anon.common.enums import AnonMode
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.dicts.kinds import DictKind
from pg_anon.rest_api.enums import DumpMode
from pg_anon.rest_api.pydantic_models import DictionaryContent, DumpRequest
from pg_anon.rest_api.runners.background import BaseRunner
from pg_anon.rest_api.utils import write_dictionary_contents


class DumpRunner(BaseRunner):
    request: DumpRequest  # type narrowing

    def __init__(self, request: DumpRequest) -> None:
        self.mode: str = AnonMode.DUMP.value
        if request.validated_output_path is None:
            raise PgAnonError(
                ErrorCode.INVALID_OUTPUT_DIR,
                "DumpRequest is missing validated_output_path",
            )
        self.full_dump_path: str = request.validated_output_path
        super().__init__(request)
        self._set_mode()

    def _set_mode(self) -> None:
        if self.request.type == DumpMode.FULL:
            self.mode = AnonMode.DUMP.value
        elif self.request.type == DumpMode.STRUCT:
            self.mode = AnonMode.SYNC_STRUCT_DUMP.value
        elif self.request.type == DumpMode.DATA:
            self.mode = AnonMode.SYNC_DATA_DUMP.value

    def _request_dicts(self) -> list[tuple[DictKind, list[DictionaryContent] | None]]:
        return [
            (DictKind.SENS, self.request.sens_dict_contents),
            (DictKind.TABLES, self.request.partial_tables_dict_contents),
            (DictKind.TABLES, self.request.partial_tables_exclude_dict_contents),
        ]

    def _prepare_dictionaries_cli_params(self) -> None:
        input_sens_dict_file_names = list(
            write_dictionary_contents(self.request.sens_dict_contents, self.base_tmp_dir).keys()
        )
        self.cli_params.append(f"--prepared-sens-dict-file={','.join(input_sens_dict_file_names)}")

        if self.request.partial_tables_dict_contents:
            input_partial_tables_dict_file_names = list(
                write_dictionary_contents(self.request.partial_tables_dict_contents, self.base_tmp_dir).keys()
            )
            self.cli_params.append(f"--partial-tables-dict-file={','.join(input_partial_tables_dict_file_names)}")

        if self.request.partial_tables_exclude_dict_contents:
            input_partial_tables_exclude_dict_file_names = list(
                write_dictionary_contents(self.request.partial_tables_exclude_dict_contents, self.base_tmp_dir).keys()
            )
            self.cli_params.append(
                f"--partial-tables-exclude-dict-file={','.join(input_partial_tables_exclude_dict_file_names)}"
            )

        if self.request.schema_names:
            self.cli_params.append(f"--schema-name={','.join(self.request.schema_names)}")

        if self.request.schema_masks:
            self.cli_params.append(f"--schema-mask={','.join(self.request.schema_masks)}")

        if self.request.exclude_schema_names:
            self.cli_params.append(f"--exclude-schema-name={','.join(self.request.exclude_schema_names)}")

        if self.request.exclude_schema_masks:
            self.cli_params.append(f"--exclude-schema-mask={','.join(self.request.exclude_schema_masks)}")

        if self.request.save_dicts:
            self.cli_params.extend(
                [
                    "--save-dicts",
                ]
            )

    def _prepare_dump_path_cli_params(self) -> None:
        self.cli_params.extend(
            [
                f"--output-dir={self.full_dump_path}",
                "--clear-output-dir",
            ]
        )

    def _prepare_parallelization_cli_params(self) -> None:
        if self.request.conn_count:
            self.cli_params.append(f"--db-connections={self.request.conn_count}")

    def _prepare_pg_dump_cli_params(self) -> None:
        if self.request.pg_dump_path:
            self.cli_params.append(f"--pg-dump={self.request.pg_dump_path}")

        if self.request.ignore_privileges:
            self.cli_params.append("--ignore-privileges")

        if self.request.pg_dump_options:
            self.cli_params.append(f"--pg-dump-options={self.request.pg_dump_options}")

        if self.request.allow_fdw_credentials:
            self.cli_params.append("--allow-fdw-credentials")

    def _prepare_cli_params(self) -> None:
        super()._prepare_cli_params()
        self._prepare_dictionaries_cli_params()
        self._prepare_dump_path_cli_params()
        self._prepare_parallelization_cli_params()
        self._prepare_pg_dump_cli_params()
        self._prepare_verbosity_cli_params()
