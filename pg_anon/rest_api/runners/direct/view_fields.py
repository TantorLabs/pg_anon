from pg_anon.dicts.kinds import DictKind
from pg_anon.modes.view_fields import ViewFieldsMode
from pg_anon.rest_api.pydantic_models import DictionaryContent, ViewFieldsContent
from pg_anon.rest_api.runners.direct.base import DirectRunner
from pg_anon.rest_api.utils import write_dictionary_contents, write_orm_dict_content


class ViewFieldsRunner(DirectRunner):
    def _request_dicts(self) -> list[tuple[DictKind, list[DictionaryContent] | None]]:
        return [(DictKind.SENS, self.request.sens_dict_contents)]

    def _prepare_dictionaries_cli_params(self) -> None:
        self._input_sens_dict_file_names = write_dictionary_contents(self.request.sens_dict_contents, self._temp_dir)
        self.cli_params.append(f"--prepared-sens-dict-file={','.join(self._input_sens_dict_file_names.keys())}")

    def _prepare_filters_cli_params(self) -> None:
        if self.request.schema_name:
            self.cli_params.append(
                f"--schema-name={self.request.schema_name}",
            )

        if self.request.schema_mask:
            self.cli_params.append(
                f"--schema-mask={self.request.schema_mask}",
            )

        if self.request.table_name:
            self.cli_params.append(
                f"--table-name={self.request.table_name}",
            )

        if self.request.table_mask:
            self.cli_params.append(
                f"--table-mask={self.request.table_mask}",
            )

        if self.request.view_only_sensitive_fields:
            self.cli_params.append(
                "--view-only-sensitive-fields",
            )

    def _prepare_orm_dict_cli_params(self) -> None:
        if self.request.orm_dict_content:
            orm_dict_file_name = write_orm_dict_content(self.request.orm_dict_content, self._temp_dir)
            self.cli_params.append(f"--orm-dict-file={orm_dict_file_name}")

    def _prepare_limit_cli_params(self) -> None:
        if self.request.fields_limit_count:
            self.cli_params.append(
                f"--fields-count={self.request.fields_limit_count}",
            )

    def _prepare_json_cli_params(self) -> None:
        self.cli_params.append(
            "--json",
        )

    def _prepare_cli_params(self) -> None:
        self.cli_params = ["view-fields"]
        self._prepare_db_credentials_cli_params()
        self._prepare_dictionaries_cli_params()
        self._prepare_filters_cli_params()
        self._prepare_orm_dict_cli_params()
        self._prepare_limit_cli_params()
        self._prepare_json_cli_params()

    def _init_executor(self) -> None:
        self._executor = ViewFieldsMode(self.context)

    def _format_output(self) -> list[ViewFieldsContent]:
        result = []
        for field in self._executor.fields or []:
            dict_data = None
            if field.dict_file_name is not None and field.dict_file_name != self._executor.empty_data_filler:
                dict_data = self._input_sens_dict_file_names[field.dict_file_name]

            field_rule = None
            if field.rule != self._executor.empty_data_filler:
                field_rule = field.rule

            result.append(
                ViewFieldsContent(
                    schema_name=field.nspname,
                    table_name=field.relname,
                    field_name=field.column_name,
                    type=field.type,
                    dict_data=dict_data,
                    rule=field_rule,
                )
            )

        return result

    async def _run_executor(self) -> list[ViewFieldsContent]:
        await self._executor.run()
        return self._format_output()
