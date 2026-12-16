from typing import TYPE_CHECKING

from pg_anon.common.enums import AnonMode
from pg_anon.dicts.kinds import DictKind
from pg_anon.rest_api.enums import ScanMode
from pg_anon.rest_api.pydantic_models import DictionaryContent, ScanRequest
from pg_anon.rest_api.runners.background import BaseRunner
from pg_anon.rest_api.utils import write_dictionary_contents

if TYPE_CHECKING:
    from pathlib import Path


class ScanRunner(BaseRunner):
    request: ScanRequest  # type narrowing

    def __init__(self, request: ScanRequest) -> None:
        self.mode: str = AnonMode.CREATE_DICT.value
        self.output_sens_dict_file_name: str | Path = ""
        self.output_no_sens_dict_file_name: str | Path | None = None
        super().__init__(request)

    def _request_dicts(self) -> list[tuple[DictKind, list[DictionaryContent] | None]]:
        return [
            (DictKind.META, self.request.meta_dict_contents),
            (DictKind.SENS, self.request.sens_dict_contents),
            (DictKind.NO_SENS, self.request.no_sens_dict_contents),
        ]

    def _prepare_dictionaries_cli_params(self) -> None:
        input_meta_dict_file_names = list(
            write_dictionary_contents(self.request.meta_dict_contents, self.base_tmp_dir).keys()
        )

        input_sens_dict_file_names = None
        if self.request.sens_dict_contents:
            input_sens_dict_file_names = list(
                write_dictionary_contents(self.request.sens_dict_contents, self.base_tmp_dir).keys()
            )

        input_no_sens_dict_file_names = None
        if self.request.no_sens_dict_contents:
            input_no_sens_dict_file_names = list(
                write_dictionary_contents(self.request.no_sens_dict_contents, self.base_tmp_dir).keys()
            )

        self.output_sens_dict_file_name = self.base_tmp_dir / "output_sens_dict.py"

        self.cli_params.extend(
            [
                f"--meta-dict-file={','.join(input_meta_dict_file_names)}",
                f"--output-sens-dict-file={self.output_sens_dict_file_name}",
            ]
        )

        if self.request.need_no_sens_dict:
            self.output_no_sens_dict_file_name = self.base_tmp_dir / "output_no_sens_dict.py"
            self.cli_params.append(
                f"--output-no-sens-dict-file={self.output_no_sens_dict_file_name}",
            )

        if input_sens_dict_file_names:
            self.cli_params.append(f"--prepared-sens-dict-file={','.join(input_sens_dict_file_names)}")

        if input_no_sens_dict_file_names:
            self.cli_params.append(f"--prepared-no-sens-dict-file={','.join(input_no_sens_dict_file_names)}")

        if self.request.keep_unmatched_prepared_rules:
            self.cli_params.append("--keep-unmatched-prepared-rules")

        if self.request.save_dicts:
            self.cli_params.extend(
                [
                    "--save-dicts",
                ]
            )

    def _prepare_parallelization_cli_params(self) -> None:
        if self.request.conn_count:
            self.cli_params.append(f"--db-connections={self.request.conn_count}")

    def _prepare_scan_mode_cli_params(self) -> None:
        if self.request.type == ScanMode.PARTIAL and self.request.depth:
            self.cli_params.extend(
                [
                    f"--scan-mode={ScanMode.PARTIAL.value}",
                    f"--scan-partial-rows={self.request.depth}",
                ]
            )
        else:
            self.cli_params.append(f"--scan-mode={ScanMode.FULL.value}")

    def _prepare_cli_params(self) -> None:
        super()._prepare_cli_params()
        self._prepare_dictionaries_cli_params()
        self._prepare_parallelization_cli_params()
        self._prepare_scan_mode_cli_params()
        self._prepare_verbosity_cli_params()
