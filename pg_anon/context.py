import logging
import os
from pathlib import Path

from pg_anon.common.constants import LOGS_DIR_NAME, LOGS_FILE_NAME, SERVER_SETTINGS, TRANSACTIONS_SERVER_SETTINGS
from pg_anon.common.dto import ConnectionParams, RunOptions
from pg_anon.common.enums import AnonMode, VerboseOptions
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.common.utils import exception_handler, filter_db_tables, read_yaml
from pg_anon.dicts.kinds import DictKind
from pg_anon.dicts.literal import ParsedDict
from pg_anon.dicts.meta import make_scan_meta, merge_meta
from pg_anon.dicts.no_sens import merge_no_sens
from pg_anon.dicts.reader import dict_values, DictReader
from pg_anon.dicts.sens import SensDict
from pg_anon.dicts.tables import merge_tables
from pg_anon.logger import get_logger, logger_add_file_handler, logger_set_log_level


class Context:
    @exception_handler
    def __init__(self, options: RunOptions) -> None:
        self.options = options
        self.config = read_yaml(options.config) if options.config else None
        self.pg_version: str = ""
        self.pg_dump: str = options.pg_dump
        self.pg_restore: str = options.pg_restore
        self.validate_limit = "LIMIT 100"
        self.meta_dictionary_obj: dict = {}
        self.sens_dict = SensDict()
        self.metadata: dict | None = None  # for restore process
        self.task_results: dict = {}  # for dump process (key is hash() of SQL query)
        self.total_rows = 0
        self.create_dict_sens_matches: dict = {}  # for create-dict mode
        self.create_dict_no_sens_matches: dict = {}  # for create-dict mode
        self.exclude_schemas: list[str] = []
        self.included_tables_rules: list[dict] = []
        self.excluded_tables_rules: list[dict] = []
        self.tables: list[tuple[str, str]] = []
        self.black_listed_tables: set[tuple[str, str]] = set()
        self.white_listed_tables: set[tuple[str, str]] = set()
        self.extension_table_conditions: dict[tuple[str, str], str] = {}
        self.data_const_constants_min_length: int | None = None
        self._dicts_read = False
        self.setup_logger()

        if not options.db_user_password:
            options.db_user_password = os.environ.get("PGPASSWORD")

        self.server_settings = SERVER_SETTINGS.copy()
        if self.options.application_name_suffix:
            self.server_settings["application_name"] += "_" + self.options.application_name_suffix

        self.connection_params = ConnectionParams(
            host=options.db_host,
            database=options.db_name,
            port=options.db_port,
            user=options.db_user,
            passfile=options.db_passfile,
            password=options.db_user_password,
            ssl_cert_file=options.db_ssl_cert_file,
            ssl_key_file=options.db_ssl_key_file,
            ssl_ca_file=options.db_ssl_ca_file,
        )

    def read_dicts(self) -> None:
        """Read and check all dictionaries of the mode at once; a repeated call does nothing."""
        # PgAnonApp calls it before the connection; a mode run without the app (REST view modes) calls it itself
        if self._dicts_read:
            return

        if self.options.mode == AnonMode.CREATE_DICT:
            self._read_create_dict_dicts()
        elif self.options.mode in (AnonMode.DUMP, AnonMode.SYNC_DATA_DUMP, AnonMode.SYNC_STRUCT_DUMP):
            self._read_dump_dicts()
        elif self.options.mode in (AnonMode.RESTORE, AnonMode.SYNC_DATA_RESTORE, AnonMode.SYNC_STRUCT_RESTORE):
            self._read_restore_dicts()
        elif self.options.mode in (AnonMode.VIEW_FIELDS, AnonMode.VIEW_DATA):
            self._read_view_dicts()
        self._dicts_read = True

    def _read_create_dict_dicts(self) -> None:
        reader = DictReader()
        meta_dicts = reader.read_files(DictKind.META, self.options.meta_dict_files)
        sens_dicts = reader.read_files(DictKind.SENS, self.options.prepared_sens_dict_files)
        no_sens_dicts = reader.read_files(DictKind.NO_SENS, self.options.prepared_no_sens_dict_files)
        reader.raise_problems()

        self._set_meta_dict(dict_values(meta_dicts), dict_values(no_sens_dicts))
        self._set_prepared_dict(sens_dicts)

    def _read_dump_dicts(self) -> None:
        self._require_prepared_dict_files()
        reader = DictReader()
        sens_dicts = reader.read_files(DictKind.SENS, self.options.prepared_sens_dict_files)
        include_dicts = reader.read_files(DictKind.TABLES, self.options.partial_tables_dict_files)
        exclude_dicts = reader.read_files(DictKind.TABLES, self.options.partial_tables_exclude_dict_files)
        reader.raise_problems()

        self._set_prepared_dict(sens_dicts)
        self._set_partial_tables_dicts(dict_values(include_dicts), dict_values(exclude_dicts))

    def _read_restore_dicts(self) -> None:
        reader = DictReader()
        include_dicts = reader.read_files(DictKind.TABLES, self.options.partial_tables_dict_files)
        exclude_dicts = reader.read_files(DictKind.TABLES, self.options.partial_tables_exclude_dict_files)
        reader.raise_problems()

        self._set_partial_tables_dicts(dict_values(include_dicts), dict_values(exclude_dicts))

    def _read_view_dicts(self) -> None:
        self._require_prepared_dict_files()
        reader = DictReader()
        sens_dicts = reader.read_files(DictKind.SENS, self.options.prepared_sens_dict_files)
        reader.raise_problems()

        self._set_prepared_dict(sens_dicts)

    def _require_prepared_dict_files(self) -> None:
        if not self.options.prepared_sens_dict_files:
            raise PgAnonError(ErrorCode.NO_DICT_FILES, "No prepared sens dict files specified")

    def _set_meta_dict(self, meta_dicts: list[dict], no_sens_dicts: list[dict]) -> None:
        self.meta_dictionary_obj = make_scan_meta(merge_meta(meta_dicts), merge_no_sens(no_sens_dicts))
        words = self.meta_dictionary_obj["data_const"]["constants"]["words"]
        if words:
            self.data_const_constants_min_length = min(map(len, words))

    def _set_prepared_dict(self, sens_dicts: list[ParsedDict]) -> None:
        self.sens_dict = SensDict.from_parsed(sens_dicts)

    def _set_partial_tables_dicts(self, include_dicts: list[dict], exclude_dicts: list[dict]) -> None:
        self.included_tables_rules = merge_tables(include_dicts)
        self.excluded_tables_rules = merge_tables(exclude_dicts)

    def set_postgres_version(self, pg_version: str) -> None:
        """Set the PostgreSQL version and resolve pg_dump/pg_restore paths from config."""
        self.pg_version = pg_version
        pg_major_version = int(pg_version.split(".", maxsplit=1)[0])

        if pg_major_version >= 14:  # noqa: PLR2004
            self.server_settings.update(TRANSACTIONS_SERVER_SETTINGS)

        if not self.config:
            return

        utils_versions = self.config.get("pg-utils-versions")
        if not utils_versions:
            return
        pg_utils = utils_versions.get(pg_major_version)
        if not pg_utils:
            pg_utils = utils_versions.get("default")
            if not pg_utils:
                return

        pg_dump = pg_utils.get("pg_dump")
        pg_restore = pg_utils.get("pg_restore")

        if not pg_dump or not pg_restore:
            raise PgAnonError(
                ErrorCode.INVALID_CONFIG, "Config incorrect. Must be specified pg_dump and pg_restore utils paths"
            )

        self.pg_dump = pg_dump
        self.pg_restore = pg_restore

    def setup_logger(self) -> None:
        """Configure the application logger with appropriate level and file handler."""
        log_level = logging.NOTSET

        if self.options.mode not in (AnonMode.VIEW_FIELDS, AnonMode.VIEW_DATA):
            if self.options.verbose == VerboseOptions.DEBUG:
                log_level = logging.DEBUG
            elif self.options.verbose == VerboseOptions.ERROR:
                log_level = logging.ERROR
            elif self.options.verbose == VerboseOptions.INFO:
                log_level = logging.INFO

        log_dir = Path(self.options.run_dir) / LOGS_DIR_NAME

        logger_add_file_handler(log_dir=log_dir, log_file_name=LOGS_FILE_NAME)
        logger_set_log_level(log_level=log_level)
        self.logger = get_logger()

    def set_tables_lists(
        self,
        tables: list[tuple[str, str]],
        ancestors: dict[tuple[str, str], list[tuple[str, str]]] | None = None,
        partition_ancestors: dict[tuple[str, str], list[tuple[str, str]]] | None = None,
    ) -> None:
        """Filter and assign table lists based on inclusion and exclusion rules."""
        self.tables, self.black_listed_tables, self.white_listed_tables = filter_db_tables(
            tables=tables,
            white_list_rules=self.included_tables_rules,
            black_list_rules=self.excluded_tables_rules,
            ancestors=ancestors,
            partition_ancestors=partition_ancestors,
        )
