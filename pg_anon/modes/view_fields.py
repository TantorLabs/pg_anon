import json
import re
from pathlib import Path

from prettytable import PrettyTable, TableStyle

from pg_anon.common.db_utils import create_connection, get_partition_ancestors_map, get_scan_fields_list
from pg_anon.common.dto import FieldInfo
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.common.utils import find_field_rule, resolve_table_rule
from pg_anon.context import Context

ORM_SCHEMA_KEY = "schema"
ORM_TABLE_NAME_KEY = "table_name"
ORM_TABLE_ALIAS_KEY = "table_alias"
ORM_FIELDS_KEY = "fields"


def _normalize_orm_name(name: str) -> str:
    """Normalize a DB/ORM identifier for case-insensitive lookup."""
    return name.lower()


def _orm_table_key(schema: str, table_name: str) -> str:
    """Build a normalized schema-qualified key for the ORM index."""
    return f"{_normalize_orm_name(schema)}.{_normalize_orm_name(table_name)}"


def _build_orm_index(orm_data: list) -> dict[str, tuple[str, dict[str, str]]]:
    """Build a lookup index from the ORM structure file data."""
    if not isinstance(orm_data, list):
        raise PgAnonError(
            ErrorCode.INVALID_DICT_FILE,
            "ORM dict file must contain a JSON list of table descriptors",
        )

    index: dict[str, tuple[str, dict[str, str]]] = {}
    for table_data in orm_data:
        if not isinstance(table_data, dict):
            raise PgAnonError(ErrorCode.INVALID_DICT_FILE, "Each ORM dict entry must be a JSON object")

        schema = table_data.get(ORM_SCHEMA_KEY)
        table_name = table_data.get(ORM_TABLE_NAME_KEY)
        if not schema or not table_name:
            raise PgAnonError(
                ErrorCode.INVALID_DICT_FILE,
                f"Each ORM dict entry must contain non-empty '{ORM_SCHEMA_KEY}' and '{ORM_TABLE_NAME_KEY}'",
            )
        if not isinstance(schema, str) or not isinstance(table_name, str):
            raise PgAnonError(
                ErrorCode.INVALID_DICT_FILE,
                f"'{ORM_SCHEMA_KEY}' and '{ORM_TABLE_NAME_KEY}' must be strings",
            )

        orm_fields_data = table_data.get(ORM_FIELDS_KEY)
        if orm_fields_data is None:
            orm_fields_data = {}
        if not isinstance(orm_fields_data, dict):
            raise PgAnonError(
                ErrorCode.INVALID_DICT_FILE,
                f"'{ORM_FIELDS_KEY}' of an ORM dict entry must be a JSON object",
            )

        fields = {_normalize_orm_name(field_key): field_alias for field_key, field_alias in orm_fields_data.items()}
        index[_orm_table_key(schema, table_name)] = (table_data.get(ORM_TABLE_ALIAS_KEY, ""), fields)

    return index


def _load_orm_index(orm_dict_file: str) -> dict[str, tuple[str, dict[str, str]]]:
    """Read the ORM structure JSON file and build the lookup index."""
    orm_dict_path = Path(orm_dict_file)
    if not orm_dict_path.is_file():
        raise PgAnonError(ErrorCode.INVALID_PATH, f"ORM dict file is not found: {orm_dict_file}")

    try:
        with orm_dict_path.open(encoding="utf-8-sig") as orm_dict_io:
            orm_data = json.load(orm_dict_io)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise PgAnonError(ErrorCode.INVALID_DICT_FILE, f"Failed to parse ORM dict file {orm_dict_file}: {exc}") from exc

    return _build_orm_index(orm_data)


def _apply_orm_names(fields: list[FieldInfo], orm_index: dict[str, tuple[str, dict[str, str]]]) -> None:
    """Replace SQL table/field names with ORM aliases in-place.

    Matching is schema-qualified and case-insensitive. Names absent from the
    index (or mapped to an empty alias) keep their SQL names.
    """
    for field in fields:
        orm_table = orm_index.get(_orm_table_key(field.nspname, field.relname))
        if orm_table is None:
            continue
        table_alias, orm_fields = orm_table
        if table_alias:
            field.relname = table_alias
        field_alias = orm_fields.get(_normalize_orm_name(field.column_name))
        if field_alias:
            field.column_name = field_alias


class ViewFieldsMode:
    _large_output_hint_threshold: int = 1000

    def __init__(self, context: Context) -> None:
        self.context = context
        self._output_fields_limit: int | None = context.options.fields_count
        self.fields: list[FieldInfo] | None = None
        self.table: PrettyTable | None = None
        self.json: str | None = None
        self.fields_cut_by_limits: bool = False
        self.empty_data_filler: str = "---"
        self._orm_index: dict[str, tuple[str, dict[str, str]]] | None = None
        self._partition_ancestors: dict[tuple[str, str], list[tuple[str, str]]] = {}

    def _fits_filters(self, field: FieldInfo) -> bool:
        """Schema and table both fit; within one part the name or the mask is enough, as in the dump filters."""
        schema_fits = self._name_fits(field.nspname, self.context.options.schema_name, self.context.options.schema_mask)
        table_fits = self._name_fits(field.relname, self.context.options.table_name, self.context.options.table_mask)
        return schema_fits and table_fits

    @staticmethod
    def _name_fits(name: str, filter_name: str | None, filter_mask: str | None) -> bool:
        """One part of the filter: not given, the exact name, or the regular expression ("*" means all names)."""
        if not filter_name and not filter_mask:
            return True
        if name == filter_name:
            return True
        if not filter_mask:
            return False
        return filter_mask == "*" or re.search(filter_mask, name) is not None

    async def _get_fields_for_view(self) -> list[FieldInfo]:
        """Get scanning fields for view mode."""
        fields_list = await get_scan_fields_list(
            connection_params=self.context.connection_params,
            server_settings=self.context.server_settings,
        )

        result = []
        for field in fields_list:
            field_info = FieldInfo(**field)
            if self._fits_filters(field_info):
                result.append(field_info)

        return result

    def _notice_large_output(self) -> None:
        if self.context.options.json:
            return
        if self._output_fields_limit is not None:
            return

        output_count = len(self.fields or [])
        if output_count <= self._large_output_hint_threshold:
            return

        print(
            f"{output_count} fields shown."
            f" Use --fields-count to limit the output, or --json for machine-readable output."
        )

    async def _load_partition_ancestors(self) -> None:
        tables = list(dict.fromkeys((field.nspname, field.relname) for field in self.fields or []))
        connection = await create_connection(
            self.context.connection_params, server_settings=self.context.server_settings
        )
        try:
            self._partition_ancestors = await get_partition_ancestors_map(connection, tables)
        finally:
            await connection.close()

    def _prepare_fields_for_view(self) -> None:
        fields_with_find_rules = []
        table_rules: dict[tuple[str, str], tuple[dict | None, bool]] = {}

        for field in (self.fields or []).copy():
            table = (field.nspname, field.relname)
            if table not in table_rules:
                table_rules[table] = resolve_table_rule(
                    table,
                    self.context.sens_dict.rules,
                    self.context.sens_dict.excludes,
                    self._partition_ancestors,
                )
            include_rule, excluded = table_rules[table]

            if excluded:
                continue

            if include_rule and field.column_name in include_rule.get("fields", {}):
                field.rule = include_rule["fields"][field.column_name]
                field.dict_file_name = self._file_of_field(field)
                fields_with_find_rules.append(field)
                continue

            if not self.context.options.view_only_sensitive_fields:
                field.rule = self.empty_data_filler
                field.dict_file_name = self.empty_data_filler
                fields_with_find_rules.append(field)

        self.fields = fields_with_find_rules

    def _file_of_field(self, field: FieldInfo) -> str:
        """The file of the rule that gives the function of the field."""
        rule = find_field_rule(
            (field.nspname, field.relname),
            field.column_name,
            self.context.sens_dict.rules,
            self._partition_ancestors,
        )
        if rule is None:
            raise PgAnonError(ErrorCode.INTERNAL_ERROR, f"No rule gives the function of the field {field.column_name}")
        return self.context.sens_dict.field_file(rule, field.column_name)

    def _prepare_table(self) -> None:
        self.table = PrettyTable(
            [
                "schema",
                "table",
                "field",
                "type",
                "dict_file_name",
                "rule",
            ],
            align="l",
        )
        self.table.set_style(TableStyle.SINGLE_BORDER)

        for field in self.fields or []:
            self.table.add_row(
                [
                    field.nspname,
                    field.relname,
                    field.column_name,
                    field.type,
                    field.dict_file_name,
                    field.rule,
                ]
            )

    def _prepare_json(self) -> None:
        self.json = json.dumps(
            [
                {
                    "schema": field.nspname,
                    "table": field.relname,
                    "field": field.column_name,
                    "type": field.type,
                    "dict_file_name": field.dict_file_name,
                    "rule": field.rule,
                }
                for field in self.fields or []
            ],
            ensure_ascii=False,
        )

    def _apply_output_limit(self) -> None:
        if self._output_fields_limit is None or not self.fields:
            return

        if len(self.fields) > self._output_fields_limit:
            self.fields = self.fields[: self._output_fields_limit]
            self.fields_cut_by_limits = True

    async def _output_fields(self) -> None:
        self.fields = await self._get_fields_for_view()
        if self.fields:
            await self._load_partition_ancestors()
            self._prepare_fields_for_view()

            self._apply_output_limit()
            if self._orm_index:
                _apply_orm_names(self.fields, self._orm_index)

        if self.context.options.json:
            self._prepare_json()
            print(self.json)
        else:
            self._prepare_table()
            print(self.table)
            self._notice_large_output()

    async def run(self) -> None:
        """Run the view_fields mode to display table field details."""
        self.context.logger.info("-------------> Started view_fields mode")

        if self._output_fields_limit is not None and self._output_fields_limit < 1:
            raise PgAnonError(ErrorCode.INVALID_LIMIT, "Fields count must be greater than zero!")
        self.context.read_dicts()
        if self.context.options.orm_dict_file:
            self._orm_index = _load_orm_index(self.context.options.orm_dict_file)
        await self._output_fields()

        self.context.logger.info("<------------- Finished view_fields mode")
