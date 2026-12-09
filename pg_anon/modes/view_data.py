import json

from prettytable import PrettyTable, TableStyle

from pg_anon.common.db_utils import (
    create_connection,
    get_fields_list,
    get_legacy_inheritance_parents,
    get_partition_ancestors_map,
    get_partition_leaves,
    get_rows_count,
    get_view_data_count_query,
    get_view_data_query,
    raw_value_alias,
    ViewDataSource,
)
from pg_anon.common.errors import ErrorCode, PgAnonError
from pg_anon.common.utils import resolve_table_rule
from pg_anon.context import Context


class ViewDataMode:
    def __init__(self, context: Context) -> None:
        self.context = context
        self._limit: int = context.options.limit or 0
        self._offset: int = context.options.offset or 0
        self._schema_name: str = context.options.schema_name or ""
        self._table_name: str = context.options.table_name or ""
        self.table_rule: dict | None = None
        self._excluded: bool = False
        self._inherits_parents: set[tuple[str, str]] = set()
        self._leaves: list[tuple[str, str]] = []
        self._partition_ancestors: dict[tuple[str, str], list[tuple[str, str]]] = {}
        self._partitions: list[ViewDataSource] = []
        self._sources: list[ViewDataSource] = []
        self._fields_list: list = []
        self.raw_field_names: list[str] = []
        self.field_names: list[str] = []
        self.rows_count: int = 0
        self.table_rows_count: int = 0
        self.query: str = ""
        self.data: list[list[str]] = []
        self.raw_data: list[list[str]] = []
        self.table: PrettyTable | None = None
        self.json: str | None = None

    async def _get_fields_for_view(self) -> None:
        """Fill the field names of the table and mark the masked ones with "*"."""
        if self.raw_field_names is None:
            self.raw_field_names = []
        if self.field_names is None:
            self.field_names = []

        masked_fields = set()
        for rule in [self.table_rule, *(partition.rule for partition in self._partitions)]:
            if rule:
                masked_fields.update(rule.get("fields", {}))

        for field in self._fields_list:
            # the dump does not copy generated-always columns, so the view does not show them either
            if field["is_generated"] == "ALWAYS":
                continue

            field_name = field["column_name"]
            self.raw_field_names.append(field_name)

            if field_name in masked_fields:
                self.field_names.append("* " + field_name)
            else:
                self.field_names.append(field_name)

    async def _load_rows(self) -> None:
        """Load the rows of the page: masked into `data`, the same rows as they are into `raw_data`."""
        db_conn = await create_connection(self.context.connection_params, server_settings=self.context.server_settings)
        try:
            records = await db_conn.fetch(self.query)
        finally:
            await db_conn.close()

        raw_aliases = [raw_value_alias(i) for i in range(len(self.raw_field_names))]
        self.data = [[record[name] for name in self.raw_field_names] for record in records]
        self.raw_data = [[record[alias] for alias in raw_aliases] for record in records]

    async def load_rows_counts(self) -> None:
        """Count the rows that the dump takes (`rows_count`) and all rows of the table (`table_rows_count`)."""
        db_conn = await create_connection(self.context.connection_params, server_settings=self.context.server_settings)
        try:
            self.rows_count = await db_conn.fetchval(get_view_data_count_query(self._sources))
        finally:
            await db_conn.close()
        self.table_rows_count = await get_rows_count(
            connection_params=self.context.connection_params,
            server_settings=self.context.server_settings,
            schema_name=self._schema_name,
            table_name=self._table_name,
            only=(self._schema_name, self._table_name) in self._inherits_parents,
        )

    def _prepare_table(self) -> None:
        self.table = PrettyTable(self.field_names)
        self.table.set_style(TableStyle.SINGLE_BORDER)
        for row in self.data or []:
            self.table.add_row(row)

    def _prepare_json(self) -> None:
        field_names = self.field_names or []
        result: dict[str, list[str]] = {field: [] for field in field_names}

        for field_values in self.data or []:
            for field, value in zip(field_names, field_values, strict=False):
                result[field].append(value)

        self.json = json.dumps(result, default=str, ensure_ascii=False)

    async def _output_fields(self) -> None:
        await self._get_fields_for_view()
        await self._load_rows()

        if self.context.options.json:
            self._prepare_json()
            print(self.json)
        else:
            self._prepare_table()
            print(self.table)

    async def _load_fields(self) -> None:
        """Load the columns of the table; stop when the table does not exist."""
        self._fields_list = await get_fields_list(
            connection_params=self.context.connection_params,
            server_settings=self.context.server_settings,
            table_schema=self._schema_name,
            table_name=self._table_name,
        )
        if not self._fields_list:
            raise PgAnonError(
                ErrorCode.TABLE_NOT_FOUND, f'Table "{self._schema_name}.{self._table_name}" hasn\'t exists!'
            )

    async def _load_table_tree(self) -> None:
        """Load the leaf partitions and the tables above them, or the INHERITS parents when there are no partitions."""
        table = (self._schema_name, self._table_name)
        connection = await create_connection(
            self.context.connection_params, server_settings=self.context.server_settings
        )
        try:
            self._leaves = await get_partition_leaves(connection, *table)
            self._partition_ancestors = await get_partition_ancestors_map(connection, [table, *self._leaves])
        finally:
            await connection.close()

        if not self._leaves:
            self._inherits_parents = await get_legacy_inheritance_parents(
                connection_params=self.context.connection_params,
                server_settings=self.context.server_settings,
            )

    def _choose_rules(self) -> None:
        """Choose the rule of the table, or of each leaf partition when the table is partitioned."""
        sens = self.context.sens_dict
        if self._leaves:
            for leaf in self._leaves:
                leaf_rule, leaf_excluded = resolve_table_rule(
                    leaf, sens.rules, sens.excludes, self._partition_ancestors
                )
                if not leaf_excluded:
                    self._partitions.append(ViewDataSource(*leaf, leaf_rule))
            self._excluded = not self._partitions
        else:
            table = (self._schema_name, self._table_name)
            self.table_rule, self._excluded = resolve_table_rule(
                table, sens.rules, sens.excludes, self._partition_ancestors
            )

    def _prepare_query(self) -> None:
        if self._excluded:
            raise PgAnonError(ErrorCode.TABLE_EXCLUDED, f'Table "{self._schema_name}.{self._table_name}" excluded!')

        if self._partitions:
            self._sources = self._partitions
        else:
            table = (self._schema_name, self._table_name)
            self._sources = [ViewDataSource(*table, self.table_rule, only=table in self._inherits_parents)]
        self.query = (
            get_view_data_query(self._fields_list, self._sources) + f" LIMIT {self._limit} OFFSET {self._offset}"
        )

    async def run(self) -> None:
        """Run the view_data mode to display anonymized table rows."""
        self.context.logger.info("-------------> Started view_data mode")

        if self._limit < 1:
            raise PgAnonError(ErrorCode.INVALID_LIMIT, "Processing fields limit must be greater than zero!")
        if self._offset < 0:
            raise PgAnonError(
                ErrorCode.INVALID_OFFSET, "Processing fields offset must be greater than zero or equals to zero!"
            )

        self.context.read_dicts()
        await self._load_fields()
        await self._load_table_tree()
        self._choose_rules()
        self._prepare_query()
        await self._output_fields()

        self.context.logger.info("<------------- Finished view_data mode")
