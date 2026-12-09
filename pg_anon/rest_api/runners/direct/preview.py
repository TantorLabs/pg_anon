from pg_anon.common.db_utils import create_connection, get_partition_ancestors_map, get_schemas, get_tables_with_fields
from pg_anon.common.dto import ConnectionParams
from pg_anon.common.utils import resolve_table_rule
from pg_anon.dicts.kinds import DictKind
from pg_anon.dicts.sens import SensDict
from pg_anon.rest_api.pydantic_models import (
    PreviewFieldContent,
    PreviewSchemasRequest,
    PreviewSchemaTablesRequest,
    PreviewTableContent,
)
from pg_anon.rest_api.utils import read_dict_contents


class PreviewRunner:
    @classmethod
    async def get_schemas(cls, request: PreviewSchemasRequest) -> list[str]:
        """Retrieve the list of schemas from the database."""
        connection_params = ConnectionParams(
            host=request.db_connection_params.host,
            port=request.db_connection_params.port,
            database=request.db_connection_params.db_name,
            user=request.db_connection_params.user_login,
            password=request.db_connection_params.user_password,
        )

        db_conn = await create_connection(connection_params)
        try:
            schemas = await get_schemas(db_conn, request.schema_filter)
        finally:
            await db_conn.close()

        return schemas

    @staticmethod
    def _prepare_sens_dicts(sens_dict_contents: list) -> SensDict:
        """Read the sensitive dictionaries of the request as the dump reads them."""
        return SensDict.from_parsed(read_dict_contents(DictKind.SENS, sens_dict_contents))

    @classmethod
    async def get_schema_tables(cls, schema: str, request: PreviewSchemaTablesRequest) -> list[PreviewTableContent]:
        """Retrieve tables with fields and sensitivity rules for a given schema."""
        sens_dict_data = cls._prepare_sens_dicts(request.sens_dict_contents)

        connection_params = ConnectionParams(
            host=request.db_connection_params.host,
            port=request.db_connection_params.port,
            database=request.db_connection_params.db_name,
            user=request.db_connection_params.user_login,
            password=request.db_connection_params.user_password,
        )
        data = await get_tables_with_fields(
            schema=schema,
            connection_params=connection_params,
            limit=request.limit,
            offset=request.offset,
            table_filter=request.table_filter,
        )

        table_fields: dict[str, list[tuple[str, str]]] = {}
        for table_name, field_name, field_type in data:
            if table_name not in table_fields:
                table_fields[table_name] = []
            table_fields[table_name].append((field_name, field_type))

        db_conn = await create_connection(connection_params)
        try:
            partition_ancestors = await get_partition_ancestors_map(db_conn, [(schema, name) for name in table_fields])
        finally:
            await db_conn.close()

        result = []
        for table_name, fields in table_fields.items():
            include_rule, is_excluded = resolve_table_rule(
                (schema, table_name),
                sens_dict_data.rules,
                sens_dict_data.excludes,
                partition_ancestors,
            )
            is_sensitive = include_rule is not None

            if request.view_only_sensitive_tables and not is_sensitive:
                continue

            preview_fields = []
            for field_name, field_type in fields:
                field_is_sensitive = False
                field_rule = None

                if include_rule and field_name in include_rule.get("fields", {}):
                    field_is_sensitive = True
                    field_rule = str(include_rule["fields"][field_name])

                preview_fields.append(
                    PreviewFieldContent(
                        field_name=field_name,
                        type=field_type,
                        is_sensitive=field_is_sensitive,
                        rule=field_rule,
                    )
                )

            result.append(
                PreviewTableContent(
                    table_name=table_name,
                    is_sensitive=is_sensitive,
                    is_excluded=is_excluded,
                    fields=preview_fields,
                )
            )

        return result
