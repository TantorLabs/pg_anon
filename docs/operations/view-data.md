# 📊 View Data
> [🏠 Home](../../README.md#-operations) | [🔍 Scan](scan.md) | [💾 Dump](dump.md) | [🔬 View Fields](view-fields.md) | [📖 Dict Check](dict.md) | [📚 SQL Functions Library](../sql-functions-library.md)

## Overview

This mode displays masked table data without creating a dump.

The rows are masked in the same way as in the dump:
- A partition uses its own rule merged with the rules of the partitioned tables above it.
- A partitioned table shows the rows of all its partitions, each partition with its own rule. Partitions that the
  dump takes without data (`dictionary_exclude`) give no rows. If all partitions are taken without data, the mode
  stops with the error `TABLE_EXCLUDED`, as for a table taken without data.
- A parent with `INHERITS` shows only its own rows, without the rows of its child tables. The row count also counts
  only its own rows.

The mode shows only the rows that the dump takes: `sql_condition` of the rule leaves other rows out, and `--limit` and
`--offset` page through the rows that are left.

In the REST API the response gives the same rows twice: `rows_before` as they are and `rows_after` masked, row by row.
`total_rows_count` counts the rows that the dump takes, `table_rows_count` counts all rows of the table. See
[API](../api.md#viewdatacontent).

See [Partitioned tables and tables with `INHERITS`](../dicts/sens-dict-schema.md#partitioned-tables-and-tables-with-inherits).

The mode checks its dictionaries before it connects to the database. To check them without a database, use [`pg_anon dict check`](dict.md).

## Prerequisites
- The `anon_funcs` schema with masking functions must already exist. See [init mode](init.md).
- A sensitive dictionary containing data about database fields and their masking rules must be prepared beforehand. See [create-dict (scan) mode](scan.md).

## Run example

```commandline
pg_anon view-data \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=source_db \
    --prepared-sens-dict-file=sens_dict.py \
    --schema-name=public \
    --table-name=users \
    --limit=10 \
    --offset=0
```

---

## Options

### Common pg_anon options:

| Option                         | Required | Description                                                                                      |
|--------------------------------|----------|--------------------------------------------------------------------------------------------------|
| `--config`                     | No       | Path to the config file that can specify `pg_dump` and `pg_restore` utilities. (default: none)   |
| `--verbose`                    | No       | Sets the log verbosity level: `info`, `debug`, `error`. (default: info)                          |
| `--debug`                      | No       | Enables debug mode (equivalent to `--verbose=debug`) and adds extra debug logs. (default: false) |
| `--application-name-suffix`    | No       | Appends a suffix to the database connection name. Useful for automation. (default: none)         |
| `--internal-operation-id`      | No       | Pre-generated operation ID. If not set, a random UUID is generated.                              |
| `--version`                    | No       | Show the version number and exit.                                                                |

### Database configuration options:

| Option               | Required | Description                                                         |
|----------------------|----------|---------------------------------------------------------------------|
| `--db-host`          | Yes      | Database host.                                                      |
| `--db-port`          | No       | Database port.                                                      |
| `--db-name`          | Yes      | Database name.                                                      |
| `--db-user`          | Yes      | Database user.                                                      |
| `--db-user-password` | No       | Database user password.                                             |
| `--db-passfile`      | No       | Path to a file containing the password used for authentication.     |
| `--db-ssl-key-file`  | No       | Path to the client SSL key file for secure connections.             |
| `--db-ssl-cert-file` | No       | Path to the client SSL certificate file.                            |
| `--db-ssl-ca-file`   | No       | Path to the CA certificate used to verify the server’s certificate. |

### View-data mode options:

| Option                      | Required | Description                                                                                                                                                                                                                                       |
|-----------------------------|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `--prepared-sens-dict-file` | Yes      | Input file or comma-separated file list contains [sensitive dictionary](../dicts/sens-dict-schema.md), which was generated by the [create-dict (scan) mode](scan.md) or created manually. If several files are given, the rules of a later file have priority. |
| `--schema-name`             | Yes      | Schema name.                                                                                                                                                                                                                                      |
| `--table-name`              | Yes      | Table name.                                                                                                                                                                                                                                       |
| `--limit`                   | No       | Number of rows to display. (default: 100)                                                                                                                                                                                                         |
| `--offset`                  | No       | Row offset for pagination. (default: 0)                                                                                                                                                                                                           |
| `--json`                    | No       | Outputs results in JSON format instead of a table.                                                                                                                                                                                                |
