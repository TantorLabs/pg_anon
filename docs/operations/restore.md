# Restore
> [🏠 Home](../../README.md#-operations) | [💾 Dump](dump.md) | [📖 Dict Check](dict.md) | [🛠️ Debugging](../debugging.md) | [🛡️ Security](../security.md) | [📑 Tables dictionary](../dicts/tables-dictionary.md) 

## Overview

This mode restores a masked backup created using pg_anon in the [dump mode](dump.md). 

> ⚠️ **Note**
> 
> Only backups created with `pg_anon` can be restored. Backups created with `pg_dump` **cannot** be restored.

Extensions are created before the structure — see [Extensions](../how-it-works.md#extensions).

The restore checks its dictionaries before it connects to the database. To check them without a database, use [`pg_anon dict check`](dict.md).

Before loading data, `pg_anon` checks that all required tables exist in the target database.
If a table is missing, the restore stops before any data is loaded.

---

## Full restore (`restore`) mode
Restores both the database structure and data. 

### Prerequisites
- Dump or [partial dump](dump.md#create-partial-dump) created by pg_anon in [full dump (`dump`) mode](dump.md#full-dump-dump-mode).
- The target database must be empty, or the `--clean-db` / `--drop-db` options can be used.

Some foreign keys may be created as `NOT VALID` or not created: see [Foreign keys](#foreign-keys).

### Run example
```commandline
pg_anon restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=path/to/my_full_dump \
    --verbose=debug
```

---

## Structure restore (`sync-struct-restore`) mode
Restores only the database structure.

### Prerequisites
- Dump or [partial dump](dump.md#create-partial-dump) created in modes:
  - [Full dump (`dump`) mode](dump.md#full-dump-dump-mode)
  - [Structure dump (`sync-struct-dump`) mode](dump.md#structure-dump-sync-struct-dump-mode)
- The target database must be empty, or the `--clean-db` / `--drop-db` options can be used.

### Run example
```commandline
pg_anon sync-struct-restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=path/to/my_sync_struct_dump \
    --verbose=debug
```

---

## Data restore (`sync-data-restore`) mode
Restores data only.

### Prerequisites
- Dump or [partial dump](dump.md#create-partial-dump) created in modes:
  - [Full dump (`dump`) mode](dump.md#full-dump-dump-mode)
  - [Data dump (`sync-data-dump`) mode](dump.md#data-dump-sync-data-dump-mode)
- The target database must already contain the required schema for restoring data.

If a sequence of the dump is not in the target, its value is not set, and the log shows a warning.

Foreign keys of the target are not checked against the loaded rows: see [Foreign keys](#foreign-keys).

### Run example
```commandline
pg_anon sync-data-restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=path/to/my_sync_data_dump \
    --verbose=debug
```

---

## Restore into an existing database

With `--clean-db`, `pg_anon` uses `pg_restore --clean --if-exists` to replace objects from the dump.
It keeps existing schemas, including their owners, permissions and comments. It creates missing schemas.
Extra tables are allowed, even in the same schema.

> **Warning:** When `--clean-db` replaces a partitioned table, PostgreSQL drops all its partitions,
> including those you excluded or those missing from the dump. To keep their data, exclude the parent table.

Back up the target before you start. A failed restore can leave tables empty or without indexes.

`sync-data-restore` only loads data and does not clean the target.

---

## Create partial restore:

Partial restores are used to restore only part of a backup, excluding certain tables if needed.

Partial restore can be run in all restore modes:
- [Full restore (`restore`) mode](#full-restore-restore-mode)
- [Structure restore (`sync-struct-restore`) mode](#structure-restore-sync-struct-restore-mode)
- [Data restore (`sync-data-restore`) mode](#data-restore-sync-data-restore-mode)

Partial restores use a tables dictionary containing a list of tables.  
This dictionary can act as either a whitelist (only listed tables are restored) or a blacklist (listed tables are excluded).
See [tables dictionary](../dicts/tables-dictionary.md).

- An empty whitelist (`{"tables": []}`) restores all tables and writes the warning
  `The list of tables to include is empty: all tables are restored.`
- Partitions follow their partitioned table. For tables with `INHERITS`, the whitelist and the blacklist work in
  different ways. See [Parent and child tables](../dicts/tables-dictionary.md#parent-and-child-tables).
- Objects that depend on a left-out table are not restored: for example, views, foreign keys of other tables and
  functions that use its row type.
- A function that reads a left-out table only in its body text is restored, and it fails when you call it.
  PostgreSQL does not see this dependency.
- If a kept table needs a left-out table, for example as a column type, the restore stops with the error
  `EXCLUDED_TABLE_DEPENDENCY`. Leave out the dependent table too, or keep the table it needs.
- Foreign keys to a table that lost some rows: see [Foreign keys](#foreign-keys).

### Run example
#### Restore only need tables (whitelist)
```commandline
pg_anon restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=partial_dump_white_list \
    --partial-tables-dict-file=include_tables.py
```

#### Restore all tables without some specified tables (blacklist)
```commandline
pg_anon restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=partial_dump_black_list \
    --partial-tables-exclude-dict-file=exclude_tables.py
```

#### Restore only specified tables with excluding some of them (whitelist + blacklist)
```commandline
pg_anon restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=partial_dump_white_list_and_black_list \
    --partial-tables-dict-file=include_tables.py \
    --partial-tables-exclude-dict-file=exclude_tables.py
```

---

## Exclude schemas:

Schema options work on restore [as on dump](dump.md#exclude-schemas), in all restore modes. An excluded
schema, its objects and its data are not restored. Foreign keys and views of other schemas that refer to it
are not restored either.

> ⚠️ **Note**
>
> If a table of a kept schema uses a type from an excluded schema, or is a partition or a child of a table
> there, the restore stops with the error `EXCLUDED_SCHEMA_DEPENDENCY`. Exclude these tables too, or keep the schema.

### Run example
```commandline
pg_anon restore \
    --db-host=127.0.0.1 \
    --db-user=postgres \
    --db-user-password=postgres \
    --db-name=target_db \
    --input-dir=full_dump \
    --exclude-schema-name=audit
```

---

## Foreign keys

In all restore modes, data is loaded with foreign key checks turned off.

`restore` creates foreign keys after the data is loaded. A key can point to a table that does not have all its rows
in the dump:

- the table has no data in the dump, for example, it is in `dictionary_exclude`;
- some partitions of the table are left out;
- the table is dumped with `sql_condition`.

Then the rows may not match the key, and `pg_anon` creates such a key in this order:

1. As usual. If all rows match, it is a usual checked key.
2. If the server does not accept it, as `NOT VALID`: the server checks only new rows. The log shows a warning.
3. If the server does not accept this too, the key is not created. The log shows a warning.

What to do:

- `NOT VALID` key: load the missing rows, then run `ALTER TABLE ... VALIDATE CONSTRAINT ...`.
- Key that is not created: make the rows of the two tables match, then create the key by hand.

PostgreSQL 11–17 cannot create a `NOT VALID` foreign key on a partitioned table. So if the rows do not match, such
a key is not created. On PostgreSQL 18 it is created as `NOT VALID`.

`sync-data-restore` loads data into tables that already have their keys, and does not check these keys again. The
loaded rows may not match them. The log shows a warning with the number of such keys. To check a key without changes
in the database, add a copy of it in a transaction and roll it back:

```sql
BEGIN;
ALTER TABLE app.orders ADD CONSTRAINT orders_client_fk_check
    FOREIGN KEY (client_id) REFERENCES app.clients (id);
ROLLBACK;
```

If the rows do not match, `ALTER TABLE` fails and shows the first row that does not match.

---

## Options

### Common pg_anon options:

| Option                          | Required | Description                                                                                      |
|---------------------------------|----------|--------------------------------------------------------------------------------------------------|
| `--config`                      | No       | Path to the config file that can specify `pg_dump` and `pg_restore` utilities. (default: none)   |
| `--db-connections`              | No       | Number of concurrent database connections, also passed to `pg_restore` as `-j`. (default: 4)     |
| `--verbose`                     | No       | Sets the log verbosity level: `info`, `debug`, `error`. (default: info)                          |
| `--debug`                       | No       | Enables debug mode (equivalent to `--verbose=debug`) and adds extra debug logs. (default: false) |
| `--application-name-suffix`     | No       | Appends a suffix to the database connection name. Useful for automation. (default: none)         |
| `--internal-operation-id`       | No       | Pre-generated operation ID. If not set, a random UUID is generated.                              |
| `--version`                     | No       | Show the version number and exit.                                                                |

### Database configuration options:

| Option                | Required | Description                                                         |
|-----------------------|----------|---------------------------------------------------------------------|
| `--db-host`           | Yes      | Database host.                                                      |
| `--db-port`           | No       | Database port.                                                      |
| `--db-name`           | Yes      | Database name.                                                      |
| `--db-user`           | Yes      | Database user.                                                      |
| `--db-user-password`  | No       | Database user password.                                             |
| `--db-passfile`       | No       | Path to a file containing the password used for authentication.     |
| `--db-ssl-key-file`   | No       | Path to the client SSL key file for secure connections.             |
| `--db-ssl-cert-file`  | No       | Path to the client SSL certificate file.                            |
| `--db-ssl-ca-file`    | No       | Path to the CA certificate used to verify the server’s certificate. |

### Restore mode options:

| Option                               | Required | Description                                                                                                                                                                                                                                          |
|--------------------------------------|----------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `--input-dir`                        | Yes      | Path to the directory containing dump files created in dump mode.                                                                                                                                                                                    |
| `--partial-tables-dict-file`         | No       | Input file or comma-separated file list contains [tables dictionary](../dicts/tables-dictionary.md) to restore only the listed tables. All tables **not listed** in these files will be excluded. These files must be prepared manually (acts as a whitelist). With several files, the order of files does not matter: the tables of all files count. |
| `--partial-tables-exclude-dict-file` | No       | Input file or comma-separated file list contains [tables dictionary](../dicts/tables-dictionary.md) to exclude the listed tables from the restore. All tables **listed** in these files will be excluded. These files must be prepared manually (acts as a blacklist). With several files, the order of files does not matter: the tables of all files count. |
| `--schema-name`                      | No       | One schema name or a comma-separated list to keep in the restore. Other schemas are left out. See [Exclude schemas](#exclude-schemas). |
| `--schema-mask`                      | No       | One regular expression or a comma-separated list to select the schemas to keep in the restore. See [Exclude schemas](#exclude-schemas). |
| `--exclude-schema-name`              | No       | One schema name or a comma-separated list to leave out of the restore. See [Exclude schemas](#exclude-schemas). |
| `--exclude-schema-mask`              | No       | One regular expression or a comma-separated list to select the schemas to leave out of the restore. See [Exclude schemas](#exclude-schemas). |
| `--disable-checks`                   | No       | Disable pre-flight checks: PostgreSQL version compatibility and available database connections. Does **not** disable the empty-target and extra-tables safety checks. (default: false)                                                                                                                                                                                 |
| `--seq-init-by-max-value`            | No       | Initialize sequences based on maximum values. Otherwise, the sequences will be initialized based on the values of the source database.                                                                                                               |
| `--drop-custom-check-constr`         | No       | Drops all CHECK constraints that contain user-defined procedures to avoid performance degradation during data loading.                                                                                                                               |
| `--pg-restore`                       | No       | Path to the `pg_restore` Postgres tool (default `/usr/bin/pg_restore`).                                                                                                                                                                                                              |
| `--pg-restore-options`               | No       | Additional options passed to `pg_restore` as is, at your own risk. Example: `"--no-comments --no-table-access-method"`. See [Options for pg_restore](#options-for-pg_restore). |
| `--keep-fdw-user-mappings`           | No       | Restore FDW `USER MAPPING` entries instead of stripping them; stripped by default. See [Security](../security.md#foreign-data-wrappers-fdw). (default: false)                                                                                         |
| `--clean-db`                         | No       | Replaces objects from the dump and keeps existing schemas. See [Restore into an existing database](#restore-into-an-existing-database). Mutually exclusive with `--drop-db`. |
| `--drop-db`                          | No       | Drop the target database before restore. Not available in sync-data-restore. Mutually exclusive with `--clean-db`.                                                                                                                                                                           |
| `--ignore-privileges`                | No       | Ignore privileges from source db.                                                                                                                                                                                                                    |
| `--save-dicts`                       | No       | Duplicate all input dictionaries into the operation's run directory under `pg_anon_runs`. Useful for debugging or integration purposes.                                                                                                                                              |

### Options for pg_restore

`--pg-restore-options` are passed to `pg_restore` as is, at your own risk. They change only how the structure is
restored: `pg_anon` loads the data itself. If you change the list of restored objects with them, the structure and
the data may not match. To choose schemas and tables, use schema options and tables dictionaries.
The `sync-data-restore` mode does not run `pg_restore`, so the options have no effect there.
