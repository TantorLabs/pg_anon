# 🔌 API
> [🏠 Home](../README.md#-documentation-index) | [💽 Installation & Configuration](installation-and-configuring.md) | [⚙️ How it works](how-it-works.md) | [💬 FAQ](faq.md) 

### 📘 API Overview
| Operation Endpoints                                                                                   |
|-------------------------------------------------------------------------------------------------------|
| [Check DB connection](#check-db-connection)                                                           |
| [Check dictionaries](#check-dictionaries)                                                             |
| [Run create-dict (scan) operation](#run-create-dict-scan-operation)                                   |
| [Display database fields with masking rules](#display-database-fields-with-masking-rules) |
| [Display database schemas only for preview](#display-database-schemas-only-for-preview)               |
| [Display database tables with fields for preview](#display-database-tables-with-fields-for-preview)   |
| [Display table with masked data](#display-table-with-masked-data)                       |
| [Run dump operation](#run-dump-operation)                                                             |
| [Run restore operation](#run-restore-operation)                                                       |

| Integration Endpoints                           |
|-------------------------------------------------|
| [Operations list](#operations-list)             |
| [Operation details](#operation-details)         |
| [Delete operation data](#delete-operation-data) |
| [Operation logs](#operation-logs)               |

---

## Operation Endpoints

### Check DB connection
```http request
POST /api/stateless/check_db_connection
```

#### Description
Checks whether pg_anon can connect to the specified database.

If the connection is successful, the endpoint returns status code `200`.

#### 📦 Check DB connection request body schema
| Field         | Type    | Required | Description             |
|---------------|---------|----------|-------------------------|
| host          | string  | Yes      | Database host.          |
| port          | integer | Yes      | Database port.          |
| db_name       | string  | Yes      | Database name.          |
| user_login    | string  | Yes      | Database username.      |
| user_password | string  | Yes      | Database user password. |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/check_db_connection \
-H "Content-Type: application/json" \
-d '{
  "host": "localhost",
  "port": "5432",
  "db_name":  "source_db",
  "user_login": "postgres",
  "user_password":  "postgres"
}'
```

#### ✅ Responses
| Status Code  | Description           | Component                                   |
|--------------|-----------------------|---------------------------------------------|
| `200`        | Database is reachable | -                                           |
| `400`        | Bad Request           | [ErrorResponse](#errorresponse)             |
| `500`        | Internal Server Error | [ErrorResponse](#errorresponse)             |
| `422`        | Validation Error      | [HTTPValidationError](#httpvalidationerror) |

---

### Check dictionaries
```http request
POST /api/stateless/dict/check
```

#### Description
Checks dictionaries without a database, the same way as [`pg_anon dict check`](operations/dict.md). Each dictionary
is checked on its own, and its kind comes from its sections.

#### 📦 Check dictionaries request body schema
| Field         | Type                                             | Required | Description                          |
|---------------|--------------------------------------------------|----------|--------------------------------------|
| dict_contents | array of [DictionaryContent](#dictionarycontent) | Yes      | Dictionaries to check, at least one. |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/dict/check \
-H "Content-Type: application/json" \
-d '{
  "dict_contents": [
    {"name": "editor.py", "content": "{\"dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"feilds\": {\"email\": \"md5(email)\"}}]}"}
  ]
}'
```

Response `200`:
```json
{"status": "ok"}
```

Response `400`:
```json
{
  "error_code": "INVALID_DICT_FILE",
  "message": "Dictionaries have 1 error:\nERROR editor.py:1:56 dictionary[0].feilds: Unknown key \"feilds\". Allowed keys: \"schema\", \"table\", \"fields\", \"sql_condition\".",
  "details": [
    {"file": "editor.py", "path": ["dictionary", 0, "feilds"], "line": 1, "column": 56,
     "error": "Unknown key \"feilds\". Allowed keys: \"schema\", \"table\", \"fields\", \"sql_condition\"."}
  ]
}
```

#### ✅ Responses
| Status Code | Description                                     | Component                                   |
|-------------|-------------------------------------------------|---------------------------------------------|
| `200`       | No problems: `{"status": "ok"}`                 | -                                           |
| `400`       | The dictionaries have problems                  | [ErrorResponse](#errorresponse)             |
| `500`       | Internal Server Error                           | [ErrorResponse](#errorresponse)             |
| `422`       | Validation Error, also an empty `dict_contents` | [HTTPValidationError](#httpvalidationerror) |

---

### Run create-dict (scan) operation
```http request
POST /api/stateless/scan
```

#### Description
Runs pg_anon in [create-dict (scan) mode](operations/scan.md) in the background.

**Operation lifecycle:**
1. The client calls this endpoint.
2. The API returns one of the following status codes:
   - `201` — the scan operation has been successfully started.
   - `400` or `422` — the request is invalid; the operation is not started.
3. The service sends a webhook request with status `in_progress` to the `webhook_status_url`. The payload format is described in the [scan webhook request](#scan-webhook-request-schema) schema
4. The operation executes in the background.
5. If an error occurs during processing, the service sends a webhook request with status `error`.
6. If the operation completes successfully, the service sends a webhook request with status `success`.

#### 📦 Scan request body schema
| Field                 | Type                                              | Required | Description                                                                                                                                                  |
|-----------------------|---------------------------------------------------|----------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| operation_id          | string                                            | Yes      | External operation ID. Accepts any string. Returned unchanged in webhook requests.                                                                           |
| db_connection_params  | [db connection params](#dbconnectionparams)       | Yes      | Source database connection credentials.                                                                                                                      |
| webhook_status_url    | string                                            | Yes      | Callback URL that receives POST requests in the format described in the [scan webhook request schema](#scan-webhook-request-schema).                         |
| webhook_metadata      | Any                                               | No       | Arbitrary metadata payload. Sent unchanged in webhook requests.                                                                                              |
| webhook_extra_headers | JSON                                              | No       | Additional HTTP headers added to webhook requests. Useful for integration, e.g., to include an `Authorization` header.                                       |
| webhook_verify_ssl    | boolean                                           | No       | Enables or disables SSL certificate verification for webhook requests.                                                                                       |
| web_debug             | boolean                                           | No       | Enables writing webhook logs to the operation's log file in the `pg_anon_runs/` directory. Default: `false`.                                                 |
| save_dicts            | boolean                                           | No       | Saves all input and output dictionaries into the `pg_anon_runs/` directory. Useful for debugging or integration. Default: `false`.                           |
| type                  | string                                            | Yes      | Defines the scan mode: `full` or `partial`.                                                                                              |
| depth                 | integer                                           | No       | Maximum number of table rows used for partial scan. Applies only when `type = partial`. Default: `10000`.                                                    |
| meta_dict_contents    | array of [dictionary content](#dictionarycontent) | Yes      | Contents of the [meta dictionary](dicts/meta-dict-schema.md), defining rules for scanning fields.                                                            |
| sens_dict_contents    | array of [dictionary content](#dictionarycontent) | No       | Contents of the [sensitive dictionary](dicts/sens-dict-schema.md). Used to improve scan performance.                                                         |
| no_sens_dict_contents | array of [dictionary content](#dictionarycontent) | No       | Contents of the [non-sensitive dictionary](dicts/non-sens-dict-schema.md). Used to improve scan performance.                                                 |
| need_no_sens_dict     | boolean                                           | No       | If `true`, generates a [non-sensitive dictionary](dicts/non-sens-dict-schema.md) and returns it in the `no_sens_dict_contents` field of the webhook payload. |
| keep_unmatched_prepared_rules | boolean                                   | No       | If `true`, the result keeps all rules of `sens_dict_contents` as they are, also rules for tables and fields that the database does not have (for example, tables that you will create later). Default: `false`, such rules and fields are removed. |
| conn_count            | integer                                           | No       | Number of concurrent database connections. Default: `4`.                                                                                                     |
| log_level             | string                                            | No       | Log verbosity of the pg_anon run: `info`, `debug` or `error`. Default: `info`.                                                                                |
| proc_conn_count       | integer                                           | No       | **Deprecated**, use `conn_count`. Still accepted; ignored when `conn_count` is also sent.                                                                     |
| proc_count            | integer                                           | No       | **Deprecated**. Still accepted, but has no effect.                                                                                                           |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/scan \
-H "Content-Type: application/json" \
-d '{
  "operation_id": "my-uniq-scan-id-0001",
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "webhook_status_url": "https://my-service/pg-anon-result-processor",
  "webhook_metadata": {"extra_field_1": "extra_data", "extra_field_2": {"fld1": [1,2,3], "fld2": 123}},
  "webhook_extra_headers": {"Authorization": "Api-key my_super_secret_api_key", "X-my-service-extra-header": "header value"},
  "webhook_verify_ssl": true,
  "save_dicts": true,
  "type": "partial",
  "depth": 10000,
  "meta_dict_contents": [{
    "name": "my simple meta dict with email scan rule",
    "content": "{\"data_regex\": {\"rules\": [\".*@.*\"]}, \"funcs\": {\"text\": \"md5(%s)\"}}"
  }],
  "sens_dict_contents": [{
    "name": "sens dict for email masking",
    "content": "{\"dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"fields\": {\"email\": \"md5(email)\"}}, {\"schema\": \"public\", \"table\": \"clients\", \"fields\": {\"email\": \"md5(email)\"}}]}"
  }],
  "no_sens_dict_contents": [{
    "name": "non-sens dict example",
    "content": "{\"no_sens_dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"fields\": [\"id\", \"created\"]}, {\"schema\": \"public\", \"table\": \"clients\", \"fields\": [\"id\", \"registered\"]}]}"
  }],
  "need_no_sens_dict": true,
  "conn_count": 4
}'
```

#### Scan webhook request schema
| Field                 | Type                                     | Required | Description                                                                                                                                                                                                                               |
|-----------------------|------------------------------------------|----------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| operation_id          | string                                   | Yes      | External operation ID. Copied from the `operation_id` of the original scan request.                                                                                                                                                       |
| internal_operation_id | string                                   | No       | Internal pg_anon operation ID generated automatically. Present for all statuses. Can be used to correlate the webhook event with operation data and logs stored in the `pg_anon_runs/` directory. Also used in the `Operation` endpoints. |
| status_id             | integer                                  | Yes      | Numeric status code. Possible values: `2` — success, `3` — error, `4` — in_progress.                                                                                                                                                      |
| status                | string                                   | Yes      | Human-readable status. Possible values: `success`, `error`, `in_progress`.                                                                                                                                                                |
| webhook_metadata      | Any                                      | No       | Metadata payload passed “as is”. Copied from the `webhook_metadata` field of the scan request.                                                                                                                                            |
| started               | string                                   | No       | Operation start timestamp in ISO8601 format (UTC+0). Present only for statuses `success` or `error`.                                                                                                                                      |
| ended                 | string                                   | No       | Operation end timestamp in ISO8601 format (UTC+0). Present only for statuses `success` or `error`.                                                                                                                                        |
| error                 | string                                   | No       | Error message. Present only when `status = error`.                                                                                                                                                                                        |
| error_code            | string                                   | No       | Machine-readable error code for i18n mapping. Present only when `status = error`.                                                                                                                                                         |
| error_details         | array of [DictProblem](#dictproblem)     | No       | Problems of the input dictionaries, as `details` of [ErrorResponse](#errorresponse). Empty for other errors. |
| run_options           | JSON                                     | No       | Snapshot of the operation's runtime options. Useful for analysis, debugging, and rerunning the operation. Present only when `status = success` or `error`.                                                                                |
| sens_dict_content     | [dictionary content](#dictionarycontent) | No       | Resulting [Sensitive dictionary](dicts/sens-dict-schema.md). Returned only when the scan completes successfully. Used for dump operations or repeated scans.                                                                              |
| no_sens_dict_content  | [dictionary content](#dictionarycontent) | No       | Resulting [Non-Sensitive dictionary](dicts/non-sens-dict-schema.md). Present only when the scan completes successfully **and** the original request specified `need_no_sens_dict = true`.                                                 |

#### ✅ Responses
| Status Code | Description                    | Component                                   |
|-------------|--------------------------------|---------------------------------------------|
| `201`       | Operation successfully started | -                                           |
| `400`       | Bad Request                    | [ErrorResponse](#errorresponse)             |
| `500`       | Internal Server Error          | [ErrorResponse](#errorresponse)             |
| `422`       | Validation Error               | [HTTPValidationError](#httpvalidationerror) |

---

### Display database fields with masking rules
```http request
POST /api/stateless/view-fields
```

#### Description
Runs pg_anon in [view-fields mode](operations/view-fields.md) and returns the result in the response.

The `anon_funcs` schema must already exist in the source database — see [init mode](operations/init.md).
Without it the endpoint answers `400` with the error code `SCHEMA_NOT_INITIALIZED`.

#### 📦 View-fields request body schema
| Field                      | Type                                              | Required | Description                                                                                        |                             
|----------------------------|---------------------------------------------------|----------|----------------------------------------------------------------------------------------------------|
| db_connection_params       | [db connection params](#dbconnectionparams)       | Yes      | Source database credentials.                                                                       |
| sens_dict_contents         | array of [dictionary content](#dictionarycontent) | Yes      | [Sensitive dictionary](dicts/sens-dict-schema.md) content that defines rules for sensitive fields. |
| schema_name                | string                                            | No       | Filter by schema name.                                                                             |
| schema_mask                | string                                            | No       | Filter by schema name using a regular expression.                                                  |
| table_name                 | string                                            | No       | Filter by table name.                                                                              |
| table_mask                 | string                                            | No       | Filter by table name using a regular expression.                                                   |
| view_only_sensitive_fields | boolean                                           | No       | Displays only sensitive fields (default: `all fields`).                                           |
| fields_limit_count         | integer                                           | No       | Maximum number of fields to include for output (default: no limit).                                |
| orm_dict_content           | string                                            | No       | JSON content of the [ORM structure file](operations/view-fields.md#orm-names-translation). When set, table and field names in the output are replaced with their ORM names. |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/view-fields \
-H "Content-Type: application/json" \
-d '{
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "sens_dict_contents": [{
    "name": "sens dict for email masking",
    "content": "{\"dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"fields\": {\"email\": \"md5(email)\"}}, {\"schema\": \"public\", \"table\": \"clients\", \"fields\": {\"email\": \"md5(email)\"}}]}"
  }],
  "schema_name": "public",
  "table_mask": "^client",
  "view_only_sensitive_fields": true,
  "fields_limit_count": 1000
}'
```

#### ✅ Responses
| Status Code   | Description           | Component                                   |
|---------------|-----------------------|---------------------------------------------|
| 200           | Successful Response   | [ViewFieldsResponse](#viewfieldsresponse)   |
| 400           | Bad Request           | [ErrorResponse](#errorresponse)             |
| 500           | Internal Server Error | [ErrorResponse](#errorresponse)             |
| 422           | Validation Error      | [HTTPValidationError](#httpvalidationerror) |

---

### Display table with masked data
```http request
POST /api/stateless/view-data
```

#### Description
Displays table data in original and masked variants for comparison.
Runs pg_anon in [view-data mode](operations/view-data.md) and returns the result in the response.

The `anon_funcs` schema must already exist in the source database — see [init mode](operations/init.md).
Without it the endpoint answers `400` with the error code `SCHEMA_NOT_INITIALIZED`.

#### 📦 View-data request body schema
| Field                | Type                                              | Required | Description                                                                                    |
|----------------------|---------------------------------------------------|----------|------------------------------------------------------------------------------------------------|
| db_connection_params | [db connection params](#dbconnectionparams)       | Yes      | Source database credentials.                                                                   |
| sens_dict_contents   | array of [dictionary content](#dictionarycontent) | Yes      | [Sensitive dictionary](dicts/sens-dict-schema.md) content defining rules for sensitive fields. |
| schema_name          | string                                            | Yes      | Schema name.                                                                                   |
| table_name           | string                                            | Yes      | Table name.                                                                                    |
| limit                | integer                                           | No       | Number of rows to display (default: `10`).                                                     |
| offset               | integer                                           | No       | Row offset for pagination (default: `0`).                                                      |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/view-data \
-H "Content-Type: application/json" \
-d '{
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "sens_dict_contents": [{
    "name": "sens dict for email masking",
    "content": "{\"dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"fields\": {\"email\": \"md5(email)\"}}, {\"schema\": \"public\", \"table\": \"clients\", \"fields\": {\"email\": \"md5(email)\"}}]}"
  }],
  "schema_name": "public",
  "table_name": "clients",
  "limit": 10,
  "offset": 20
}'
```

#### ✅ Responses
| Status Code  | Description           | Component                                   |
|--------------|-----------------------|---------------------------------------------|
| 200          | Successful Response   | [ViewDataResponse](#viewdataresponse)       |
| 400          | Bad Request           | [ErrorResponse](#errorresponse)             |
| 500          | Internal Server Error | [ErrorResponse](#errorresponse)             |
| 422          | Validation Error      | [HTTPValidationError](#httpvalidationerror) |

---

### Display database schemas only for preview
```http request
POST /api/stateless/preview
```

#### Description
Returns a list of database schemas. Can be filtered by schema name substring.

#### 📦 Preview schemas request body schema
| Field                | Type                                        | Required | Description                                           |
|----------------------|---------------------------------------------|----------|-------------------------------------------------------|
| db_connection_params | [db connection params](#dbconnectionparams) | Yes      | Source database credentials.                          |
| schema_filter        | string                                      | No       | Filter schemas by name substring (case-sensitive).    |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/preview \
-H "Content-Type: application/json" \
-d '{
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "schema_filter": "public"
}'
```

#### ✅ Responses
| Status Code | Description           | Component                                               |
|-------------|-----------------------|---------------------------------------------------------|
| 200         | Successful Response   | [PreviewSchemasResponse](#previewschemasresponse)       |
| 400         | Bad Request           | [ErrorResponse](#errorresponse)                         |
| 500         | Internal Server Error | [ErrorResponse](#errorresponse)                         |
| 422         | Validation Error      | [HTTPValidationError](#httpvalidationerror)              |

---

### Display database tables with fields for preview
```http request
POST /api/stateless/preview/{schema}
```

#### Description
Returns a list of tables in the specified schema with their fields and sensitivity/exclusion status based on the provided sensitive dictionary.

#### 📦 Preview schema tables request body schema
| Field                      | Type                                              | Required | Description                                                                                                                     |
|----------------------------|---------------------------------------------------|----------|---------------------------------------------------------------------------------------------------------------------------------|
| db_connection_params       | [db connection params](#dbconnectionparams)       | Yes      | Source database credentials.                                                                                                    |
| sens_dict_contents         | array of [dictionary content](#dictionarycontent) | Yes      | [Sensitive dictionary](dicts/sens-dict-schema.md) content that defines rules for sensitive fields.                              |
| limit                      | integer                                           | No       | Maximum number of tables to return (default: `20`).                                                                             |
| offset                     | integer                                           | No       | Number of tables to skip for pagination (default: `0`).                                                                         |
| table_filter               | string                                            | No       | Filter tables by name substring (case-sensitive).                                                                               |
| view_only_sensitive_tables | boolean                                           | No       | If `true`, returns only tables that match the sensitive dictionary (default: `false`).                                          |

#### Path parameters
| Field  | Type   | Required | Description |
|--------|--------|----------|-------------|
| schema | string | Yes      | Schema name |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/preview/public \
-H "Content-Type: application/json" \
-d '{
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "sens_dict_contents": [{
    "name": "sens dict for email masking",
    "content": "{\"dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"fields\": {\"email\": \"md5(email)\"}}]}"
  }],
  "limit": 20,
  "offset": 0,
  "table_filter": "user",
  "view_only_sensitive_tables": false
}'
```

#### ✅ Responses
| Status Code | Description           | Component                                                       |
|-------------|-----------------------|-----------------------------------------------------------------|
| 200         | Successful Response   | [PreviewSchemaTablesResponse](#previewschematablesresponse)     |
| 400         | Bad Request           | [ErrorResponse](#errorresponse)                                 |
| 500         | Internal Server Error | [ErrorResponse](#errorresponse)                                 |
| 422         | Validation Error      | [HTTPValidationError](#httpvalidationerror)                      |

---

### Run dump operation
```http request
POST /api/stateless/dump
```

#### Description
Runs pg_anon in [dump mode](operations/dump.md) in the background.

**Operation lifecycle:**
1. The client calls this endpoint.
2. The API returns one of the following status codes:
   - `201` — the dump operation has been successfully started.
   - `400` or `422` — the request is invalid; the operation is not started.
3. The service sends a webhook request with status `in_progress` to the `webhook_status_url`. The payload format is described in the [dump webhook request](#dump-webhook-request-schema) schema.
4. The operation executes in the background.
5. If an error occurs during processing, the service sends a webhook request with status `error`.
6. If the operation completes successfully, the service sends a webhook request with status `success`.

#### 📦 Dump request body schema
| Field                                | Type                                              | Required | Description                                                                                                                                                                                                                                                                                       |
|--------------------------------------|---------------------------------------------------|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| operation_id                         | string                                            | Yes      | External operation ID. Accepts any string. Returned unchanged in webhook requests.                                                                                                                                                                                                                |
| db_connection_params                 | [db connection params](#dbconnectionparams)       | Yes      | Source database connection credentials.                                                                                                                                                                                                                                                           |
| webhook_status_url                   | string                                            | Yes      | Callback URL that receives POST requests in the format described in the [dump webhook request schema](#dump-webhook-request-schema).                                                                                                                                                              |
| webhook_metadata                     | Any                                               | No       | Arbitrary metadata payload. Sent unchanged in webhook requests.                                                                                                                                                                                                                                   |
| webhook_extra_headers                | JSON                                              | No       | Additional HTTP headers added to webhook requests. Useful for integration, e.g., to include an `Authorization` header.                                                                                                                                                                            |
| webhook_verify_ssl                   | boolean                                           | No       | Enables or disables SSL certificate verification for webhook requests.                                                                                                                                                                                                                            |
| web_debug                            | boolean                                           | No       | Enables writing webhook logs to the operation's log file in the `pg_anon_runs/` directory. Default: `false`.                                                                                                                                                                                      |
| save_dicts                           | boolean                                           | No       | Saves all input and output dictionaries into the `pg_anon_runs/` directory. Useful for debugging or integration. Default: `false`.                                                                                                                                                                |
| type                                 | string                                            | Yes      | Defines the dump type. Options: [`dump`](operations/dump.md#full-dump-dump-mode), [`sync-struct-dump`](operations/dump.md#structure-dump-sync-struct-dump-mode), [`sync-data-dump`](operations/dump.md#data-dump-sync-data-dump-mode). |
| sens_dict_contents                   | array of [dictionary content](#dictionarycontent) | Yes      | Contents of the [sensitive dictionary](dicts/sens-dict-schema.md), defining the masking rules applied during the dump.                                                                                                                                                                         |
| partial_tables_dict_contents         | array of [dictionary content](#dictionarycontent) | No       | Contents of the [tables dictionary](dicts/tables-dictionary.md) specifying tables to **include** in a [partial dump](operations/dump.md#create-partial-dump).                                                                                                                                     |
| partial_tables_exclude_dict_contents | array of [dictionary content](#dictionarycontent) | No       | Contents of the [tables dictionary](dicts/tables-dictionary.md) specifying tables to **exclude** from a [partial dump](operations/dump.md#create-partial-dump).                                                                                                                                   |
| schema_names                         | array of string                                   | No       | Schema names to keep in the dump. Other schemas are left out. See [Exclude schemas](operations/dump.md#exclude-schemas). |
| schema_masks                         | array of string                                   | No       | Regular expressions that select the schemas to keep in the dump. See [Exclude schemas](operations/dump.md#exclude-schemas). |
| exclude_schema_names                 | array of string                                   | No       | Schema names to leave out of the dump. See [Exclude schemas](operations/dump.md#exclude-schemas). |
| exclude_schema_masks                 | array of string                                   | No       | Regular expressions that select the schemas to leave out of the dump. See [Exclude schemas](operations/dump.md#exclude-schemas). |
| output_path                          | string                                            | Yes      | Path where the dump will be created under `pg_anon_output/`. For example, `"my_dump"` will be located at `pg_anon_output/my_dump`.                                                                                                                                                                |
| pg_dump_path                         | string                                            | No       | Path to the `pg_dump` Postgres tool. Default: `/usr/bin/pg_dump`.                                                                                                                                                                                                                                 |
| pg_dump_options                      | string                                            | No       | Additional options passed to `pg_dump` as is, at your own risk. Example: `"--no-comments --encoding=LATIN1"`. See [Options for pg_dump](operations/dump.md#options-for-pg_dump).                                                                                                                                                                                            |
| ignore_privileges                    | boolean                                           | No       | Ignore privileges from source db.                                                                                                                                                                                                                                                                 |
| conn_count                           | integer                                           | No       | Number of concurrent database connections. Default: `4`.                                                                                                                                                                                                                                          |
| log_level                            | string                                            | No       | Log verbosity of the pg_anon run: `info`, `debug` or `error`. Default: `info`.                                                                                                                                                                                                                     |
| proc_conn_count                      | integer                                           | No       | **Deprecated**, use `conn_count`. Still accepted; ignored when `conn_count` is also sent.                                                                                                                                                                                                          |
| proc_count                           | integer                                           | No       | **Deprecated**. Still accepted, but has no effect.                                                                                                                                                                                                                                                |
 
#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/dump \
-H "Content-Type: application/json" \
-d '{
  "operation_id": "my-uniq-scan-id-0001",
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "webhook_status_url": "https://my-service/pg-anon-result-processor",
  "webhook_metadata": {"extra_field_1": "extra_data", "extra_field_2": {"fld1": [1,2,3], "fld2": 123}},
  "webhook_extra_headers": {"Authorization": "Api-key my_super_secret_api_key", "X-my-service-extra-header": "header value"},
  "webhook_verify_ssl": true,
  "save_dicts": true,
  "type": "dump",
  "sens_dict_contents": [{
    "name": "sens dict for email masking",
    "content": "{\"dictionary\": [{\"schema\": \"public\", \"table\": \"users\", \"fields\": {\"email\": \"md5(email)\"}}, {\"schema\": \"public\", \"table\": \"clients\", \"fields\": {\"email\": \"md5(email)\"}}]}"
  }],
  "partial_tables_dict_contents": [{
    "name": "tables to include",
    "content": "{\"tables\": [{\"schema\": \"public\", \"table\": \"users\"}, {\"schema\": \"public\", \"table\": \"clients\"}]}"
  }],
  "partial_tables_exclude_dict_contents": [{
    "name": "tables to exclude",
    "content": "{\"tables\": [{\"schema\": \"public\", \"table_mask\": \"^tmp_\"}]}"
  }],
  "output_path": "my_dump",
  "pg_dump_path": "/usr/lib/postgresql/17/bin/pg_dump",
  "ignore_privileges": false,
  "conn_count": 4
}'
```

#### Dump webhook request schema
| Field                 | Type    | Required | Description                                                                                                                                                                                                                               |
|-----------------------|---------|----------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| operation_id          | string  | Yes      | External operation ID. Copied from the `operation_id` of the original dump request.                                                                                                                                                       |
| internal_operation_id | string  | No       | Internal pg_anon operation ID generated automatically. Present for all statuses. Can be used to correlate the webhook event with operation data and logs stored in the `pg_anon_runs/` directory. Also used in the `Operation` endpoints. |
| status_id             | integer | Yes      | Numeric status code. Possible values: `2` — success, `3` — error, `4` — in_progress.                                                                                                                                                      |
| status                | string  | Yes      | Human-readable status. Possible values: `success`, `error`, `in_progress`.                                                                                                                                                                |
| webhook_metadata      | Any     | No       | Metadata payload passed “as is”. Copied from the `webhook_metadata` field of the scan request.                                                                                                                                            |
| started               | string  | No       | Operation start timestamp in ISO8601 format (UTC+0). Present only for statuses `success` or `error`.                                                                                                                                      |
| ended                 | string  | No       | Operation end timestamp in ISO8601 format (UTC+0). Present only for statuses `success` or `error`.                                                                                                                                        |
| error                 | string  | No       | Error message. Present only when `status = error`.                                                                                                                                                                                        |
| error_code            | string  | No       | Machine-readable error code for i18n mapping. Present only when `status = error`.                                                                                                                                                         |
| error_details         | array of [DictProblem](#dictproblem) | No       | Problems of the input dictionaries, as `details` of [ErrorResponse](#errorresponse). Empty for other errors. |
| run_options           | JSON    | No       | Snapshot of the operation's runtime options. Useful for analysis, debugging, and rerunning the operation. Present only when `status = success` or `error`.                                                                                |
| size                  | integer | No       | Size of the dump in bytes.                                                                                                                                                                                                                |

#### ✅ Responses
| Status Code | Description                    | Component                                   |
|-------------|--------------------------------|---------------------------------------------|
| `201`       | Operation successfully started | -                                           |
| `400`       | Bad Request                    | [ErrorResponse](#errorresponse)             |
| `500`       | Internal Server Error          | [ErrorResponse](#errorresponse)             |
| `422`       | Validation Error               | [HTTPValidationError](#httpvalidationerror) |

---

### Run restore operation
```http request
POST /api/stateless/restore
```

#### Description
Runs pg_anon in [restore mode](operations/restore.md) in the background.

**Operation lifecycle:**
1. The client calls this endpoint.
2. The API returns one of the following status codes:
   - `201` — the restore operation has been successfully started.
   - `400` or `422` — the request is invalid; the operation is not started.
3. The service sends a webhook request with status `in_progress` to the `webhook_status_url`. The payload format is described in the [restore webhook request](#restore-webhook-request-schema) schema.
4. The operation executes in the background.
5. If an error occurs during processing, the service sends a webhook request with status `error`.
6. If the operation completes successfully, the service sends a webhook request with status `success`.

#### 📦 Restore request body schema
| Field                                | Type                                              | Required | Description                                                                                                                                                                                                                                                                                       |
|--------------------------------------|---------------------------------------------------|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| operation_id                         | string                                            | Yes      | External operation ID. Accepts any string. Returned unchanged in webhook requests.                                                                                                                                                                                                                |
| db_connection_params                 | [db connection params](#dbconnectionparams)       | Yes      | Source database connection credentials.                                                                                                                                                                                                                                                           |
| webhook_status_url                   | string                                            | Yes      | Callback URL that receives POST requests in the format described in the [restore webhook request schema](#restore-webhook-request-schema).                                                                                                                                                        |
| webhook_metadata                     | Any                                               | No       | Arbitrary metadata payload. Sent unchanged in webhook requests.                                                                                                                                                                                                                                   |
| webhook_extra_headers                | JSON                                              | No       | Additional HTTP headers added to webhook requests. Useful for integration, e.g., to include an `Authorization` header.                                                                                                                                                                            |
| webhook_verify_ssl                   | boolean                                           | No       | Enables or disables SSL certificate verification for webhook requests.                                                                                                                                                                                                                            |
| web_debug                            | boolean                                           | No       | Enables writing webhook logs to the operation's log file in the `pg_anon_runs/` directory. Default: `false`.                                                                                                                                                                                      |
| save_dicts                           | boolean                                           | No       | Saves all input and output dictionaries into the `pg_anon_runs/` directory. Useful for debugging or integration. Default: `false`.                                                                                                                                                                |
| type                                 | string                                            | Yes      | Defines the restore type. Options: [`restore`](operations/restore.md#full-restore-restore-mode), [`sync-struct-restore`](operations/restore.md#structure-restore-sync-struct-restore-mode), [`sync-data-restore`](operations/restore.md#data-restore-sync-data-restore-mode). |
| input_path                           | string                                            | Yes      | Path to the dump to restore, relative to `pg_anon_output/`. Example: `"my_dump"` will restore from `pg_anon_output/my_dump`.                                                                                                                                                                      |
| partial_tables_dict_contents         | array of [dictionary content](#dictionarycontent) | No       | Contents of the [tables dictionary](dicts/tables-dictionary.md) specifying tables to **include** in a [partial restore](operations/restore.md#create-partial-restore)                                                                                                                             |
| partial_tables_exclude_dict_contents | array of [dictionary content](#dictionarycontent) | No       | Contents of the [tables dictionary](dicts/tables-dictionary.md) specifying tables to **exclude** from a [partial restore](operations/restore.md#create-partial-restore)                                                                                                                           |
| schema_names                         | array of string                                   | No       | Schema names to keep in the restore. Other schemas are left out. See [Exclude schemas](operations/restore.md#exclude-schemas). |
| schema_masks                         | array of string                                   | No       | Regular expressions that select the schemas to keep in the restore. See [Exclude schemas](operations/restore.md#exclude-schemas). |
| exclude_schema_names                 | array of string                                   | No       | Schema names to leave out of the restore. See [Exclude schemas](operations/restore.md#exclude-schemas). |
| exclude_schema_masks                 | array of string                                   | No       | Regular expressions that select the schemas to leave out of the restore. See [Exclude schemas](operations/restore.md#exclude-schemas). |
| pg_restore_path                      | string                                            | No       | Path to the `pg_restore` Postgres tool. Default: `/usr/bin/pg_restore`.                                                                                                                                                                                                                           |
| pg_restore_options                   | string                                            | No       | Additional options passed to `pg_restore` as is, at your own risk. Example: `"--no-comments --no-table-access-method"`. See [Options for pg_restore](operations/restore.md#options-for-pg_restore).                                                                                                                                                                                  |
| drop_custom_check_constr             | boolean                                           | No       | Drops all CHECK constraints that contain user-defined procedures to avoid performance degradation during data loading. Default: `false`.                                                                                                                                                          |
| clean_db                             | boolean                                           | No       | Cleans existing database objects before restoring. Mutually exclusive with `drop_db`.                                                                                                                                                                                                             |
| drop_db                              | boolean                                           | No       | Drops the target database before restoring. Mutually exclusive with `clean_db`.                                                                                                                                                                                                                   |
| ignore_privileges                    | boolean                                           | No       | Ignore privileges from source db.                                                                                                                                                                                                                                                                 |
| conn_count                           | integer                                           | No       | Number of concurrent database connections, also passed to `pg_restore` as `-j`. Default: `4`.                                                                                                                                            |
| log_level                            | string                                            | No       | Log verbosity of the pg_anon run: `info`, `debug` or `error`. Default: `info`.                                                                                                                                                                                                                     |
| proc_conn_count                      | integer                                           | No       | **Deprecated**, use `conn_count`. Still accepted; ignored when `conn_count` is also sent.                                                                                                                                                                                                          |

#### Example
```shell
curl -X POST http://127.0.0.1:8000/api/stateless/restore \
-H "Content-Type: application/json" \
-d '{
  "operation_id": "my-uniq-scan-id-0001",
  "db_connection_params": {
     "host": "localhost",
     "port": "5432",
     "db_name":  "source_db",
     "user_login": "postgres",
     "user_password":  "postgres"
  },
  "webhook_status_url": "https://my-service/pg-anon-result-processor",
  "webhook_metadata": {"extra_field_1": "extra_data", "extra_field_2": {"fld1": [1,2,3], "fld2": 123}},
  "webhook_extra_headers": {"Authorization": "Api-key my_super_secret_api_key", "X-my-service-extra-header": "header value"},
  "webhook_verify_ssl": true,
  "save_dicts": true,
  "type": "restore",
  "input_path": "my_dump",
  "partial_tables_dict_contents": [{
    "name": "tables to include",
    "content": "{\"tables\": [{\"schema\": \"public\", \"table\": \"users\"}, {\"schema\": \"public\", \"table\": \"clients\"}]}"
  }],
  "partial_tables_exclude_dict_contents": [{
    "name": "tables to exclude",
    "content": "{\"tables\": [{\"schema\": \"public\", \"table_mask\": \"^tmp_\"}]}"
  }],
  "pg_restore_path": "/usr/lib/postgresql/17/bin/pg_restore",
  "drop_custom_check_constr": false,
  "clean_db": false,
  "drop_db": false,
  "ignore_privileges": false,
  "conn_count": 4
}'
```

#### Restore webhook request schema
| Field                 | Type    | Required | Description                                                                                                                                                                                                                               |
|-----------------------|---------|----------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| operation_id          | string  | Yes      | External operation ID. Copied from the `operation_id` of the original restore request.                                                                                                                                                    |
| internal_operation_id | string  | No       | Internal pg_anon operation ID generated automatically. Present for all statuses. Can be used to correlate the webhook event with operation data and logs stored in the `pg_anon_runs/` directory. Also used in the `Operation` endpoints. |
| status_id             | integer | Yes      | Numeric status code. Possible values: `2` — success, `3` — error, `4` — in_progress.                                                                                                                                                      |
| status                | string  | Yes      | Human-readable status. Possible values: `success`, `error`, `in_progress`.                                                                                                                                                                |
| webhook_metadata      | Any     | No       | Metadata payload passed “as is”. Copied from the `webhook_metadata` field of the scan request.                                                                                                                                            |
| started               | string  | No       | Operation start timestamp in ISO8601 format (UTC+0). Present only for statuses `success` or `error`.                                                                                                                                      |
| ended                 | string  | No       | Operation end timestamp in ISO8601 format (UTC+0). Present only for statuses `success` or `error`.                                                                                                                                        |
| error                 | string  | No       | Error message. Present only when `status = error`.                                                                                                                                                                                        |
| error_code            | string  | No       | Machine-readable error code for i18n mapping. Present only when `status = error`.                                                                                                                                                         |
| error_details         | array of [DictProblem](#dictproblem) | No       | Problems of the input dictionaries, as `details` of [ErrorResponse](#errorresponse). Empty for other errors. |
| run_options           | JSON    | No       | Snapshot of the operation's runtime options. Useful for analysis, debugging, and rerunning the operation. Present only when `status = success` or `error`.                                                                                |

#### ✅ Responses
| Status Code | Description                    | Component                                   |
|-------------|--------------------------------|---------------------------------------------|
| `201`       | Operation successfully started | -                                           |
| `400`       | Bad Request                    | [ErrorResponse](#errorresponse)             |
| `500`       | Internal Server Error          | [ErrorResponse](#errorresponse)             |
| `422`       | Validation Error               | [HTTPValidationError](#httpvalidationerror) |

---

## Integration Endpoints

### Operations list
```http request
GET /operation
```

#### Description
Returns a list of background operation directories (scan, dump, restore). Only operations executed with `save_dicts` enabled are included. Useful for integration purposes.

#### 📦 Operations list request params
| Field        | Type | Required | Description                                               |
|--------------|------|----------|-----------------------------------------------------------|
| date_before  | date | No       | Filter: operations before this date. Date format ISO 8601 |
| date_after   | date | No       | Filter: operations after this date. Date format ISO 8601  |

#### Example
```shell
curl -X GET http://127.0.0.1:8000/operation?date_after=2025-01-01&date_before=2025-12-31
```

#### ✅ Responses
| Status Code   | Description             | Component                                   |
|---------------|-------------------------|---------------------------------------------|
| `200`         | List of operation paths | array of strings                            |
| `422`         | Validation Error        | [HTTPValidationError](#httpvalidationerror) |

---

## Operation details
```http request
GET /operation/{internal_operation_id}
```

#### Description
Returns detailed information about a background operation (scan, dump, restore). Only operations executed with `save_dicts` enabled are included. Useful for integration purposes.

#### 📦 Operations details request params
| Field                 | Type   | Required | Description                    |
|-----------------------|--------|----------|--------------------------------|
| internal_operation_id | string | Yes      | Internal pg_anon operation ID. |

#### Example
```shell
curl -X GET http://127.0.0.1:8000/operation/c6c98133-856f-46b3-ba9e-3a0092b8d9aa
```

### ✅ Responses
| Status Code | Description                   | Component                                       |
|-------------|-------------------------------|-------------------------------------------------|
| `200`       | Operation details             | [OperationDataResponse](#operationdataresponse) |
| `404`       | Operation directory not found | [HTTPValidationError](#httpvalidationerror)     |
| `422`       | Validation Error              | [HTTPValidationError](#httpvalidationerror)     |


---

### Delete operation data
```http request
DELETE /operation/{internal_operation_id}
```

#### Description
Deletes the operation data directory in `pg_anon_runs/`.
Also removes the dump directory from the output path if the operation type is `dump`.

#### Example
```shell
curl -X DELETE http://127.0.0.1:8000/operation/c6c98133-856f-46b3-ba9e-3a0092b8d9aa
```

#### 📦 Delete operation data request params
| Field                 | Type   | Required | Description                    |
|-----------------------|--------|----------|--------------------------------|
| internal_operation_id | string | Yes      | Internal pg_anon operation ID. |

### ✅ Responses
| Status Code    | Description                         | Component                                   |
|----------------|-------------------------------------|---------------------------------------------|
| `204`          | Operation data successfully deleted | -                                           |
| `400`          | Bad Request                         | [ErrorResponse](#errorresponse)             |
| `500`          | Internal Server Error               | [ErrorResponse](#errorresponse)             |
| `422`          | Validation Error                    | [HTTPValidationError](#httpvalidationerror) |

---

### Operation logs
```http request
GET /operation/{internal_operation_id}/logs
```

#### Description
Returns log output for a background operation (scan, dump, restore). Available for any operation whose `internal_operation_id` you know — unlike the two endpoints above, it does not require `save_dicts`. Useful for integration purposes.

#### 📦 Operations logs request params
| Name                  | Type    | Required | Description                                                           |
|-----------------------|---------|----------|-----------------------------------------------------------------------|
| internal_operation_id | string  | Yes      | Internal pg_anon operation ID.                                        | 
| tail_lines            | integer | No       | Number of log lines to read from the end of the file. Default: `1000` |

#### Example
```shell
curl -X GET http://127.0.0.1:8000/operation/c6c98133-856f-46b3-ba9e-3a0092b8d9aa/logs
```

#### ✅ Responses
| Status Code | Description          | Component                                   |
|-------------|----------------------|---------------------------------------------|
| `200`       | Successful Response  | array of strings                            |
| `422`       | Validation Error     | [HTTPValidationError](#httpvalidationerror) |

---

## Error codes
Webhooks use the same codes in the `error_code` field.

| Code | When |
|---|---|
| `NO_DICT_FILES` | No sensitive dictionary file is given. |
| `INVALID_META_DICT` | The meta-dictionary has a wrong structure: an unknown section or key, a value of a wrong type, a missing key, a broken regular expression, two different rules for the same target. Only the meta-dictionary. |
| `INVALID_DICT_FILE` | A dictionary file is not found, cannot be read or is not a Python literal; the sensitive, non-sensitive or tables dictionary has a wrong structure. |
| `TABLE_EXCLUDED` | `view-data`: the dictionary leaves out the table. |
| `TABLE_NOT_FOUND` | `view-data`: the table does not exist. |
| `INVALID_LIMIT` | `view-data`, `view-fields`: the limit is not greater than zero. |
| `INVALID_OFFSET` | `view-data`: the offset is less than zero. |
| `DB_CONNECTION_FAILED` | The database cannot be reached. |
| `DB_QUERY_FAILED` | A query to the database failed. |
| `INSUFFICIENT_CONNECTIONS` | The server cannot give the needed number of connections. |
| `INVALID_CONFIG` | The config file does not set the paths of `pg_dump` and `pg_restore`. |
| `INVALID_FILE_FORMAT` | The config file is not a `.yml` or `.yaml` file. |
| `INVALID_PATH` | A path is wrong or the file is not found. |
| `PG_TOOLS_NOT_FOUND` | `pg_dump` or `pg_restore` is not found. |
| `SCHEMA_NOT_INITIALIZED` | The `anon_funcs` schema does not exist: run the `init` mode first. |
| `OUTPUT_DIR_NOT_EMPTY` | Dump: the output directory is not empty. |
| `INVALID_OUTPUT_DIR` | Dump: the output directory cannot be used. |
| `NO_OBJECTS_FOR_DUMP` | Dump: the lists and the dictionary leave no table with data. |
| `DUMP_FAILED` | Dump: `pg_dump` or a data query failed. |
| `CREDENTIALS_LEAK` | Dump: FDW user mapping credentials would go into the dump. See [Security](security.md#foreign-data-wrappers-fdw). |
| `EXCLUDED_SCHEMA_DEPENDENCY` | Dump or restore: a kept table needs a type or a parent table from an excluded schema. |
| `EXCLUDED_TABLE_DEPENDENCY` | Dump or restore: a kept table needs a left-out table, for example as a column type. |
| `TOO_MANY_EXCLUDED_TABLES` | Dump: the list of left-out tables is too long for the `pg_dump` command line. See [Limits](operations/dump.md#limits). |
| `MAX_LOCKS_EXCEEDED` | Dump: the server has not enough lock slots for all tables. See [Limits](operations/dump.md#limits). |
| `INPUT_DIR_NOT_FOUND` | Restore: the input directory does not exist. |
| `DUMP_VERSION_NOT_SUPPORTED` | Restore: the dump needs a newer `pg_anon`. |
| `DUMP_STRUCTURE_NOT_FOUND` | Restore: the dump has no `structure.json`. |
| `DUMP_DATA_NOT_FOUND` | Restore: the dump has no `metadata.json` or no data files. |
| `DUMP_STRUCTURE_MISMATCH` | Restore: `pre_data.backup` and `structure.json` come from different dumps. |
| `DUMP_DATA_TABLES_NOT_IN_STRUCTURE` | Restore: the dump has data of a table that its structure files do not create. |
| `DB_NOT_EMPTY` | Restore: the target database is not empty. |
| `TARGET_HAS_EXTRA_TABLES` | Restore with `--clean-db`: the target has tables that the dump does not have. |
| `TARGET_MISSING_TABLES` | Restore: the target has no table for some data of the dump. |
| `VERSION_INCOMPATIBLE` | Restore: the target server or `pg_restore` is older than the source server or `pg_dump`. |
| `RESTORE_FAILED` | Restore: `pg_restore`, a DDL command or data loading failed. |
| `NO_TABLES_FOR_RESTORE` | Restore: the whitelist matches no table of the dump. |
| `EXTENSION_ERROR` | Restore: an extension is not available or cannot be created. |
| `ROW_COUNT_MISMATCH` | Restore: the number of loaded rows is not the same as in the dump. |
| `NO_OBJECTS_FOR_SCAN` | Scan: there is no field to scan. The scan writes a warning and ends with success, so this code does not come as an error. |
| `SCAN_FIELD_ERROR` | Scan: the scan of a field failed. |
| `UNKNOWN_MODE` | The mode is unknown or not set. |
| `OPERATION_FAILED` | The background operation stopped without a result. |
| `INTERNAL_ERROR` | Any other error. |


---

# 📋 General schemas

## DbConnectionParams
| Field         | Type    | Required | Description             |
|---------------|---------|----------|-------------------------|
| host          | string  | Yes      | Database host.          |
| port          | integer | Yes      | Database port.          |
| db_name       | string  | Yes      | Database name.          |
| user_login    | string  | Yes      | Database user.          |
| user_password | string  | Yes      | Database user password. |

## DictionaryContent
| Field           | Type   | Required | Description                                                           |
|-----------------|--------|----------|-----------------------------------------------------------------------|
| name            | string | Yes      | Dictionary name. For example can be used as dictionary filename       |
| content         | string | Yes      | Dictionary content that using for operations processing               |
| additional_info | string | No       | Extra data for integration purposes. Will be sent on webhook "as is". |

## DictionaryMetadata
| Field           | Type   | Required | Description                                                           |
|-----------------|--------|----------|-----------------------------------------------------------------------|
| name            | string | Yes      | Dictionary name. For example can be used as dictionary filename       |
| additional_info | string | No       | Extra data for integration purposes. Will be sent on webhook "as is". |

## OperationDataResponse
| Field        | Type                                  | Required | Description                                                                                               |
|--------------|---------------------------------------|----------|-----------------------------------------------------------------------------------------------------------|
| run_status   | [RunStatus](#runstatus)               | Yes      | Operation status.                                                                                         |
| run_options  | JSON                                  | Yes      | Snapshot of the operation’s runtime options. Useful for analysis, debugging, and rerunning the operation. |
| dictionaries | [DictionariesData](#dictionariesdata) | Yes      | Used and resulted dictionary contents by types.                                                           |
| extra_data   | JSON                                  | No       | For dump operations contains dump size info. In other cases is empty.                                     |

## RunStatus
| Field     | Type    | Required | Description                                                       |
|-----------|---------|----------|-------------------------------------------------------------------|
| status_id | integer | Yes      | Numeric status code. Possible values: `2` — success, `3` — error. |
| status    | string  | Yes      | Human-readable status. Possible values: `success`, `error`.       |
| started   | string  | No       | Operation start timestamp in ISO8601 format (UTC+0).              |
| ended     | string  | No       | Operation end timestamp in ISO8601 format (UTC+0).                |

## DictionariesData
| Field                             | Type                                              | Required | Description                                                                           |
|-----------------------------------|---------------------------------------------------|----------|---------------------------------------------------------------------------------------|
| meta_dict_files                   | array of [dictionary content](#dictionarycontent) | No       | Contents of the **input** [meta dictionary](dicts/meta-dict-schema.md).               |
| prepared_sens_dict_files          | array of [dictionary content](#dictionarycontent) | No       | Contents of the **input** [sensitive dictionary](dicts/sens-dict-schema.md).          |
| prepared_no_sens_dict_files       | array of [dictionary content](#dictionarycontent) | No       | Contents of the **input** [non-sensitive dictionary](dicts/non-sens-dict-schema.md).  |
| partial_tables_dict_files         | array of [dictionary content](#dictionarycontent) | No       | Contents of the **input** [tables dictionary](dicts/tables-dictionary.md).            |  
| partial_tables_exclude_dict_files | array of [dictionary content](#dictionarycontent) | No       | Contents of the **input** [tables dictionary](dicts/tables-dictionary.md).            |  
| output_sens_dict_file             | [dictionary content](#dictionarycontent)          | No       | Contents of the **output** [sensitive dictionary](dicts/sens-dict-schema.md).         |
| output_no_sens_dict_file          | [dictionary content](#dictionarycontent)          | No       | Contents of the **output** [non-Sensitive dictionary](dicts/non-sens-dict-schema.md). |

## ViewDataResponse
| Field     | Type                                | Required | Description                                                          |
|-----------|-------------------------------------|----------|----------------------------------------------------------------------|
| status_id | integer                             | Yes      | Integer code of operation status. Can be: `2` - success, `3` - error |
| status    | string                              | Yes      | Human readable operation status. Can be: `success`, `error`          |
| content   | [ViewDataContent](#viewdatacontent) | No       | Operation result data                                                |

## ViewDataContent
| Field            | Type         | Required | Description                                                             |
|------------------|--------------|----------|-------------------------------------------------------------------------|
| schema_name      | string       | Yes      | Schema name                                                             |
| table_name       | string       | Yes      | Table name                                                              |
| field_names      | array        | Yes      | Table field names. It needs for rendering table header                  |
| total_rows_count | integer      | Yes      | Count of rows that the dump takes: `sql_condition` of the rule is applied, partitions in `dictionary_exclude` give no rows. Use it for pagination |
| table_rows_count | integer      | Yes      | Count of all rows of the table. For a parent with `INHERITS` — only its own rows |
| rows_before      | array        | Yes      | The rows of the page "as is", without masking. `rows_before[i]` and `rows_after[i]` are the same row |
| rows_after       | array        | Yes      | The same rows masked, as the dump writes them                           |

## ViewFieldsResponse
| Field     | Type                                    | Required | Description                                                          |
|-----------|-----------------------------------------|----------|----------------------------------------------------------------------|
| status_id | integer                                 | Yes      | Integer code of operation status. Can be: `2` - success, `3` - error |
| status    | string                                  | Yes      | Human readable operation status. Can be: `success`, `error`          |
| content   | array of [ViewFieldsContent](#viewfieldscontent) | No | Operation result data                                                |

## ViewFieldsContent
| Field       | Type                                      | Required | Description                                               |
|-------------|-------------------------------------------|----------|-----------------------------------------------------------|
| schema_name | string                                    | Yes      | Schema name                                               |
| table_name  | string                                    | Yes      | Table name                                                |
| field_name  | string                                    | Yes      | Field name                                                |
| type        | string                                    | Yes      | Field data type                                           |
| dict_data   | [DictionaryMetadata](#dictionarymetadata) | No       | Matched dictionary metadata containing the masking rule   |
| rule        | str                                       | No       | Matched masking rule if field is sensitive                |

## PreviewSchemasResponse
| Field     | Type            | Required | Description                                                          |
|-----------|-----------------|----------|----------------------------------------------------------------------|
| status_id | integer         | Yes      | Integer code of operation status. Can be: `2` - success, `3` - error |
| status    | string          | Yes      | Human readable operation status. Can be: `success`, `error`          |
| content   | array of string | No       | List of schema names                                                 |

## PreviewSchemaTablesResponse
| Field     | Type                                            | Required | Description                                                          |
|-----------|-------------------------------------------------|----------|----------------------------------------------------------------------|
| status_id | integer                                         | Yes      | Integer code of operation status. Can be: `2` - success, `3` - error |
| status    | string                                          | Yes      | Human readable operation status. Can be: `success`, `error`          |
| content   | array of [PreviewTableContent](#previewtablecontent) | No  | List of tables with sensitivity info                                 |

## PreviewTableContent
| Field        | Type                                                 | Required | Description                                                              |
|--------------|------------------------------------------------------|----------|--------------------------------------------------------------------------|
| table_name   | string                                               | Yes      | Table name                                                               |
| is_sensitive | boolean                                              | Yes      | Whether the table has a masking rule, as in the dump                     |
| is_excluded  | boolean                                              | Yes      | Whether the dump takes the table without data (`dictionary_exclude`)     |
| fields       | array of [PreviewFieldContent](#previewfieldcontent)  | No       | List of fields with their types and sensitivity info                     |

## PreviewFieldContent
| Field        | Type    | Required | Description                                     |
|--------------|---------|----------|-------------------------------------------------|
| field_name   | string  | Yes      | Field name                                      |
| type         | string  | Yes      | Field data type                                 |
| is_sensitive | boolean | Yes      | Whether the field matches a masking rule         |
| rule         | string  | No       | Matched masking rule if field is sensitive       |

## ErrorResponse
All methods answer `400` and `500` in this format.

Methods that take dictionaries check them before they connect to the database, and a wrong dictionary gives `400` or an
error webhook. The problems come in `details` (`error_details` in a webhook), and the files are named by `name` from
the request.

| Field      | Type                                 | Required | Description |
|------------|--------------------------------------|----------|-------------|
| error_code | string                               | Yes      | Machine-readable error code for i18n mapping. See [Error codes](#error-codes). For a dictionary error — the code of the first problem: `INVALID_META_DICT` or `INVALID_DICT_FILE`. |
| message    | string                               | Yes      | Human-readable error message. |
| details    | array of [DictProblem](#dictproblem) | Yes      | Problems of the input dictionaries, the same list as `pg_anon dict check --json` prints. An empty list for other errors. |

Build your own error text from `details`, not from `message`: the fields of `details` stay the same between versions.

## DictProblem
| Field  | Type                       | Required | Description                                                                                       |
|--------|----------------------------|----------|---------------------------------------------------------------------------------------------------|
| file   | string                     | Yes      | `name` of the dictionary from the request.                                                         |
| path   | array of strings and integers, or null | Yes | Keys and numbers from the root of the dictionary. `[]` — the whole dictionary; `null` — a syntax error. |
| line   | integer or null            | Yes      | Line of the problem in `content`, from 1. `null` only if the file cannot be read.                   |
| column | integer or null            | Yes      | Column of the problem in characters, from 1. `null` only if the file cannot be read.                |
| error  | string                     | Yes      | What is wrong.                                                                                     |

## HTTPValidationError
| Field  | Type   | Required | Description    |
|--------|--------|----------|----------------|
| detail | array  | Yes      | Error details. |

## ValidationError
| Field   | Type   | Required | Description      |
|---------|--------|----------|------------------|
| loc     | array  | Yes      | Wrong parameter. |
| msg     | string | Yes      | Error message.   |
| type    | string | Yes      | Error type.      |
