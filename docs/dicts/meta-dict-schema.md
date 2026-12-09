# 🗂️ Meta Dictionary
> [🏠 Home](../../README.md#-dictionary-schemas) | [🔍 Scan](../operations/scan.md) | [🔐 Sensitive Dictionary](sens-dict-schema.md) | [📋 Non-sensitive Dictionary](non-sens-dict-schema.md)

## Overview

The meta-dictionary defines the rules used by pg_anon to detect sensitive fields during the [create-dict (scan) mode](../operations/scan.md).

This dictionary is not generated automatically — it must be created manually.
It provides powerful configuration options that let you fine-tune scanning behavior. 

During scanning, pg_anon analyzes all database schemas, tables, and fields.

The meta-dictionary allows you to:
- include or exclude specific objects
- detect sensitive fields by:
  - field names
  - data patterns (regex)
  - exact or partial constants
  - custom SQL functions
  - SQL filtering conditions
  - select which PostgreSQL types should be scanned
  - specify masking functions per data type

To make it easier to navigate, each section of the meta-dictionary is described separately below, with purpose, schema, and example.

[At the end](#general-meta-dict-schema), a complete combined schema is shown.

---

## Scan priority

The scan checks the sections in the order of this table. Inside one section the rules go from top to bottom, and with
several files the rules of a later file go first. The first rule that matches is used, except in `skip_rules` and
`include_rules`, where all matching rules work.

| Priority | Meta-dictionary section                                                         | Required | Description                                                                                      |
|----------|---------------------------------------------------------------------------------|----------|--------------------------------------------------------------------------------------------------|
| 1        | [skip_rules](#1-section-skip_rules) + [include_rules](#2-section-include_rules) | No       | Narrow the set of fields to be scanned. All matching rules work, the order does not matter       |
| 2        | Fields from the [sensitive dictionary](sens-dict-schema.md)                     | No       | A field with a rule there is sensitive, its data is not read                                     |
| 3        | [field](#3-section-field) `constants`                                           | No       | Match by the exact field name                                                                    |
| 4        | [field](#3-section-field) `rules`                                               | No       | Match by the field name with a regular expression                                                |
| 5        | Fields from the [non-sensitive dictionary](non-sens-dict-schema.md)             | No       | A field listed there is not sensitive, its data is not read                                      |
| 6        | [sens_pg_types](#4-section-sens_pg_types)                                       | No       | Match by field type. Types not included in this section are ignored                              |
| 7        | [data_sql_condition](#5-section-data_sql_condition)                             | No       | Narrow the rows to be read for specific tables using SQL conditions                              |
| 8        | [data_func](#6-section-data_func) `scan_func_per_field`                         | No       | Match by a function called once for the whole field, before its data is read                     |
| 9        | [data_func](#6-section-data_func) `scan_func`                                   | No       | Match by a function called for each value: rules for the field type, then rules for `anyelement` |
| 10       | [data_const](#7-section-data_const) `constants`                                 | No       | Match by a whole value                                                                           |
| 11       | [data_const](#7-section-data_const) `partial_constants`                         | No       | Match by a word or phrase in a value                                                             |
| 12       | [data_regex](#8-section-data_regex)                                             | No       | Match data by regular expressions                                                                |
| 13       | [funcs](#9-section-funcs)                                                       | No       | Assign masking functions by field type, if the matched rule has no `anon_func`                   |

![scan_workflow.png](../../images/scan_workflow.png)

---

## Rules of all sections

> ⚠️ **Note**
> - A mask (`schema_mask`, `table_mask`) is a regular expression. It matches any part of the name: `"tmp"` matches
>   `tmp_1` and `old_tmp`. For the whole name, use `^` and `$`: `"^tmp$"`. One value `"*"` means all names.
> - A rule of `skip_rules`, `include_rules` or `data_sql_condition` that matches a partitioned table also works for
>   all its partitions, at any depth and in any schema. For example, if the partitioned table `sales.orders` has the
>   partition `archive.orders_2023`, the rule `{"schema": "sales"}` works for this partition too.
> - In [field](#3-section-field), [data_const](#7-section-data_const) and [data_regex](#8-section-data_regex) each
>   item of a rule list is a search rule: a string `"<rule>"` or an object `{"rule": "<rule>", "anon_func": "<func>"}`.
>   For a string, the masking function of the found field comes from [funcs](#9-section-funcs) by the field type.
>   For an object, it is `anon_func`, and `%s` in it is replaced with the field name.

---

## 1. Section: `skip_rules`
### Purpose
Defines what parts of the database should be excluded from scanning.
You can skip entire schemas, specific tables, or individual fields.
Useful for large schemas without sensitive data or for reducing processing time.

> ⚠️ **Note**
> `skip_rules` works only in the scan. The dump still takes the skipped schemas, tables and fields. To leave a schema out of the dump, use [`--exclude-schema-name`](../operations/dump.md#exclude-schemas).

### Schema
```python
{
    "skip_rules": [
        {
            "schema": "<schema_name: string>",             # Skip this schema from scanning
            "schema_mask": "<schema_regex_mask: string>",  # Or skip from scanning schemas matching regex pattern
            "table": "<table_name: string>",               # Skip from scanning only this table
            "table_mask": "<table_regex_mask: string>",    # Or skip from scanning tables matching regex pattern
            "fields": [  # Skip from scanning fields of tables
                "<field_name: string>"
            ]
        }
    ]
}
```
### Rule combinations
1. `table` or `table_mask` — optional
   - You may narrow the rule to specific tables.
   - If `table` or `table_mask` is specified → rule applies only to those tables.
   - If both are omitted → the rule applies to the entire schema.
2. `fields` — optional
   - You may also specify particular fields to skip.
   - If fields is specified → only these fields are skipped.
   - If fields is omitted → the entire table is skipped.
   - And if no `table` is specified → the entire schema is skipped.
3. Partitioned tables
   - `fields` of the rule skip the columns with the same names in the partitions.
   - A rule for a parent with `INHERITS` skips only the parent. Its child tables are scanned.

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "skip_rules": [
        {
            "schema_mask": "^tmp"
        },
        {
            "schema": "ecommerce",
            "table_mask": "^client_"
        },
        {
            "schema": "public",
            "fields": ["currency", "id", "employee_id"]
        },
        {
            "schema": "ecommerce",
            "table": "orders",
            "fields": ["count"]
        }
    ]
}
```

**🏛️ Example Tables Structure with following dictionary matches**

| Schema     | Table        | Field                   | Is skipped |
|------------|--------------|-------------------------|------------|
| public     | employees    | id                      | Yes        |
| public     | employees    | full_name               | No         |
| public     | employees    | email                   | No         |
| public     | employees    | password                | No         |
| public     | employees    | phone                   | No         |
| public     | employees    | hire_date               | No         |
| public     | salaries     | employee_id             | Yes        |
| public     | salaries     | monthly_salary          | No         |
| public     | salaries     | currency                | Yes        |
| ecommerce  | orders       | product_id              | No         |
| ecommerce  | orders       | client_name             | No         |
| ecommerce  | orders       | client_phone            | No         |
| ecommerce  | orders       | client_delivery_address | No         |
| ecommerce  | orders       | count                   | Yes        |
| ecommerce  | orders       | created                 | No         |
| ecommerce  | orders       | status                  | No         |
| ecommerce  | client_cards | number                  | Yes        |
| ecommerce  | client_cards | holder                  | Yes        |
| tmp_some_1 | tbl_1        | content                 | Yes        |
| tmp_some_2 | tbl_2        | content                 | Yes        |

---

## 2. Section: `include_rules`
### Purpose
Restrict scanning to specific schemas/tables/fields.
Useful when:
- scanning only part of a large database
- debugging detection rules
- running focused scans


### Schema
```python
{
    "include_rules": [
        {
            "schema": "<schema_name: string>",             # Include only this schema
            "schema_mask": "<schema_regex_mask: string>",  # Or include schemas matching regex pattern
            "table": "<table_name: string>",               # Include only this table
            "table_mask": "<table_regex_mask: string>",    # Or include tables matching regex pattern
            "fields": [  # Include only this fields of tables for scanning
                "<field_name: string>"
            ]
        }
    ]
}
```
### Rule combinations
1. `table` or `table_mask` — optional
   - You may narrow the rule to specific tables.
   - If `table` or `table_mask` is specified → rule applies only to those tables.
   - If both are omitted → the rule applies to the entire schema.
2. `fields` — optional
   - You may also specify particular fields to scan.
   - If fields is specified → only these fields are scanned.
   - If fields is omitted → the entire table is scanned.
   - And if no `table` is specified → the entire schema is scanned.
   - Fields that no rule of `include_rules` matches are not scanned.
3. Partitioned tables
   - `fields` of the rule include the columns with the same names in the partitions.
   - A rule for a parent with `INHERITS` includes only the parent. Its child tables are not included by this rule.
4. If a field matches both `skip_rules` and `include_rules`, it is skipped.

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "include_rules": [
        {
            "schema_mask": "^tmp"
        },
        {
            "schema": "ecommerce",
            "table_mask": "^client_"
        },
        {
            "schema": "public",
            "fields": ["currency", "id", "employee_id"]
        },
        {
            "schema": "ecommerce",
            "table": "orders",
            "fields": ["count"]
        }
    ]
}
```

**🏛️ Example Tables Structure with following dictionary matches**

| Schema     | Table        | Field                   | Is scanned |
|------------|--------------|-------------------------|------------|
| public     | employees    | id                      | Yes        |
| public     | employees    | full_name               | No         |
| public     | employees    | email                   | No         |
| public     | employees    | password                | No         |
| public     | employees    | phone                   | No         |
| public     | employees    | hire_date               | No         |
| public     | salaries     | employee_id             | Yes        |
| public     | salaries     | monthly_salary          | No         |
| public     | salaries     | currency                | Yes        |
| ecommerce  | orders       | product_id              | No         |
| ecommerce  | orders       | client_name             | No         |
| ecommerce  | orders       | client_phone            | No         |
| ecommerce  | orders       | client_delivery_address | No         |
| ecommerce  | orders       | count                   | Yes        |
| ecommerce  | orders       | created                 | No         |
| ecommerce  | orders       | status                  | No         |
| ecommerce  | client_cards | number                  | Yes        |
| ecommerce  | client_cards | holder                  | Yes        |
| tmp_some_1 | tbl_1        | content                 | Yes        |
| tmp_some_2 | tbl_2        | content                 | Yes        |

---

## 3. Section: `field`
### Purpose
Detect sensitive fields based solely on field name, without scanning the data inside.

Useful when already known fields contains sensitive data (e.g., email, password)

### Schema
```python
{
    "field": {
        "rules": [
            "<field_name_regex: string>",
            {"rule": "<field_name_regex: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ],
        "constants": [
            "<field_name: string>",
            {"rule": "<field_name: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ]
    }
}
```
| Key          | Meaning                                                                                      |
|--------------|----------------------------------------------------------------------------------------------|
| `rules`      | List of regular expressions. Field names matching these expressions are always considered sensitive. |
| `constants`  | Exact field names to be treated as sensitive.                                                |

Items of `rules` and `constants` are [search rules](#rules-of-all-sections): `rule` is a regular expression in `rules` and an exact field name in `constants`.

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "field": {
        "rules": [
            "^client_",
            {"rule": ".*phone.*", "anon_func": "anon_funcs.partial(\"%s\",1,'******',2)"}
        ],
        "constants": [
            "password",
            {"rule": "email", "anon_func": "anon_funcs.partial_email(\"%s\")"}
        ]
    }
}
```

**🏛️ Example Tables Structure with following dictionary matches**

| Schema       | Table     | Field                   | Is sensitive | Rule         |
|--------------|-----------|-------------------------|--------------|--------------|
| public       | employees | id                      | No           | -            |
| public       | employees | full_name               | No           | -            |
| public       | employees | email                   | Yes          | email        |
| public       | employees | password                | Yes          | password     |
| public       | employees | phone                   | Yes          | .\*phone.\*  |
| public       | employees | hire_date               | No           | -            |
| public       | salaries  | employee_id             | No           | -            |
| public       | salaries  | monthly_salary          | No           | -            |
| public       | salaries  | currency                | No           | -            |
| ecommerce    | orders    | product_id              | No           | -            |
| ecommerce    | orders    | client_name             | Yes          | ^client_     |
| ecommerce    | orders    | client_phone            | Yes          | .\*phone.\*  |
| ecommerce    | orders    | client_delivery_address | Yes          | ^client_     |
| ecommerce    | orders    | count                   | No           | -            |
| ecommerce    | orders    | created                 | No           | -            |
| ecommerce    | orders    | status                  | No           | -            |

---

## 4. Section: `sens_pg_types`
### Purpose
Define which PostgreSQL types are scanned. Field types not included in this list are **not scanned**.

If omitted or empty → default types are used: `text`, `character`, `varchar`, `mvarchar`, `json`, `integer`, `bigint`

Defaults apply only when **no** meta-dictionary file defines this section; otherwise the union of all listed types is used.

### Schema
```python
{
    "sens_pg_types": [
        "<field_type: string>",
    ]
}
```

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "sens_pg_types": [
        "text",
        "integer",
        "bigint",
        "numeric(10,2)",
        "varchar",
        "mchar",
        "json"
    ]
}
```

**Field Type Resolution Priorities:**

- Exact type match (`varchar(20)`, `numeric(10,2)`)
- Base type match (`varchar`, `numeric`)
- Fields with another types are not scanned.

---

## 5. Section: `data_sql_condition`
### Purpose
Specify custom SQL WHERE conditions to sample the data instead of scanning the whole table.

> ⚠️ **Note**
> `data_sql_condition` selects rows for the scan only. The `sql_condition` of the [sensitive dictionary](sens-dict-schema.md) selects rows for the dump. They do not know about each other.

### Schema
```python
{
    "data_sql_condition": [
        {
            "schema": "<schema_name: string>",             # Check only this schema
            "schema_mask": "<schema_regex_mask: string>",  # Or check schemas matching regex pattern
            "table": "<table_name: string>",               # Check only this table
            "table_mask": "<table_regex_mask: string>",    # Or check tables matching regex pattern
            "sql_condition": # Condition in raw SQL format for filtering the data to scan
                """
                <raw_SQL_WHERE_condition: string>
                """
        }
    ]
}
```
### Rule combinations
1. `table` or `table_mask` — the tables of the condition
   - To apply the condition to every table in the schema, use `"table_mask": "*"`.
2. `sql_condition` — the SQL condition for the `WHERE` section
   - Keyword `WHERE` into `sql_condition` is not required
3. Partitioned tables
   - A table gets only one condition. The scan takes the first one in this order: the exact name of the table, the
     exact names of the partitioned tables above it (the closest first), a mask for the table, masks for the tables
     above it. If several rules of one step match the table, the first of them is used: rules of a later file go
     before rules of an earlier file, and inside one file the rules go from top to bottom. To read a partition without
     the condition of its partitioned table, give the partition its own condition by its exact name, for example
     `"sql_condition": "true"`.
   - A condition for a parent with `INHERITS` works only for the parent. Its child tables are read without it.

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "data_sql_condition": [
        {
            "schema": "public",
            "table": "salaries",
            "sql_condition": """
                WHERE hire_date >= '2024-01-01' and hire_date <= '2024-02-01'
            """
        }
    ]
}
```

**Result**

For data scan of table `public.salaries` will be used only data by January 2024.

---

## 6. Section: `data_func`
### Purpose
Using custom SQL functions to detect sensitive fields and apply the appropriate masking function. 

### Schema
```python
{
    "data_func": {  
        "<field_type: string>": [
            {
                "scan_func_per_field": "<scan_function_for_whole_field: string>",  
                "anon_func": "<masking_rule_template_for_field: string>", 
            },   
            {
                "scan_func": "<scan_function_for_field_per_row: string>",  
                "anon_func": "<masking_rule_template_for_field: string>", 
                "n_count": "<how_many_checks_must_be_passed: integer>", 
            },
        ],
    }
}
```

| Key                   | Meaning                                                                                                                                             |
|-----------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| `field_type`          | PostgreSQL type (or custom type). `"anyelement"` applies to all types.                                                                              |
| `scan_func_per_field` | SQL function called once for the whole field. Must return Boolean.                                                                                  |
| `scan_func`           | SQL function called for each field value. Must return Boolean.                                                                                      |
| `anon_func`           | Masking rule for the field. **May contain the `%s` placeholder**, which is replaced with the field name; without it the rule is used as is. |
| `n_count`             | The field is considered sensitive if the scan function returned `True` at least `n` times for field values. Only with `scan_func`. (default: 1)       |

### Order of checks
1. Rules with `scan_func_per_field` go first, wherever they are in the list: rules for the field type, then rules for
   `anyelement`. Each such function is called once for the field, before the scan reads the data of the field, in
   both scan modes.
   - If the function returns `true`, the scan does not read the data of this field.
   - The function does not get `data_sql_condition` and `--scan-partial-rows`. If it reads data by itself, it reads
     the table as it is.
   - The function is called also for a field without values: all values are NULL, the table is empty, or
     `data_sql_condition` leaves no rows. A function that reads data must be ready for an empty table, for example
     must not divide by the number of rows.
2. Then rules with `scan_func` are checked from the top of the list: rules for the field type, then rules for
   `anyelement`. A rule matches when its function returns `true` for `n_count` values.
3. The order of rules sets both the result and the cost of the scan:
   - The field gets the function of the highest rule that matched.
   - When a rule matches, the functions of rules below it are not called for this field anymore. A function lower in
     the list is called only while the rules above have not matched.
   - In full mode, after a match the scan reads the next values of the field and calls only the functions of rules
     above with another `anon_func`. When no such rules are left, the scan of the field stops.

**`n_count` in full mode** is counted over all values of the field, not over a part of them. For a partitioned table it
is counted over all read partitions together, and a value that is in two partitions counts once. In partial mode the
scan reads the first rows of each partition, and `n_count` is counted over these rows of all partitions together.

> ⚠️ **Note**
> 
> Functions for `scan_func_per_field` must follow this template:
> ```sql
> CREATE OR REPLACE FUNCTION <schema>.<function_name>(
>   schema_name TEXT,
>   table_name TEXT,
>   field_name TEXT,
>   field_type TEXT
> )
> RETURNS boolean AS $$
> BEGIN
>   <function_logic>;
> END;
> $$ LANGUAGE plpgsql;
> ```
> 
> Functions for `scan_func` must follow this template:
> ```sql
> CREATE OR REPLACE FUNCTION <schema>.<function_name>(
>   value TEXT,
>   schema_name TEXT,
>   table_name TEXT,
>   field_name TEXT
> )
> RETURNS boolean AS $$
> BEGIN
>   <function_logic>;
> END;
> $$ LANGUAGE plpgsql;
> ```

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "data_func": {
        "anyelement": [
            {
                "scan_func_per_field": "custom_funcs.fulltext_search_by_organizations",
                "anon_func": "anon_funcs.digest(\"%s\", 'salt', 'md5')",
            },
            {
                "scan_func": "custom_funcs.is_employee_email",
                "anon_func": "anon_funcs.digest(\"%s\", 'salt', 'md5')",
                "n_count": 5
            }
        ]
    }
}
```

**Field Type Resolution Priorities:**

- Exact type match (`varchar(20)`, `numeric(10,2)`)
- Base type match (`varchar`, `numeric`)
- `anyelement`

**🏛️ Example Tables Structure with following dictionary matches**

| Schema       | Table     | Field                   | Is sensitive | Rule                           |
|--------------|-----------|-------------------------|--------------|--------------------------------|
| public       | employees | id                      | No           | -                              |
| public       | employees | full_name               | No           | -                              |
| public       | employees | email                   | Yes          | custom_funcs.is_employee_email |
| public       | employees | password                | No           | -                              |
| public       | employees | phone                   | No           | -                              |
| public       | employees | hire_date               | No           | -                              |
| public       | salaries  | employee_id             | No           | -                              |
| public       | salaries  | monthly_salary          | No           | -                              |
| public       | salaries  | currency                | No           | -                              |
| ecommerce    | orders    | product_id              | No           | -                              |
| ecommerce    | orders    | client_name             | No           | -                              |
| ecommerce    | orders    | client_phone            | No           | -                              |
| ecommerce    | orders    | client_delivery_address | No           | -                              |
| ecommerce    | orders    | count                   | No           | -                              |
| ecommerce    | orders    | created                 | No           | -                              |
| ecommerce    | orders    | status                  | No           | -                              |

---

## 7. Section: `data_const`
### Purpose
Detect sensitive fields by matching full or partial constants.

### Schema
```python
{
    "data_const": {
        "constants": [
            "<field_value_full: string>",
            {"rule": "<field_value_full: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ],
        "partial_constants": [
            "<field_value_partial: string>",
            {"rule": "<field_value_partial: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ]
    }
}
```
| Key                 | Meaning                                                       |
|---------------------|---------------------------------------------------------------|
| `constants`         | **Optional.** Matching full field value.                      |
| `partial_constants` | **Optional.** Matching substring anywhere in the field value. |

> ⚠️ **Note**
> 
> Must be specified one of `constants` or `partial_constants` 

Items of `constants` and `partial_constants` are [search rules](#rules-of-all-sections): `rule` is a full field value in `constants` and a substring in `partial_constants`.

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "data_const": {
        "constants": [
            "done",
        ],
        "partial_constants": [
            {"rule": "@example.com", "anon_func": "anon_funcs.partial_email(\"%s\")"},
        ]
    }
}
```

**🏛️ Example Tables Structure with following dictionary matches**

| Schema       | Table     | Field                   | Is sensitive | Rule         |
|--------------|-----------|-------------------------|--------------|--------------|
| public       | employees | id                      | No           | -            |
| public       | employees | full_name               | No           | -            |
| public       | employees | email                   | Yes          | @example.com |
| public       | employees | password                | No           | -            |
| public       | employees | phone                   | No           | -            |
| public       | employees | hire_date               | No           | -            |
| public       | salaries  | employee_id             | No           | -            |
| public       | salaries  | monthly_salary          | No           | -            |
| public       | salaries  | currency                | No           | -            |
| ecommerce    | orders    | product_id              | No           | -            |
| ecommerce    | orders    | client_name             | No           | -            |
| ecommerce    | orders    | client_phone            | No           | -            |
| ecommerce    | orders    | client_delivery_address | No           | -            |
| ecommerce    | orders    | count                   | No           | -            |
| ecommerce    | orders    | created                 | No           | -            |
| ecommerce    | orders    | status                  | Yes          | done         |

---

## 8. Section: `data_regex`
### Purpose
Detect sensitive data by scanning field values using regular expressions.

### Schema
```python
{
    "data_regex": {
        "rules": [
            "<regex_rule: string>",
            {"rule": "<regex_rule: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ]
    }
}
```
Items of `rules` are [search rules](#rules-of-all-sections): `rule` is a regular expression.


### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "data_regex": {
        "rules": [
            r"""[A-Za-z0-9]+([._-][A-Za-z0-9]+)*@[A-Za-z0-9-]+(\.[A-Za-z]{2,})+""",  # email
            {"rule": r"^(7?\d{10})$", "anon_func": "anon_funcs.partial(\"%s\",1,'******',2)"},  # phone 7XXXXXXXXXX
        ]
    }
}
```

**🏛️ Example Tables Structure with following dictionary matches**

| Schema       | Table     | Field                   | Is sensitive | Rule                                                            |
|--------------|-----------|-------------------------|--------------|-----------------------------------------------------------------|
| public       | employees | id                      | No           | -                                                               |
| public       | employees | full_name               | No           | -                                                               |
| public       | employees | email                   | Yes          | [A-Za-z0-9]+([._-][A-Za-z0-9]+)*@[A-Za-z0-9-]+(\.[A-Za-z]{2,})+ |
| public       | employees | password                | No           | -                                                               |
| public       | employees | phone                   | Yes          | ^(7?\d{10})$                                                    |
| public       | employees | hire_date               | No           | -                                                               |
| public       | salaries  | employee_id             | No           | -                                                               |
| public       | salaries  | monthly_salary          | No           | -                                                               |
| public       | salaries  | currency                | No           | -                                                               |
| ecommerce    | orders    | product_id              | No           | -                                                               |
| ecommerce    | orders    | client_name             | No           | -                                                               |
| ecommerce    | orders    | client_phone            | Yes          | ^(7?\d{10})$                                                    |
| ecommerce    | orders    | client_delivery_address | No           | -                                                               |
| ecommerce    | orders    | count                   | No           | -                                                               |
| ecommerce    | orders    | created                 | No           | -                                                               |
| ecommerce    | orders    | status                  | No           | -                                                               |

---

## 9. Section: `funcs`
### Purpose
Configure masking functions per PostgreSQL type.

### Schema
```python
{
    "funcs": {
        "<field_type: string>": "<masking_function_for_field_type: string>", 
        "default": "<universal_masking_function_for_all_field_types: string>"
    }
}
```

### ⚙️ Using this section

**📘 Example meta-dictionary**
```python
{
    "funcs": {
        "text": "anon_funcs.digest(\"%s\", 'salt_word', 'md5')",
        "numeric(10,2)": "anon_funcs.noise(\"%s\", 10)",
        "numeric": "anon_funcs.noise(\"%s\", 30)",
        "varchar(10)": "anon_funcs.random_string(10)",
        "varchar(20)": "anon_funcs.random_string(20)",
        "varchar": "anon_funcs.digest(\"%s\", 'varchar_salt_word', 'sha256')",
        "timestamp": "anon_funcs.dnoise(\"%s\",  interval '6 month')",
        "default": "anon_funcs.digest(\"%s\", 'MySecretSaltWord', 'sha256')"
    }
}
```

**Field Type Resolution Priorities:**

- Exact type match (`varchar(20)`, `numeric(10,2)`)
- Base type match (`varchar`, `numeric`)
- Function from `default`
- Built-in fallback function: `anon_funcs.digest("%s", 'salt_word', 'md5')`

---

## General meta-dict schema
```python
{
    "skip_rules": [
        {
            "schema": "<schema_name: string>",             # Skip this schema from scanning
            "schema_mask": "<schema_regex_mask: string>",  # Or skip from scanning schemas matching regex pattern
            "table": "<table_name: string>",               # Skip from scanning only this table
            "table_mask": "<table_regex_mask: string>",    # Or skip from scanning tables matching regex pattern
            "fields": [  # Skip from scanning fields of tables
                "<field_name: string>"
            ]
        }
    ],
    "include_rules": [
        {
            "schema": "<schema_name: string>",             # Include only this schema
            "schema_mask": "<schema_regex_mask: string>",  # Or include schemas matching regex pattern
            "table": "<table_name: string>",               # Include only this table
            "table_mask": "<table_regex_mask: string>",    # Or include tables matching regex pattern
            "fields": [  # Include only this fields of tables for scanning
                "<field_name: string>"
            ]
        }
    ],
    "field": {
        "rules": [
            "<field_name_regex: string>",
            {"rule": "<field_name_regex: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ],
        "constants": [
            "<field_name: string>",
            {"rule": "<field_name: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ]
    },
    "sens_pg_types": [
        "<field_type: string>",
    ],
    "data_sql_condition": [
        {
            "schema": "<schema_name: string>",             # Check only this schema
            "schema_mask": "<schema_regex_mask: string>",  # Or check schemas matching regex pattern
            "table": "<table_name: string>",               # Check only this table
            "table_mask": "<table_regex_mask: string>",    # Or check tables matching regex pattern
            "sql_condition": # Condition in raw SQL format for filtering the data to scan
                """
                <raw_SQL_WHERE_condition: string>
                """
        }
    ],
    "data_func": {  
        "<field_type: string>": [ 
            {
                "scan_func_per_field": "<scan_function_for_whole_field: string>",  
                "anon_func": "<masking_rule_template_for_field: string>", 
            },
            {
                "scan_func": "<scan_function_for_field_per_row: string>",  
                "anon_func": "<masking_rule_template_for_field: string>", 
                "n_count": "<how_many_checks_must_be_passed: integer>", 
            },
        ],
    },
    "data_const": {
        "constants": [
            "<field_value_full: string>",
            {"rule": "<field_value_full: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ],
        "partial_constants": [
            "<field_value_partial: string>",
            {"rule": "<field_value_partial: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ]
    },
    "data_regex": {
        "rules": [
            "<regex_rule: string>",
            {"rule": "<regex_rule: string>", "anon_func": "<masking_rule_template_for_field: string>"},
        ]
    },
    "funcs": {
        "<field_type: string>": "<masking_function_for_field_type: string>", 
        "default": "<universal_masking_function_for_all_field_types: string>"
    }
}
```
