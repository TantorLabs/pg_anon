# 📖 Dict Check
> [🏠 Home](../../README.md#-operations) | [🔍 Scan](scan.md) | [💾 Dump](dump.md) | [🔬 View Fields](view-fields.md) | [📊 View Data](view-data.md)

## Overview

`pg_anon dict check` reads dictionary files and finds mistakes in them: wrong syntax, unknown sections or keys, wrong
values. It needs no database, so you can run it while you edit a dictionary, or in CI.

The command takes one or many files at once, of any kind: [meta-dictionary](../dicts/meta-dict-schema.md),
[sensitive](../dicts/sens-dict-schema.md), [non-sensitive](../dicts/non-sens-dict-schema.md) or
[tables dictionary](../dicts/tables-dictionary.md). It finds the kind of each file by its sections and checks each file
separately. The modes run the same check and stop before they connect to the database if a dictionary has problems.

The command does not check the database: it does not know if a table, a field or a masking function exists. The dump
writes [warnings](dump.md#checks-of-the-dictionaries) about tables and fields that do not exist.

The same check is the REST method `POST /api/stateless/dict/check`: see [REST API](../api.md#check-dictionaries).

---

## Run example

```commandline
pg_anon dict check meta_dict.py sens_dict.py
```

No output and exit code 0 mean that the files have no problems.

All dictionaries of a folder, for example in CI:

```commandline
pg_anon dict check dicts/*.py --json
```

A comma-separated list, as in the options of other commands, also works:

```commandline
pg_anon dict check meta_dict.py,sens_dict.py
```

---

## Output

### Text output

The command prints one line for each problem, then the total:

```
ERROR meta.py:3:19 data_regex.rules[0]: Invalid regular expression "([0-9]{16}": missing ), unterminated subpattern at position 0.
ERROR sens.py:6:13 dictionary[0].feilds: Unknown key "feilds". Allowed keys: "schema", "table", "fields", "sql_condition".
2 errors.
```

- `meta.py:3:19` — the file, the line and the column.
- `data_regex.rules[0]` — the path to the element.

### JSON output

With `--json` the command prints a list of problems, `[]` if there are none.

```json
[
  {
    "file": "meta.py",
    "path": ["data_regex", "rules", 0],
    "line": 3,
    "column": 19,
    "error": "Invalid regular expression \"([0-9]{16}\": missing ), unterminated subpattern at position 0."
  }
]
```

| Field | Meaning |
|---|---|
| `file` | The file name as it was given |
| `path` | Keys and numbers from the root of the dictionary. `[]` — the whole file. `null` — the problem has no place in the dictionary (a syntax error, a file that cannot be read) |
| `line`, `column` | The place in the file, from 1. `null` — the file cannot be read |
| `error` | What is wrong |

### Exit codes

| Code | Meaning |
|---|---|
| 0 | No problems |
| 1 | The files have problems |
| 2 | Wrong command, for example no files or an unknown option |

---

## Options

### Dict check options:

The command has no connection options.

| Option   | Required | Description |
|----------|----------|-------------|
| `file`   | Yes      | Positional. One or more dictionary files, separated by spaces or by commas. The kind of each file is found by its sections. |
| `--json` | No       | Print the problems as a JSON list. Default: text output. |
