import argparse
import asyncio
import sys
import uuid
from typing import Any

from pg_anon import PgAnonApp
from pg_anon.common.constants import (
    DEFAULT_DB_CONNECTIONS_PER_PROCESS,
    DEFAULT_PG_DUMP_PATH,
    DEFAULT_PG_RESTORE_PATH,
    DEFAULT_PROCESSES,
    DEFAULT_SCAN_PARTIAL_ROWS,
)
from pg_anon.common.dto import PgAnonResult, RunOptions
from pg_anon.common.enums import AnonMode, ResultCode, ScanMode, VerboseOptions
from pg_anon.common.utils import make_run_dir, parse_comma_separated_list, parse_pattern_list
from pg_anon.dicts.rules import mask_error
from pg_anon.modes.dict_check import run_dict_check
from pg_anon.version import __version__

# the command group that works with dictionary files without a database and without a run directory
DICT_COMMAND = "dict"


def regular_expression(value: str) -> str:
    """Check the regular expression of an option; "*" means all names."""
    error = mask_error(value)
    if error:
        raise argparse.ArgumentTypeError(error)
    return value


def common_parser() -> argparse.ArgumentParser:
    """Create the argument parser with common database connection options."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--db-host",
        type=str,
        required=True,
        help="""Database host""",
    )
    parser.add_argument(
        "--db-port",
        type=int,
        default=5432,
        help="""Database port""",
    )
    parser.add_argument(
        "--db-name",
        type=str,
        required=True,
        help="""Database name""",
    )
    parser.add_argument(
        "--db-user",
        type=str,
        required=True,
        help="""Database user""",
    )
    parser.add_argument(
        "--db-user-password",
        type=str,
        default="",
        help="""Database user password""",
    )
    parser.add_argument(
        "--db-passfile",
        type=str,
        default="",
        help="""Path to a file containing the password used for authentication""",
    )
    parser.add_argument(
        "--db-ssl-key-file",
        type=str,
        default="",
        help="""Path to the client SSL key file for secure connections""",
    )
    parser.add_argument(
        "--db-ssl-cert-file",
        type=str,
        default="",
        help="""Path to the client SSL certificate file""",
    )
    parser.add_argument(
        "--db-ssl-ca-file",
        type=str,
        default="",
        help="""Path to the CA certificate used to verify the server's certificate""",
    )
    parser.add_argument(
        "--config",
        help="""Path to configuration file of pg_anon in YAML""",
        type=str,
        default="",
    )
    parser.add_argument(
        "--version",
        help="""Show the version number and exit""",
        action="store_true",
    )
    parser.add_argument(
        "--verbose",
        dest="verbose",
        choices=[v.value for v in VerboseOptions],
        default=VerboseOptions.INFO.value,
        help="""Sets the log verbosity level: "info", "debug", "error". (default: %(default)s)""",
    )
    parser.add_argument(
        "--debug",
        help="""Enables debug mode (equivalent to "--verbose=debug") and adds extra debug logs.""",
        action="store_true",
    )
    parser.add_argument(
        "--application-name-suffix",
        type=str,
        default="",
        help="""Appends suffix for connection name. Just for comfortable automation.""",
    )
    parser.add_argument(
        "--internal-operation-id",
        type=str,
        default="",
        help="""Pre-generated operation ID. If not set, a random UUID is generated.""",
    )
    return parser


class DeprecatedOption(argparse.Action):
    """Store a value, warning when the option is invoked by a deprecated name."""

    def __init__(
        self,
        option_strings: list[str],
        dest: str,
        deprecated: tuple[str, ...] = (),
        hint: str = "",
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        self._deprecated = set(deprecated) or set(option_strings)
        self._hint = hint
        super().__init__(option_strings, dest, **kwargs)

    def __call__(
        self,
        parser: argparse.ArgumentParser,  # noqa: ARG002
        namespace: argparse.Namespace,
        values: Any,  # noqa: ANN401
        option_string: str | None = None,
    ) -> None:
        """Warn on a deprecated option name, then store the value as usual."""
        if option_string in self._deprecated:
            print(f"WARNING: {option_string} is deprecated{self._hint}", file=sys.stderr)
        setattr(namespace, self.dest, values)


def parallelism_common_parser() -> argparse.ArgumentParser:
    """Create the argument parser with parallelism options."""
    p = argparse.ArgumentParser(add_help=False)
    p.add_argument(
        "--db-connections",
        "--db-connections-per-process",
        dest="db_connections_per_process",
        action=DeprecatedOption,
        deprecated=("--db-connections-per-process",),
        hint=", use --db-connections instead",
        metavar="N",
        type=int,
        default=DEFAULT_DB_CONNECTIONS_PER_PROCESS,
        help="""Number of concurrent database connections. (default: %(default)s)""",
    )
    p.add_argument(
        "--processes",
        action=DeprecatedOption,
        hint=" and has no effect",
        metavar="N",
        type=int,
        default=DEFAULT_PROCESSES,
        help=argparse.SUPPRESS,
    )
    p.add_argument(
        "--disable-checks",
        action="store_true",
        help="""Disable the pre-flight check for available database connections.""",
    )

    return p


def scan_parser() -> argparse.ArgumentParser:
    """Create the argument parser with scan-specific options."""
    p = argparse.ArgumentParser(add_help=False)

    p.add_argument(
        "--meta-dict-file",
        dest="meta_dict_files",
        type=parse_comma_separated_list,
        required=True,
        help="Input file or comma-separated file list (spaces around commas are ignored) contains meta-dictionary, which was prepared manually. If several files are given, the rules of a later file have priority.",
    )
    p.add_argument(
        "--prepared-sens-dict-file",
        dest="prepared_sens_dict_files",
        type=parse_comma_separated_list,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains sensitive dictionary, which was obtained in previous use by option "--output-sens-dict-file" or prepared manually. If several files are given, the rules of a later file have priority.""",
    )
    p.add_argument(
        "--prepared-no-sens-dict-file",
        dest="prepared_no_sens_dict_files",
        type=parse_comma_separated_list,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains not sensitive dictionary, which was obtained in previous use by option "--output-no-sens-dict-file" or prepared manually. If several files are given, the rules of a later file have priority.""",
    )
    p.add_argument(
        "--keep-unmatched-prepared-rules",
        action="store_true",
        help="""Keep all rules of "--prepared-sens-dict-file" in the output sensitive dictionary as they are. By default the output keeps only the rules that match tables of the database, and only the fields that these tables have. Use it to keep rules for tables that will be created later.""",
    )

    p.add_argument(
        "--output-sens-dict-file",
        type=str,
        required=True,
        help="""Output file path for saving sensitive dictionary.""",
    )
    p.add_argument(
        "--output-no-sens-dict-file",
        type=str,
        default="",
        help="""Output file path for saving not sensitive dictionary.""",
    )

    p.add_argument(
        "--scan-mode",
        choices=[v.value for v in ScanMode],
        default=ScanMode.PARTIAL.value,
        help="""Defines whether to scan all data or only part of it ["full", "partial"] (default: %(default)s)""",
    )
    p.add_argument(
        "--scan-partial-rows",
        type=int,
        default=DEFAULT_SCAN_PARTIAL_ROWS,
        help="""In "--scan-mode=partial" defines amount of rows to scan (default: %(default)s). Actual rows count can be smaller after getting unique values.""",
    )

    p.add_argument(
        "--save-dicts",
        action="store_true",
        help="""Duplicate all input and output dictionaries into the operation's run directory under "pg_anon_runs". It can be useful for debugging or integration purposes.""",
    )

    return p


def add_schema_filter_options(p: argparse.ArgumentParser, target: str) -> None:
    """Add the schema name and mask options to the parser."""
    p.add_argument(
        "--schema-name",
        dest="schema_names",
        type=parse_pattern_list,
        help=f"""One schema name or a comma-separated list to keep in the {target}. Other schemas are left out.""",
    )
    p.add_argument(
        "--schema-mask",
        dest="schema_masks",
        type=parse_pattern_list,
        help=f"""One regular expression or a comma-separated list to select the schemas to keep in the {target}.""",
    )
    p.add_argument(
        "--exclude-schema-name",
        dest="exclude_schema_names",
        type=parse_pattern_list,
        help=f"""One schema name or a comma-separated list to leave out of the {target}, with both structure and data. Has priority over the options that keep schemas.""",
    )
    p.add_argument(
        "--exclude-schema-mask",
        dest="exclude_schema_masks",
        type=parse_pattern_list,
        help=f"""One regular expression or a comma-separated list to select the schemas to leave out of the {target}. Has priority over the options that keep schemas.""",
    )


def dump_parser() -> argparse.ArgumentParser:
    """Create the argument parser with dump-specific options."""
    p = argparse.ArgumentParser(add_help=False)
    p.add_argument(
        "--prepared-sens-dict-file",
        dest="prepared_sens_dict_files",
        type=parse_comma_separated_list,
        required=True,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains sensitive dictionary, which was generated by the create-dict (scan) mode or created manually. If several files are given, the rules of a later file have priority.""",
    )
    p.add_argument(
        "--partial-tables-dict-file",
        dest="partial_tables_dict_files",
        type=parse_comma_separated_list,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains tables dictionary for include specific tables in the dump. All tables not listed in these files will be excluded. These files must be prepared manually (acts as a whitelist). With several files, the order of files does not matter: the tables of all files count.""",
    )
    p.add_argument(
        "--partial-tables-exclude-dict-file",
        dest="partial_tables_exclude_dict_files",
        type=parse_comma_separated_list,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains tables dictionary for exclude specific tables from the dump. All tables listed in these files will be excluded. These files must be prepared manually (acts as a blacklist). With several files, the order of files does not matter: the tables of all files count.""",
    )
    add_schema_filter_options(p, "dump")
    p.add_argument(
        "--dbg-stage-1-validate-dict",
        action="store_true",
        help="""Validate dictionary, show the tables and run SQL queries without data export.""",
    )
    p.add_argument(
        "--dbg-stage-2-validate-data",
        action="store_true",
        help="""Validate data, show the tables and run SQL queries with data export in prepared database.""",
    )
    p.add_argument(
        "--dbg-stage-3-validate-full",
        action="store_true",
        help="""Makes all logic with "limit" in SQL queries.""",
    )
    p.add_argument(
        "--clear-output-dir",
        action="store_true",
        help="""Clears the output directory from previous dumps or other files.""",
    )
    p.add_argument(
        "--pg-dump",
        type=str,
        default=DEFAULT_PG_DUMP_PATH,
        help="""Path to the pg_dump Postgres tool (default: %(default)s).""",
    )
    p.add_argument(
        "--output-dir",
        type=str,
        default="",
        help="""Output directory for dump files.""",
    )
    p.add_argument(
        "--save-dicts",
        action="store_true",
        help="""Duplicate all input dictionaries into the operation's run directory under "pg_anon_runs". It can be useful for debugging or integration purposes.""",
    )
    p.add_argument(
        "--ignore-privileges",
        help="Ignore privileges from source db",
        action="store_true",
        default=False,
    )
    p.add_argument(
        "--pg-dump-options",
        type=str,
        default=None,
        help="Additional options passed directly to pg_dump utility.",
    )
    p.add_argument(
        "--allow-fdw-credentials",
        action="store_true",
        default=False,
        help="Allow FDW user-mapping credentials into the dump (blocked by default).",
    )

    return p


def restore_parser() -> argparse.ArgumentParser:
    """Create the argument parser with restore-specific options."""
    p = argparse.ArgumentParser(add_help=False)

    p.add_argument(
        "--input-dir",
        type=str,
        required=True,
        help="""Path to the directory containing dump files created in dump mode. """,
    )
    p.add_argument(
        "--partial-tables-dict-file",
        dest="partial_tables_dict_files",
        type=parse_comma_separated_list,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains tables dictionary to restore only the listed tables. All tables not listed in these files will be excluded. These files must be prepared manually (acts as a whitelist). With several files, the order of files does not matter: the tables of all files count.""",
    )
    p.add_argument(
        "--partial-tables-exclude-dict-file",
        dest="partial_tables_exclude_dict_files",
        type=parse_comma_separated_list,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains tables dictionary to exclude the listed tables from the restore. All tables listed in these files will be excluded. These files must be prepared manually (acts as a blacklist). With several files, the order of files does not matter: the tables of all files count.""",
    )
    add_schema_filter_options(p, "restore")
    p.add_argument(
        "--db-connections",
        "--db-connections-per-process",
        dest="db_connections_per_process",
        action=DeprecatedOption,
        deprecated=("--db-connections-per-process",),
        hint=", use --db-connections instead",
        metavar="N",
        type=int,
        default=DEFAULT_DB_CONNECTIONS_PER_PROCESS,
        help="""Number of concurrent database connections, also passed to pg_restore as -j. (default: %(default)s)""",
    )
    p.add_argument(
        "--disable-checks",
        action="store_true",
        help="""Disable pre-flight checks: PostgreSQL version compatibility and available database connections.""",
    )
    p.add_argument(
        "--seq-init-by-max-value",
        action="store_true",
        help="""Initialize sequences based on maximum values. Otherwise, the sequences will be initialized based on the values of the source database. """,
    )
    p.add_argument(
        "--drop-custom-check-constr",
        action="store_true",
        help="""Drops all CHECK constraints that contain user-defined procedures to avoid performance degradation during data loading. """,
    )
    p.add_argument(
        "--pg-restore",
        type=str,
        default=DEFAULT_PG_RESTORE_PATH,
        help="""Path to the pg_restore Postgres tool (default: %(default)s).""",
    )
    group = p.add_mutually_exclusive_group()
    group.add_argument(
        "--clean-db",
        action="store_true",
        help="""Replace objects from the dump and keep existing schemas. Mutually exclusive with "--drop-db".""",
    )
    group.add_argument(
        "--drop-db",
        action="store_true",
        help="""Drop the target database before restore. Not available in sync-data-restore. Mutually exclusive with "--clean-db".""",
    )
    p.add_argument(
        "--save-dicts",
        action="store_true",
        help="""Duplicate all input dictionaries into the operation's run directory under "pg_anon_runs". It can be useful for debugging or integration purposes.""",
    )
    p.add_argument(
        "--ignore-privileges",
        help="Ignore privileges from source db",
        action="store_true",
        default=False,
    )

    p.add_argument(
        "--pg-restore-options",
        type=str,
        default=None,
        help="Additional options passed directly to pg_restore utility.",
    )
    p.add_argument(
        "--keep-fdw-user-mappings",
        action="store_true",
        default=False,
        help="Restore FDW user mappings instead of stripping them (stripped by default).",
    )

    return p


def view_fields_parser() -> argparse.ArgumentParser:
    """Create the argument parser with view-fields-specific options."""
    p = argparse.ArgumentParser(add_help=False)

    p.add_argument(
        "--prepared-sens-dict-file",
        dest="prepared_sens_dict_files",
        type=parse_comma_separated_list,
        required=True,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains sensitive dictionary, which was generated by the create-dict (scan) mode or created manually. If several files are given, the rules of a later file have priority.""",
    )
    p.add_argument(
        "--view-only-sensitive-fields",
        action="store_true",
        help="""Displays only sensitive fields.""",
    )
    p.add_argument(
        "--fields-count",
        type=int,
        default=None,
        help="""Limits the number of fields in the output, applied after all filters. (default: no limit)""",
    )
    p.add_argument(
        "--schema-name",
        type=str,
        default="",
        help="""Filter by schema name.""",
    )
    p.add_argument(
        "--schema-mask",
        type=regular_expression,
        default="",
        help="""Filter by schema name using a regular expression. "*" means all schemas.""",
    )
    p.add_argument(
        "--table-name",
        type=str,
        default="",
        help="""Filter by table name.""",
    )
    p.add_argument(
        "--table-mask",
        type=regular_expression,
        default="",
        help="""Filter by table name using a regular expression. "*" means all tables.""",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="""Outputs results in JSON format instead of a table.""",
    )
    p.add_argument(
        "--orm-dict-file",
        type=str,
        default=None,
        help="""Path to a JSON file with the ORM storage structure (e.g. generated from 1C:Enterprise metadata). When specified, table and field names in the output are replaced with their ORM names. Names missing from the file are shown as is.""",
    )

    return p


def view_data_parser() -> argparse.ArgumentParser:
    """Create the argument parser with view-data-specific options."""
    p = argparse.ArgumentParser(add_help=False)

    p.add_argument(
        "--prepared-sens-dict-file",
        dest="prepared_sens_dict_files",
        type=parse_comma_separated_list,
        required=True,
        help="""Input file or comma-separated file list (spaces around commas are ignored) contains sensitive dictionary, which was generated by the create-dict (scan) mode or created manually. If several files are given, the rules of a later file have priority.""",
    )
    p.add_argument(
        "--schema-name",
        type=str,
        required=True,
        help="""Schema name.""",
    )
    p.add_argument(
        "--table-name",
        type=str,
        required=True,
        help="""Table name.""",
    )
    p.add_argument(
        "--limit",
        type=int,
        default=100,
        help="""Number of rows to display. (default: %(default)s)""",
    )
    p.add_argument(
        "--offset",
        type=int,
        default=0,
        help="""Row offset for pagination. (default: %(default)s)""",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="""Outputs results in JSON format instead of a table.""",
    )

    return p


def get_arg_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser with all subcommands."""
    parser = argparse.ArgumentParser(
        prog="pg_anon",
        description="Data masking tool for PostgreSQL.",
    )

    sub = parser.add_subparsers(dest="mode", help="Work mode", required=True)

    sub.add_parser(
        "init",
        parents=[common_parser()],
        help="""Creates the "anon_funcs" schema in the source database and loads the predefined SQL functions.""",
    )

    sub.add_parser(
        "create-dict",
        parents=[common_parser(), parallelism_common_parser(), scan_parser()],
        help="""Analyzes PostgreSQL database to detect potentially sensitive data and generate dictionaries files""",
    )

    # Dump modes
    for mode_name, help_text in [
        ("dump", "Creates a masked backup using rules from the sensitive dictionary."),
        ("sync-struct-dump", "Creates a backup containing only the database structure, without data."),
        ("sync-data-dump", "Creates a backup containing only masked data, without the database structure."),
    ]:
        sub.add_parser(
            mode_name,
            parents=[common_parser(), parallelism_common_parser(), dump_parser()],
            help=help_text,
        )

    # Restore modes
    for mode_name, help_text in [
        ("restore", "Restores a masked backup created by pg_anon in the dump mode."),
        ("sync-struct-restore", "Restores only the database structure."),
        ("sync-data-restore", "Restores data only, from a masked backup."),
    ]:
        sub.add_parser(
            mode_name,
            parents=[common_parser(), restore_parser()],
            help=help_text,
        )

    sub.add_parser(
        "view-fields",
        parents=[common_parser(), view_fields_parser()],
        help="""Displays how database fields match the masking rules.""",
    )

    sub.add_parser(
        "view-data",
        parents=[common_parser(), view_data_parser()],
        help="""Displays masked table data without creating a dump.""",
    )

    _add_dict_parser(sub)

    # backward compatibility
    parser.add_argument("--mode", help=argparse.SUPPRESS)  # hidden in help
    return parser


def _dict_files(value: str) -> list[str]:
    """Split one argument of "dict check" into file names, as the file list options do."""
    names = parse_comma_separated_list(value)
    if not names:
        raise argparse.ArgumentTypeError("the list of files is empty")
    return names


def _add_dict_parser(subparsers: argparse._SubParsersAction) -> None:
    """Add the "dict" command group: work with dictionary files without a database."""
    parser = subparsers.add_parser(
        DICT_COMMAND,
        help="Works with dictionary files without a database.",
        description="Works with dictionary files without a database. To make dictionaries from a database, use create-dict.",
    )
    commands = parser.add_subparsers(dest="dict_command", required=True)

    check = commands.add_parser(
        "check",
        help="Checks dictionary files and prints the problems.",
        description="Checks dictionary files and prints the problems. The kind of each file is found by its sections.",
    )
    check.add_argument(
        "files",
        nargs="+",
        metavar="file",
        type=_dict_files,
        help="Dictionary files, separated by spaces or by commas as in the options of other commands.",
    )
    check.add_argument("--json", action="store_true", help="Print the problems as a JSON list.")


def normalize_legacy_mode_args(argv: list[str]) -> list[str]:
    """Convert legacy --mode flag syntax to subcommand-style arguments."""
    if "--mode" not in argv and not any(a.startswith("--mode=") for a in argv):
        return argv

    new_argv = []
    mode = None
    skip_next = False

    for i, arg in enumerate(argv):
        if skip_next:
            skip_next = False
            continue

        if arg == "--mode":
            mode = argv[i + 1]
            skip_next = True
        elif arg.startswith("--mode="):
            mode = arg.split("=", 1)[1]
        else:
            new_argv.append(arg)

    if mode:
        return [mode, *new_argv]

    return argv


def build_run_options(cli_run_params: list[str] | None = None) -> RunOptions:
    """Parse CLI arguments and construct a RunOptions instance."""
    if cli_run_params is None:
        cli_run_params = sys.argv[1:]

    # Handle --version before subcommand parsing
    if "--version" in cli_run_params:
        print(f"Version {__version__}")
        sys.exit(0)

    cli_run_params = normalize_legacy_mode_args(cli_run_params)

    parser = get_arg_parser()
    if cli_run_params and cli_run_params[0] == DICT_COMMAND:
        parser.error('the "dict" commands have no --mode form: use "pg_anon dict ..."')
    args_parsed = parser.parse_args(cli_run_params)
    args_dict = vars(args_parsed)

    if args_dict.get("debug") or args_dict.get("verbose") == VerboseOptions.DEBUG.value:
        args_dict["debug"] = True
        args_dict["verbose"] = VerboseOptions.DEBUG.value

    if args_dict.get("scan_mode"):
        args_dict["scan_mode"] = ScanMode(args_dict["scan_mode"])

    if args_dict.get("verbose"):
        args_dict["verbose"] = VerboseOptions(args_dict["verbose"])

    internal_operation_id = args_dict.pop("internal_operation_id", None) or str(uuid.uuid4())
    run_dir = make_run_dir(internal_operation_id)

    args_dict.update(
        {
            "pg_anon_version": __version__,
            "internal_operation_id": internal_operation_id,
            "run_dir": run_dir,
            "mode": AnonMode(args_dict["mode"]),
        }
    )
    return RunOptions(**args_dict)


async def run_pg_anon(cli_run_params: list[str] | None = None) -> PgAnonResult:
    """Run pg_anon."""
    options = build_run_options(cli_run_params)

    if options.version:
        print(f"Version {options.pg_anon_version}")
        sys.exit(0)

    return await PgAnonApp(options).run()


def main(argv: list[str] | None = None) -> None:
    """Entry point for the pg_anon CLI."""
    if argv is None:
        argv = sys.argv[1:]

    # the "dict" commands need no database and no run directory
    if argv and argv[0] == DICT_COMMAND:
        args = get_arg_parser().parse_args(argv)
        files = [name for names in args.files for name in names]
        sys.exit(run_dict_check(files, as_json=args.json))

    result = asyncio.run(run_pg_anon(argv))
    if result.result_code == ResultCode.FAIL:
        sys.exit(1)
