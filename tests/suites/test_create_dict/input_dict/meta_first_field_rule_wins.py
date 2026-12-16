{
    "include_rules": [
        {"schema": "hr", "table": "employee", "fields": ["email"]}
    ],
    "field": {
        "rules": [
            {"rule": r"""^e""", "anon_func": "anon_funcs.digest(\"%s\"::text, 'rule_first', 'md5')::citext"},
            {"rule": r"""mail$""", "anon_func": "anon_funcs.digest(\"%s\"::text, 'rule_second', 'md5')::citext"}
        ]
    },
    "sens_pg_types": ["text", "varchar", "citext"]
}
