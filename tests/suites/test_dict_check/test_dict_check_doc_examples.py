from __future__ import annotations

import re
from pathlib import Path

from pg_anon.dicts.kinds import KIND_OF_SECTION

ROOT = Path(__file__).resolve().parents[3]
PAGES = [*sorted((ROOT / "docs").rglob("*.md")), ROOT / "README.md"]
# Lower bound: the number of examples found in the pages now.
AT_LEAST = 13
# Examples shortened on purpose with "...": page and number of the block on the page.
SHORTENED = {("README.md", 9)}
SECTION_KEY = re.compile(r"[\"'](" + "|".join(KIND_OF_SECTION) + r")[\"']\s*:")


def dictionary_examples() -> list[tuple[str, int, str]]:
    """Return the blocks of the pages that are whole dictionaries, not schemas with <placeholders>."""
    examples = []
    for page in PAGES:
        blocks = re.findall(r"```\w*\n(.*?)```", page.read_text(encoding="utf-8"), re.S)
        for number, block in enumerate(blocks):
            text = block.strip()
            if not text.startswith("{") or not SECTION_KEY.search(text) or re.search(r"<[^>\n]*>", text):
                continue
            examples.append((str(page.relative_to(ROOT)), number, text))
    return examples


def test_documentation_examples_are_accepted(run_check, write_dict):
    examples = [example for example in dictionary_examples() if example[:2] not in SHORTENED]

    assert len(examples) >= AT_LEAST
    for page, number, text in examples:
        name = write_dict(f"example_{number}.py", text)
        assert run_check(name) == (0, []), f"{page}, block {number}"
