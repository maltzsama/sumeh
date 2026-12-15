"""
Run the code examples of the user-facing docs so they cannot rot.

Every ```python block of README.md, docs/quickstart.md and a few engine/generator
pages is extracted and executed in a scratch directory that holds the sample
files the examples read (customers.csv, rules.csv, ...).

Blocks that cannot run in CI (cloud credentials, clusters, files that do not
exist) must be marked in the markdown with an HTML comment on the line before
the fence, which is invisible once rendered:

    <!-- skip-test: needs bigquery credentials -->
    ```python
    ...
    ```

Skipped blocks are still compiled, and every ``<engine>.validate(...)`` call in
them is bound against the real signature, so a renamed parameter fails here.

README blocks are independent of each other. Blocks of the other pages share one
namespace per page, in document order, like a tutorial.
"""

import ast
import importlib
import inspect
import re
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import pytest

ROOT = Path(__file__).resolve().parents[2]

DOC_FILES = [
    "README.md",
    "docs/quickstart.md",
    "docs/sumeh/engines/engines.md",
    "docs/sumeh/generators.md",
]
SHARED_NAMESPACE_FILES = {f for f in DOC_FILES if f != "README.md"}

ENGINES = {
    "pandas",
    "polars",
    "pyspark",
    "dask",
    "ray",
    "pyflink",
    "duckdb",
    "bigquery",
    "snowflake",
    "redshift",
    "athena",
    "trino",
    "doris",
}
OPTIONAL_MODULES = {
    "polars",
    "duckdb",
    "dask",
    "pyspark",
    "ray",
    "sqlalchemy",
    "requests",
}

SKIP_MARKER = re.compile(r"^\s*<!--\s*skip-test:\s*(.*?)\s*-->\s*$")
FENCE = re.compile(r"^```\s*([\w+-]*)\s*$")

SAMPLE_CSV = """customer_id,user_id,email,age,status,first_name,last_name,salary,country,revenue
1,1,ana@example.com,30,active,Ana,Silva,50000,BR,3500
2,2,bob@example.com,35,inactive,Bob,Jones,50000,US,3500
3,3,carla@example.com,40,pending,Carla,Meyer,50000,DE,3500
"""


@dataclass
class Block:
    file: str
    line: int
    lang: str
    source: str
    skip_reason: Optional[str]

    @property
    def id(self) -> str:
        return f"{self.file}:{self.line}"


def extract_blocks(rel_path: str) -> List[Block]:
    lines = (ROOT / rel_path).read_text(encoding="utf-8").splitlines()
    blocks: List[Block] = []
    i = 0
    while i < len(lines):
        m = FENCE.match(lines[i])
        if not m or not m.group(1):
            i += 1
            continue
        lang, start = m.group(1), i
        j = i + 1
        while j < len(lines) and not lines[j].startswith("```"):
            j += 1
        reason = None
        k = start - 1
        while k >= 0 and not lines[k].strip():
            k -= 1
        if k >= 0:
            marker = SKIP_MARKER.match(lines[k])
            if marker:
                reason = marker.group(1)
        blocks.append(
            Block(rel_path, start + 1, lang, "\n".join(lines[start + 1 : j]), reason)
        )
        i = j + 1
    return blocks


ALL_BLOCKS: List[Block] = [b for f in DOC_FILES for b in extract_blocks(f)]
PYTHON_BLOCKS = [b for b in ALL_BLOCKS if b.lang == "python"]
CLI_BLOCKS = [
    b
    for b in ALL_BLOCKS
    if b.lang in {"bash", "sh", "console"}
    and any(ln.startswith("sumeh ") for ln in b.source.splitlines())
]
RULES_CSV = next(
    b for b in ALL_BLOCKS if b.file == "README.md" and b.lang == "csv"
).source

_shared: Dict[str, dict] = {}


@pytest.fixture
def workdir(tmp_path, monkeypatch):
    """Scratch directory with the sample files the examples read."""
    (tmp_path / "data").mkdir()
    for name in (
        "customers.csv",
        "data.csv",
        "users.csv",
        "large.csv",
        "data/part.csv",
    ):
        (tmp_path / name).write_text(SAMPLE_CSV)
    (tmp_path / "rules.csv").write_text(RULES_CSV)
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _require_optional_modules(source: str) -> None:
    tree = ast.parse(source)
    for node in ast.walk(tree):
        names = []
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names = [node.module]
            if node.module == "sumeh":
                names += [a.name for a in node.names]
        for name in names:
            top = name.split(".")[0]
            if top in OPTIONAL_MODULES:
                pytest.importorskip(top)
    if "pyspark" in source and shutil.which("java") is None:
        pytest.skip("pyspark examples need Java")


def _engine_aliases(tree: ast.AST) -> Dict[str, str]:
    """Map local names to sumeh engine names (``from sumeh import duckdb as sd``)."""
    aliases = {name: name for name in ENGINES}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "sumeh":
            for a in node.names:
                if a.name in ENGINES:
                    aliases[a.asname or a.name] = a.name
    return aliases


def _check_validate_calls(block: Block) -> int:
    """Bind every ``<engine>.validate(...)`` call against the real signature."""
    tree = ast.parse(block.source)
    aliases = _engine_aliases(tree)
    checked = 0
    for node in ast.walk(tree):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "validate"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id in aliases
        ):
            continue
        engine = aliases[node.func.value.id]
        try:
            module = importlib.import_module(f"sumeh.engines.{engine}")
        except ImportError:
            continue  # optional dependency missing in this environment
        signature = inspect.signature(module.validate)
        args = [None] * len(node.args)
        kwargs = {kw.arg: None for kw in node.keywords if kw.arg}
        try:
            signature.bind(*args, **kwargs)
        except TypeError as exc:
            pytest.fail(
                f"{block.id}: {engine}.validate{signature} does not accept the "
                f"documented call: {exc}"
            )
        checked += 1
    return checked


def test_blocks_were_found():
    assert len([b for b in PYTHON_BLOCKS if b.file == "README.md"]) > 10
    assert any(b.file == "docs/quickstart.md" for b in PYTHON_BLOCKS)
    assert CLI_BLOCKS


def test_skip_markers_have_a_reason():
    for block in ALL_BLOCKS:
        if block.skip_reason is not None:
            assert block.skip_reason, f"{block.id}: skip-test needs a reason"


@pytest.mark.parametrize("block", PYTHON_BLOCKS, ids=lambda b: b.id)
def test_python_block(block: Block, workdir):
    compiled = compile(block.source, block.id, "exec")

    if block.skip_reason is not None:
        _check_validate_calls(block)
        return

    _require_optional_modules(block.source)

    if block.file in SHARED_NAMESPACE_FILES:
        namespace = _shared.setdefault(block.file, {"__name__": "__docs__"})
    else:
        namespace = {"__name__": "__docs__"}
    exec(compiled, namespace)


def _cli_commands(source: str) -> List[List[str]]:
    joined = re.sub(r"\\\n", " ", source)
    commands = []
    for line in joined.splitlines():
        line = line.strip()
        if line.startswith("sumeh "):
            commands.append(shlex.split(line))
    return commands


@pytest.mark.parametrize("block", CLI_BLOCKS, ids=lambda b: b.id)
def test_cli_block(block: Block, workdir):
    if block.skip_reason is not None:
        pytest.skip(block.skip_reason)
    for command in _cli_commands(block.source):
        engine = command[command.index("--engine") + 1] if "--engine" in command else ""
        if engine:
            pytest.importorskip(engine)
        result = subprocess.run(
            [sys.executable, "-c", "from sumeh.cli import main; main()", *command[1:]],
            cwd=workdir,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert result.returncode == 0, (
            f"{block.id}: `{' '.join(command)}` exited with {result.returncode}\n"
            f"{result.stdout}\n{result.stderr}"
        )


STALE_PATTERNS = {
    r"\bmin_value\b": "RuleDefinition has no min_value; is_between uses value=[min, max]",
    r"\ballowed_values\b": "RuleDefinition has no allowed_values; use value=[...]",
    r"\brule_model\b": "rule_model is a deprecated alias; import rule_definition",
    r"\bcon=": "duckdb.validate takes `connection`, not `con`",
    r"RuleDefinition\(\*\*": "use RuleDefinition.from_dict(row) for rows with extra columns",
    r"\btotal_rules\b": "ValidationReport has no total_rules",
}


def test_code_blocks_do_not_use_removed_api():
    offenders = []
    for block in ALL_BLOCKS:
        if block.lang not in {"python", "bash", "sh", "console"}:
            continue
        for pattern, why in STALE_PATTERNS.items():
            for m in re.finditer(pattern, block.source):
                line = block.line + 1 + block.source.count("\n", 0, m.start())
                offenders.append(f"{block.file}:{line}: {why}")
    # Pages that are not executed above are checked too.
    for page in sorted((ROOT / "docs").rglob("*.md")):
        rel = str(page.relative_to(ROOT))
        if rel in DOC_FILES or page.name == "CHANGELOG.md":
            continue
        for block in extract_blocks(rel):
            for pattern, why in STALE_PATTERNS.items():
                if re.search(pattern, block.source):
                    offenders.append(f"{rel}:{block.line}: {why}")
    assert not offenders, "\n".join(offenders)
