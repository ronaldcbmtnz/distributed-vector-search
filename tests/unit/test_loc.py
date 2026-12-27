"""J3-10: our code is counted once, by the job it does, and the count cannot go stale."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from tools import loc

SAMPLE = '''"""Module doc.

Two lines."""

import os  # code with a comment

# only a comment
TEXT = """not a doc:
a value of two lines"""


class Box:
    """Doc."""

    size = 1

    @property
    def area(self) -> int:
        """Doc."""
        return (
            self.size
            * 2
        )


def free() -> str:
    return os.sep
'''


def test_only_lines_with_code_count() -> None:
    lines = SAMPLE.splitlines()
    counted = [lines[n - 1].strip() for n in sorted(loc.code_lines(SAMPLE))]
    assert counted == [
        "import os  # code with a comment",
        'TEXT = """not a doc:',
        'a value of two lines"""',
        "class Box:",
        "size = 1",
        "@property",
        "def area(self) -> int:",
        "return (",
        "self.size",
        "* 2",
        ")",
        "def free() -> str:",
        "return os.sep",
    ]


def test_a_statement_on_the_line_of_a_docstring_counts() -> None:
    assert loc.code_lines('def f():\n    """Doc."""; return 1\n') == {1, 2}


def test_a_part_leaves_the_job_of_its_file() -> None:
    files = {"a.py": SAMPLE, "b.py": "x = 1\n"}
    claims = {"boxes": ["a.py:Box"], "rest": ["a.py", "b.py"], "nothing": []}
    assert loc.count_jobs(files, claims) == {"boxes": 8, "rest": 6, "nothing": 0}


@pytest.mark.parametrize(
    ("claims", "message"),
    [
        ({"one": ["a.py"]}, "no job claims b.py"),
        ({"one": ["a.py", "b.py", "c.py"]}, "no such file"),
        ({"one": ["a.py", "b.py", "a.py:Gone"]}, "no such definition"),
        ({"one": ["a.py", "b.py"], "two": ["b.py"]}, "claimed by «one» and by «two»"),
        ({"one": ["a.py", "b.py", "a.py:Box"], "two": ["a.py:Box.area"]}, "already holds"),
    ],
)
def test_a_claim_that_does_not_match_the_code_is_an_error(
    claims: dict[str, list[str]], message: str
) -> None:
    with pytest.raises(loc.LocError, match=message):
        loc.count_jobs({"a.py": SAMPLE, "b.py": "x = 1\n"}, claims)


def test_every_line_of_the_repository_is_counted_exactly_once() -> None:
    files = loc.python_files(loc.ROOT)
    total = loc.count(loc.ROOT)
    parts = [*total.ray.values(), *total.native.values(), *total.shared.values(), total.generated]
    assert sum(parts) == sum(len(loc.code_lines(source)) for source in files.values())
    assert loc.main([]) == 0


def _imported(files: dict[str, str], *entries: str) -> set[str]:
    """The files under src/ that the entry points import, directly or not (not the type-only)."""
    seen: set[str] = set()
    todo = [loc.SRC + entry for entry in entries]
    while todo:
        path = todo.pop()
        if path in seen or path not in files:
            continue
        seen.add(path)
        for node in ast.walk(ast.parse(files[path])):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                names = [node.module, *(f"{node.module}.{a.name}" for a in node.names)]
            for name in names:
                parts = ["src", *name.split(".")]
                todo.append("/".join(parts) + ".py")
                todo += ["/".join(parts[:n]) + "/__init__.py" for n in range(2, len(parts) + 1)]
    return seen


def test_what_is_called_shared_is_used_by_both_versions() -> None:
    """`core/replication.py` lives with the shared code and only the Ray version uses it."""
    files = loc.python_files(loc.ROOT)
    ray = _imported(files, "api/main_ray.py")
    native = _imported(files, "api/main_native.py", "native/node/__main__.py")
    for path, source in files.items():
        if not path.startswith(loc.SRC) or path.startswith(loc.CLIENT) or not source.strip():
            continue
        only_ray = loc._belongs(path, loc.ONLY_RAY)
        only_native = loc._belongs(path, loc.ONLY_NATIVE)
        assert not (only_ray and path in native), path
        assert not (only_native and path in ray), path
        if not (only_ray or only_native):
            assert path in ray and path in native, f"{path} is not shared"


def test_another_checkout_can_be_counted(tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
    (tmp_path / "src/dvs").mkdir(parents=True)
    (tmp_path / "src/dvs/config.py").write_text("x = 1\n", encoding="utf-8")
    assert loc.main(["--tree", str(tmp_path)]) == 1
    assert "there is no such file" in capsys.readouterr().err
