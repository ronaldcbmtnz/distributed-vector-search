"""The scenario catalog of phase 3 (experiments/scenarios_f3.yaml, plan phase 3, agreement B1).

One entry per run: what is run, the claim under test and the prediction. Everything is checked when
the catalog is loaded (the arguments with the parser of the tool itself), so a typo stops a campaign
before its first run and not in the middle. `prediction_commit` tells which commit fixed an entry:
the proof that the prediction was written before the run.
"""

from __future__ import annotations

import contextlib
import io
import re
import subprocess
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from experiments import runner_native
from experiments.faults_native import IDLE_ROLE, NODES, FaultError, parse_fault

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "experiments" / "scenarios_f3.yaml"
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,59}")
TEXTS = ("line", "author", "title", "workload", "claim", "prediction", "refuted_if")
OPTIONAL = {"course", "tool", "args", "faults", "config", "minority_probe", "campaign"}
TOOLS: dict[str, frozenset[str] | None] = {
    "runner_native": None,  # checked with its own parser
    "cluster_restart": frozenset({"nodes", "vectors", "rounds", "watch"}),
}
RESERVED = {"run-id", "output-dir", "fault"}  # set by exp_native, or by `faults`


class CatalogError(ValueError):
    """The catalog, or what was asked of it, is not valid."""


class _UniqueKeys(yaml.SafeLoader):
    """YAML keeps the last of two equal keys in silence: here a prediction would vanish."""

    def construct_mapping(self, node: Any, deep: bool = False) -> dict[Any, Any]:
        seen = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)
            if key in seen:
                raise CatalogError(f"line {key_node.start_mark.line + 1}: {key!r} is repeated")
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


@dataclass(frozen=True)
class Scenario:
    name: str
    course: tuple[str, ...]
    texts: Mapping[str, str]
    tool: str = "runner_native"
    args: Mapping[str, Any] = field(default_factory=dict)
    faults: tuple[str, ...] = ()
    config: Mapping[str, Any] = field(default_factory=dict)
    minority_probe: tuple[str, ...] = ()
    campaign: bool = True

    @property
    def run_id(self) -> str:
        return f"f3-{self.name}"

    @property
    def probes_reads(self) -> bool:
        return self.tool == "runner_native" and bool(self.args.get("probe-reads"))

    @property
    def idle_nodes(self) -> int:
        """How many nodes that lead nothing the faults need (`idle:2` needs two)."""
        nodes = (parse_fault(f).target.partition("/")[0] for f in self.faults)
        return max((int(n.partition(":")[2]) for n in nodes if IDLE_ROLE.fullmatch(n)), default=0)

    def argv(self) -> list[str]:
        """The arguments of the tool, without the run id."""
        out: list[str] = []
        for key, value in self.args.items():
            if value is True:
                out.append(f"--{key}")
            elif value is False:
                out += ["--no-final-reads"] if key == "final-reads" else []
            else:
                out += [f"--{key}", str(value)]
        for fault in self.faults:
            out += ["--fault", fault]
        return out


def _parse(name: Any, raw: Any) -> Scenario:
    if not isinstance(name, str) or not NAME.fullmatch(name):
        raise CatalogError(f"{name!r}: a name is 1..60 letters, digits, '.', '_' or '-'")
    if not isinstance(raw, dict):
        raise CatalogError(f"{name}: expected a mapping")
    unknown = sorted(set(raw) - set(TEXTS) - OPTIONAL)
    if unknown:
        raise CatalogError(f"{name}: unknown fields {unknown}")
    texts = {key: str(raw.get(key) or "").strip() for key in TEXTS}
    empty = [key for key, text in texts.items() if not text]
    if empty:
        raise CatalogError(f"{name}: empty fields {empty}")
    course = tuple(str(c) for c in raw.get("course") or [])
    if not course:
        raise CatalogError(f"{name}: `course` needs at least one ID (F0, P1...)")
    tool = raw.get("tool", "runner_native")
    if tool not in TOOLS:
        raise CatalogError(f"{name}: unknown tool {tool!r}; known: {sorted(TOOLS)}")
    args = dict(raw.get("args") or {})
    if RESERVED & set(args):
        raise CatalogError(f"{name}: {sorted(RESERVED & set(args))} cannot go in `args`")
    faults = tuple(str(f) for f in raw.get("faults") or [])
    if faults and tool == "runner_native":
        args.setdefault("probe-reads", True)
    scenario = Scenario(
        name=name,
        course=course,
        texts=texts,
        tool=tool,
        args=args,
        faults=faults,
        config=dict(raw.get("config") or {}),
        minority_probe=tuple(str(n) for n in raw.get("minority_probe") or []),
        campaign=raw.get("campaign", True) is not False,
    )
    _check(scenario)
    return scenario


def _check(s: Scenario) -> None:
    allowed = TOOLS[s.tool]
    if allowed is not None:
        if s.faults or s.minority_probe:
            raise CatalogError(f"{s.name}: {s.tool} takes no `faults` and no `minority_probe`")
        if set(s.args) - allowed:
            raise CatalogError(f"{s.name}: {s.tool} has no {sorted(set(s.args) - allowed)}")
        return
    errors = io.StringIO()
    try:
        with contextlib.redirect_stderr(errors):
            parsed = runner_native._parser().parse_args(["--run-id", s.run_id, *s.argv()])
        runner_native._validate(parsed)
        kinds = {parse_fault(f).kind for f in s.faults}
        _ = s.idle_nodes
    except SystemExit:
        reason = errors.getvalue().strip().splitlines()[-1]
        raise CatalogError(f"{s.name}: {reason}") from None
    except (ValueError, FaultError) as exc:
        raise CatalogError(f"{s.name}: {exc}") from exc
    if s.minority_probe and (kinds != {"partition"} or not set(s.minority_probe) <= set(NODES)):
        raise CatalogError(f"{s.name}: `minority_probe` is a list of n1..n5 with a partition")


def parse_catalog(text: str) -> dict[str, Scenario]:
    data = yaml.load(text, Loader=_UniqueKeys)  # a SafeLoader: no arbitrary objects
    entries = data.get("scenarios") if isinstance(data, dict) else None
    if not isinstance(entries, dict) or not entries:
        raise CatalogError("the catalog needs a `scenarios` mapping")
    catalog = {name: _parse(name, raw) for name, raw in entries.items()}
    if len({name.lower() for name in catalog}) != len(catalog):
        raise CatalogError("two names differ only in upper and lower case")
    return catalog


def load_catalog(path: Path = CATALOG) -> dict[str, Scenario]:
    return parse_catalog(path.read_text(encoding="utf-8"))


def select(catalog: Mapping[str, Scenario], wanted: Iterable[str]) -> list[Scenario]:
    """Entries by name, or by course ID (`F0` = every entry of F0), in catalog order."""
    names: set[str] = set()
    for item in wanted:
        if item in catalog:
            names.add(item)
            continue
        group = {s.name for s in catalog.values() if item in s.course}
        if not group:
            raise CatalogError(f"unknown scenario {item!r}; known: {', '.join(catalog)}")
        names |= group
    return [s for s in catalog.values() if s.name in names]


def _git(*args: str) -> str:
    done = subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, timeout=60)
    return done.stdout.decode("utf-8")


def prediction_commit(
    name: str, path: Path = CATALOG, git: Callable[..., str] = _git
) -> dict[str, str]:
    """The commit since which the entry is exactly the current one: `{commit, date}`.

    Raises if the entry of the working copy is not the committed one."""
    relative = path.resolve().relative_to(ROOT).as_posix()

    def entry(text: str) -> Any:
        return (yaml.safe_load(text).get("scenarios") or {}).get(name)

    current = entry(path.read_text(encoding="utf-8"))
    log: Sequence[str] = git("log", "--format=%H %cI", "--", relative).splitlines()
    found: dict[str, str] | None = None
    for line in log:  # newest first
        commit, _, date = line.partition(" ")
        try:
            same = entry(git("show", f"{commit}:{relative}")) == current
        except (subprocess.CalledProcessError, yaml.YAMLError, AttributeError):
            break  # a commit without the file, or with another format: older history says nothing
        if not same:
            break
        found = {"commit": commit, "date": date}
    if current is None or found is None:
        raise CatalogError(f"{name}: commit its entry before running it")
    return found
