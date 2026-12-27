"""Count our own code by the job it does, in the Ray and in the native version (task J3-10).

    python -m tools.loc               # the tables, ready for the comparison document
    python -m tools.loc --tree DIR    # the same, of another checkout

A total per version would say little: what Ray does for us is not in our files. So each job says who
does it in each version and with how many lines of ours. A line counts if it holds code: blank
lines, comments and docstrings do not.

Every line of a version belongs to exactly one job. A claim is a file, or a class or function of a
file (`file.py:Class.method`), which is taken out of the job that claims the file. A file that no
job claims, or a claim that matches nothing, is an error: the count cannot go stale in silence.
"""

from __future__ import annotations

import argparse
import ast
import io
import sys
import tokenize
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = "src/dvs/"
GENERATED = SRC + "native/proto/"
CLIENT = SRC + "client/"  # the SDK: used by whoever calls either version, not part of a server

# What only one version runs. Everything else under src/dvs is shared by both.
ONLY_RAY = (
    SRC + "ray_impl/",
    SRC + "api/main_ray.py",
    SRC + "core/replication.py",
    "deploy/ray/",
)
ONLY_NATIVE = (SRC + "native/", SRC + "api/main_native.py", "deploy/native/")

_ACTOR = "src/dvs/ray_impl/shard_actor.py"
_REPLICA = "src/dvs/native/replica.py"
_RAFT = "src/dvs/native/raft/"
_NODE = "src/dvs/native/node/"


@dataclass(frozen=True, slots=True)
class Job:
    name: str
    ray_by: str  # who does it in the Ray version
    ray: tuple[str, ...]
    native_by: str
    native: tuple[str, ...]


def _of(path: str, *names: str) -> tuple[str, ...]:
    return tuple(f"{path}:{name}" for name in names)


JOBS = (
    Job(
        "Colocar las réplicas y arrancar",
        "Ray (grupos de colocación, actores con nombre) y nuestro `Catalog`",
        (
            "src/dvs/ray_impl/__init__.py",
            "src/dvs/ray_impl/bootstrap.py",
            "src/dvs/ray_impl/catalog_actor.py",
            "src/dvs/api/main_ray.py",
            *_of(_ACTOR, "ShardReplica.configure"),
        ),
        "Nosotros: configuración estática, la misma en los 5 nodos",
        (
            "src/dvs/native/__init__.py",
            "src/dvs/native/gateway.py",
            "src/dvs/api/main_native.py",
            _NODE + "__init__.py",
            _NODE + "__main__.py",
            _NODE + "process.py",
        ),
    ),
    Job(
        "Mantener vivos los procesos y saber si están sanos",
        "Ray (`raylet`, `ray health-check`) y Docker",
        ("deploy/ray/check_cluster.py",),
        "Nosotros (supervisor y sonda) y Docker",
        (
            "src/dvs/native/probe.py",
            "deploy/native/check_cluster.py",
            "deploy/native/supervisor.py",
        ),
    ),
    Job(
        "Detectar que cayó el líder, elegir otro y encontrarlo",
        "**Nadie**: el primario es fijo",
        (),
        "Nosotros: elección de Raft y seguimiento de líderes en el gateway",
        (
            "src/dvs/native/leaders.py",
            *_of(_RAFT + "messages.py", "VoteRequest", "VoteReply"),
            *_of(
                _RAFT + "node.py",
                "RaftNode.tick",
                "RaftNode._start_pre_vote",
                "RaftNode._start_election",
                "RaftNode._on_vote_request",
                "RaftNode._on_vote_reply",
                "RaftNode._become_leader",
                "RaftNode._become_follower",
                "RaftNode._keeps_term",
                "RaftNode._reset_election_timer",
            ),
        ),
    ),
    Job(
        "Ordenar, replicar y confirmar cada escritura",
        "Nosotros: `seq` del primario y reenvío a los backups (Ray no ordena ni reenvía)",
        (
            "src/dvs/core/replication.py",
            *_of(
                _ACTOR,
                "ReplicateReply",
                "ShardReplica._wake_pumps",
                "ShardReplica._pump",
                "ShardReplica._on_commit",
                "ShardReplica.replicate",
                "ShardReplica._apply_ready",
            ),
        ),
        "Nosotros: log de Raft con mayoría",
        (
            _RAFT + "__init__.py",
            _RAFT + "config.py",
            _RAFT + "log.py",
            _RAFT + "messages.py",
            _RAFT + "node.py",
            _RAFT + "proposals.py",
        ),
    ),
    Job(
        "Guardar en disco y recuperar tras una caída",
        "**Nadie**: el estado vive en memoria",
        (),
        "Nosotros: log con `fsync` antes de confirmar",
        (
            "src/dvs/native/persistence/__init__.py",
            "src/dvs/native/persistence/api.py",
            "src/dvs/native/persistence/file_store.py",
            *_of(_REPLICA, "ShardReplica._persist"),
        ),
    ),
    Job(
        "Hablar entre procesos: formato, plazos, cancelación y errores",
        "Ray (llamadas a actores, serialización) y nuestro adaptador",
        ("src/dvs/ray_impl/transport.py", *_of(_ACTOR, "_await_ref")),
        "gRPC, y nosotros el formato, los errores y los redireccionamientos",
        (
            "src/dvs/native/codec.py",
            "src/dvs/native/transport.py",
            _NODE + "bus.py",
            _NODE + "grpc_bus.py",
            _NODE + "server.py",
        ),
    ),
    Job(
        "Servir en la réplica: turno de acceso, deduplicar, aplicar y leer",
        "Ray (bucle del actor) y nosotros",
        (_ACTOR,),
        "Nosotros: cola acotada, un hilo de disco y lecturas con tres niveles",
        (_REPLICA,),
    ),
    Job(
        "Provocar fallos en los experimentos",
        "Nosotros",
        (
            "src/dvs/ray_impl/faults.py",
            *_of(
                _ACTOR,
                "ShardReplica.debug_set_delay",
                "ShardReplica.debug_clear",
                "ShardReplica.debug_info",
                "ShardReplica._require_fault_injection",
                "ShardReplica._maybe_delay",
            ),
        ),
        "Nosotros",
        (
            "src/dvs/native/faults.py",
            _NODE + "faults.py",
            *_of(_NODE + "server.py", "AdminService"),
            *_of(_REPLICA, "ShardReplica._delay"),
        ),
    ),
    Job(
        "Dobles de prueba que viven junto al código",
        "—",
        (),
        "Nosotros: disco y red en memoria para los tests de Raft",
        (_RAFT + "memory_store.py", *_of(_NODE + "bus.py", "InMemoryBus")),
    ),
)

SHARED = {
    "API REST, permisos y límites": SRC + "api/",
    "Coordinador: reparto, unión de resultados, segunda petición y parciales": SRC + "coordinator/",
    "Núcleo: índice, filtros, validación y deduplicación": SRC + "core/",
    "SDK del cliente": CLIENT,
    "Configuración y logs": SRC,
}

_NO_CODE = {
    tokenize.COMMENT,
    tokenize.NL,
    tokenize.NEWLINE,
    tokenize.INDENT,
    tokenize.DEDENT,
    tokenize.ENDMARKER,
}
_Def = ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef


class LocError(ValueError):
    """The jobs do not match the code."""


def code_lines(source: str) -> set[int]:
    """The numbers of the lines that hold code: not blank, comment or docstring."""
    lines: set[int] = set()
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type not in _NO_CODE:
            lines.update(range(token.start[0], token.end[0] + 1))
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Module | _Def) or ast.get_docstring(node) is None:
            continue
        doc = node.body[0]
        code_after = {n.lineno for n in node.body[1:]}  # `"""Doc."""; x = 1`
        lines -= set(range(doc.lineno, (doc.end_lineno or doc.lineno) + 1)) - code_after
    return lines


def definitions(source: str) -> dict[str, set[int]]:
    """The lines of each class, function and method (`Class.method`), decorators included."""
    found: dict[str, set[int]] = {}

    def visit(body: Iterable[ast.stmt], prefix: str) -> None:
        for node in body:
            if isinstance(node, _Def):
                first = min([node.lineno, *(d.lineno for d in node.decorator_list)])
                span = set(range(first, (node.end_lineno or node.lineno) + 1))
                found.setdefault(prefix + node.name, set()).update(span)  # property and setter
                if isinstance(node, ast.ClassDef):
                    visit(node.body, f"{prefix}{node.name}.")

    visit(ast.parse(source).body, "")
    return found


def python_files(tree: Path) -> dict[str, str]:
    """{path from the root: source} of the package and of the scripts of each deployment."""
    paths = [*(tree / SRC).rglob("*.py"), *(tree / "deploy").rglob("*.py")]
    return {p.relative_to(tree).as_posix(): p.read_text(encoding="utf-8") for p in sorted(paths)}


def _belongs(path: str, places: Iterable[str]) -> bool:
    return any(path == p or (p.endswith("/") and path.startswith(p)) for p in places)


def count_jobs(files: Mapping[str, str], claims: Mapping[str, Iterable[str]]) -> dict[str, int]:
    """Lines of each job. `files` is the code of ONE version; every line goes to one job."""
    owner: dict[str, str] = {}  # file -> job
    parts: dict[str, dict[str, str]] = {}  # file -> definition -> job
    for job, wanted in claims.items():
        for claim in wanted:
            path, _, name = claim.partition(":")
            if path not in files:
                raise LocError(f"{claim}: there is no such file")
            taken = parts.setdefault(path, {}) if name else owner
            key = name or path
            if key in taken:
                raise LocError(f"{claim}: claimed by «{taken[key]}» and by «{job}»")
            taken[key] = job
    if missing := sorted(set(files) - set(owner)):
        raise LocError(f"no job claims {', '.join(missing)}: add them to tools/loc.py")

    total = dict.fromkeys(claims, 0)
    for path, source in files.items():
        left = code_lines(source)
        known = definitions(source)
        for name, job in parts.get(path, {}).items():
            if name not in known:
                raise LocError(f"{path}:{name}: there is no such definition")
            mine = left & known[name]
            if not mine:  # a class and one of its methods, claimed apart
                raise LocError(f"{path}:{name}: another claim already holds its lines")
            total[job] += len(mine)
            left -= mine
        total[owner[path]] += len(left)
    return total


@dataclass(frozen=True, slots=True)
class Count:
    ray: dict[str, int]  # job -> lines
    native: dict[str, int]
    shared: dict[str, int]
    generated: int


def count(tree: Path) -> Count:
    files = python_files(tree)
    generated = {p: s for p, s in files.items() if p.startswith(GENERATED)}
    ray = {p: s for p, s in files.items() if _belongs(p, ONLY_RAY)}
    native = {p: s for p, s in files.items() if _belongs(p, ONLY_NATIVE) and p not in generated}
    shared = dict.fromkeys(SHARED, 0)
    for path in set(files) - set(ray) - set(native) - set(generated):
        name = next(n for n, place in SHARED.items() if path.startswith(place))
        shared[name] += len(code_lines(files[path]))
    return Count(
        ray=count_jobs(ray, {job.name: job.ray for job in JOBS}),
        native=count_jobs(native, {job.name: job.native for job in JOBS}),
        shared=shared,
        generated=sum(len(code_lines(s)) for s in generated.values()),
    )


def report(c: Count) -> str:
    out = [
        "| Trabajo | Con Ray: quién lo hace | Líneas | Nativa: quién lo hace | Líneas |",
        "|---|---|---:|---|---:|",
        *(
            f"| {j.name} | {j.ray_by} | {c.ray[j.name]} | {j.native_by} | {c.native[j.name]} |"
            for j in JOBS
        ),
        f"| **Total propio de la versión** | | **{sum(c.ray.values())}** | "
        f"| **{sum(c.native.values())}** |",
        "",
        "| Código común a las dos versiones | Líneas |",
        "|---|---:|",
        *(f"| {name} | {lines} |" for name, lines in c.shared.items()),
        f"| **Total común** | **{sum(c.shared.values())}** |",
        "",
        f"Generado por `protoc` para la nativa, que no se escribe ni se mantiene: {c.generated}.",
    ]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Count our code by the job it does")
    parser.add_argument("--tree", type=Path, default=ROOT, help="checkout to count")
    args = parser.parse_args(argv)
    try:
        print(report(count(args.tree.resolve())))
    except LocError as exc:
        print(f"tools.loc: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
