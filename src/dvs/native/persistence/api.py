"""Almacenamiento durable de un grupo Raft (acuerdo A5 de docs/PLAN_FASE2.md).

Una instancia por réplica (un shard en un nodo). Las llamadas son SÍNCRONAS y vuelven solo
cuando lo escrito es durable (fsync): el nodo las ejecuta en un hilo y no responde a un voto ni
a un AppendEntries hasta que vuelven.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class RaftEntry:
    index: int  # >= 1, contiguo
    term: int  # >= 1
    command: bytes  # WriteOp serializado (proto); b"" = no-op del líder


@dataclass(frozen=True, slots=True)
class HardState:
    term: int = 0
    voted_for: str | None = None  # node_id


class RaftLogStore(Protocol):
    def load(self) -> tuple[HardState, list[RaftEntry]]:
        """Estado tras un arranque. Una cola rota (crash a mitad de escritura) se descarta."""
        ...

    def save_hard_state(self, state: HardState) -> None:
        """Durable al volver."""
        ...

    def append(self, entries: Sequence[RaftEntry]) -> None:
        """Añade al final (entries[0].index == último índice + 1). Durable al volver: un fsync
        por llamada, no por entrada."""
        ...

    def truncate_from(self, index: int) -> None:
        """Borra las entradas con índice >= index (reconciliación). Durable al volver."""
        ...

    def close(self) -> None: ...
