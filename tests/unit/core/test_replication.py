"""T108 — log de replicación: commit contiguo con quórum y backups que solo aplican prefijos."""

import random

import numpy as np
from hypothesis import given, settings
from hypothesis import strategies as st

from dvs.core.model import CollectionSpec, Limits, WriteResult
from dvs.core.replication import BackupLog, PrimaryLog
from dvs.core.shard_core import ShardCore
from dvs.core.validation import make_write_op

SPEC = CollectionSpec("demo", 2, "l2")


def _op(i: int):  # type: ignore[no-untyped-def]
    return make_write_op("upsert", SPEC, f"v{i % 5}", f"r{i}", Limits(), [i, 0], {"i": i})


# ───────────────────────────── PrimaryLog ─────────────────────────────


def test_commit_needs_quorum_counting_primary() -> None:
    p = PrimaryLog("p", quorum=2)
    e = p.append(_op(1))
    assert p.commit_seq == 0 and p.advance() == []
    assert p.ack(e.seq, "b1") == [e]
    assert p.commit_seq == 1 and p.pending_count == 0


def test_commit_is_contiguous() -> None:
    p = PrimaryLog("p", quorum=2)
    e1, e2, e3 = p.append(_op(1)), p.append(_op(2)), p.append(_op(3))
    assert p.ack(e3.seq, "b1") == []  # 3 tiene quórum pero 1 y 2 no
    assert p.ack(e2.seq, "b2") == []
    assert p.ack(e1.seq, "b2") == [e1, e2, e3]
    assert p.commit_seq == 3


def test_duplicate_and_self_acks_do_not_count() -> None:
    p = PrimaryLog("p", quorum=3)
    e = p.append(_op(1))
    assert p.ack(e.seq, "b1") == []
    assert p.ack(e.seq, "b1") == []  # el mismo backup dos veces no suma
    assert p.ack(e.seq, "p") == []  # el primario ya cuenta implícitamente
    assert p.ack(e.seq, "b2") == [e]


def test_quorum_one_commits_on_advance() -> None:
    p = PrimaryLog("p", quorum=1)
    e = p.append(_op(1))
    assert p.advance() == [e] and p.is_committed(1)


def test_late_acks_after_commit_are_ignored() -> None:
    p = PrimaryLog("p", quorum=2)
    e = p.append(_op(1))
    p.ack(e.seq, "b1")
    assert p.ack(e.seq, "b2") == [] and p.commit_seq == 1


# ───────────────────────────── BackupLog ─────────────────────────────


def test_backup_applies_only_contiguous_and_committed() -> None:
    p = PrimaryLog("p", quorum=1)
    entries = [p.append(_op(i)) for i in range(1, 6)]
    b = BackupLog()
    b.receive([entries[2], entries[0], entries[4]])  # 3, 1, 5 desordenados
    assert b.ready_to_apply() == []  # nada confirmado todavía
    b.advance_commit(5)
    assert [e.seq for e in b.ready_to_apply()] == [1]  # falta la 2: se detiene
    b.receive([entries[1], entries[1], entries[3]])  # 2 duplicada, 4
    assert [e.seq for e in b.ready_to_apply()] == [2, 3, 4, 5]
    assert b.applied_seq == 5 and b.buffered == 0


def test_commit_notice_before_entry_is_applied_on_receive() -> None:
    """Hallado por la simulación: el aviso de commit puede adelantar a la entrada."""
    p = PrimaryLog("p", quorum=1)
    e1 = p.append(_op(1))
    b = BackupLog()
    b.advance_commit(1)
    assert b.ready_to_apply() == []
    b.receive([e1])
    assert b.ready_to_apply() == [e1]


def test_holds_reports_applied_and_buffered() -> None:
    p = PrimaryLog("p", quorum=1)
    e1, e2, e3 = p.append(_op(1)), p.append(_op(2)), p.append(_op(3))
    b = BackupLog()
    b.receive([e1, e3], commit_seq=1)
    b.ready_to_apply()
    assert b.holds(1) and b.holds(3) and not b.holds(2)
    assert e2.seq == 2


def test_receive_can_carry_commit_seq() -> None:
    p = PrimaryLog("p", quorum=1)
    e1, e2 = p.append(_op(1)), p.append(_op(2))
    b = BackupLog()
    b.receive([e1, e2], commit_seq=1)
    assert b.ready_to_apply() == [e1] and b.commit_seq == 1


def test_backup_commit_never_regresses_and_old_entries_ignored() -> None:
    p = PrimaryLog("p", quorum=1)
    e1, e2 = p.append(_op(1)), p.append(_op(2))
    b = BackupLog()
    b.receive([e1, e2])
    b.advance_commit(1)
    b.advance_commit(0)
    assert [e.seq for e in b.ready_to_apply()] == [1]
    assert b.receive([e1]) == [1] and b.buffered == 1  # e1 ya aplicada: no se re-encola


# ─────────────── simulación: entregas desordenadas, duplicadas y con retrasos ───────────────


@settings(max_examples=60, deadline=None)
@given(seed=st.integers(0, 10_000), n=st.integers(1, 25), quorum=st.integers(1, 3))
def test_replicas_always_apply_a_prefix_and_converge(seed: int, n: int, quorum: int) -> None:
    rng = random.Random(seed)
    primary_log = PrimaryLog("p", quorum=quorum)
    primary = ShardCore(0, [SPEC])
    backups = {name: (BackupLog(), ShardCore(0, [SPEC])) for name in ("b1", "b2")}
    committed: list[int] = []
    results: dict[int, WriteResult] = {}

    # Mensajes en vuelo: ("rep", destino, entrada) / ("ack", origen, seq) / ("commit", destino, c)
    inflight: list[tuple[str, str, object]] = []
    for i in range(1, n + 1):
        e = primary_log.append(_op(i))
        for name in backups:
            inflight.append(("rep", name, e))
            if rng.random() < 0.3:
                inflight.append(("rep", name, e))  # entrega duplicada

    def commit(entries: list) -> None:  # type: ignore[type-arg]
        for e in entries:
            results[e.seq] = primary.apply(e)
            committed.append(e.seq)
        if entries:
            for name in backups:
                inflight.append(("commit", name, primary_log.commit_seq))

    commit(primary_log.advance())
    while inflight:
        kind, who, payload = inflight.pop(rng.randrange(len(inflight)))
        if kind == "rep":
            log, core = backups[who]
            for seq in log.receive([payload]):  # type: ignore[list-item]
                inflight.append(("ack", who, seq))
            for e in log.ready_to_apply():  # el commit pudo llegar antes que la entrada
                core.apply(e)
        elif kind == "ack":
            commit(primary_log.ack(payload, who))  # type: ignore[arg-type]
        else:
            log, core = backups[who]
            log.advance_commit(payload)  # type: ignore[arg-type]
            for e in log.ready_to_apply():
                core.apply(e)
        # Invariante en cada paso: cada backup aplicó un prefijo de lo confirmado
        for log, core in backups.values():
            assert core.applied_seq == log.applied_seq <= primary_log.commit_seq
            assert committed[: core.applied_seq] == list(range(1, core.applied_seq + 1))

    assert primary_log.commit_seq == n  # con todos los mensajes entregados, todo se confirma
    for _, core in backups.values():
        assert core.applied_seq == n
        for vid in (f"v{i}" for i in range(5)):
            a, b = primary.get("demo", vid), core.get("demo", vid)
            assert (a is None) == (b is None)
            if a is not None and b is not None:
                assert np.array_equal(a.vector, b.vector) and a.metadata == b.metadata


# ───────────────────────────── puesta al día (catch-up) ─────────────────────────────


def test_entries_for_starts_after_what_the_backup_holds() -> None:
    p = PrimaryLog("p", quorum=2, peers=["b1", "b2"])
    for i in range(1, 6):
        p.append(_op(i))
    assert [e.seq for e in p.entries_for("b1", 10)] == [1, 2, 3, 4, 5]
    assert [e.seq for e in p.entries_for("b1", 2)] == [1, 2]
    committed = p.on_reply("b1", [1, 2], contiguous=2)
    assert [e.seq for e in committed] == [1, 2]
    assert [e.seq for e in p.entries_for("b1", 10)] == [3, 4, 5]
    assert [e.seq for e in p.entries_for("b2", 10)] == [1, 2, 3, 4, 5]  # b2 no ha contestado


def test_lost_batch_is_resent_until_the_backup_catches_up() -> None:
    p = PrimaryLog("p", quorum=2, peers=["b1", "b2"])
    b = BackupLog()
    for i in range(1, 4):
        p.append(_op(i))
    p.entries_for("b2", 10)  # este lote se pierde: b2 nunca lo recibe
    p.on_reply("b1", [1, 2, 3], contiguous=3)  # b1 sí: todo confirmado con W = 2
    assert p.commit_seq == 3
    batch = p.entries_for("b2", 10)  # el siguiente intento reenvía desde lo que b2 tiene
    assert [e.seq for e in batch] == [1, 2, 3]
    held = b.receive(batch, p.commit_seq)
    b.ready_to_apply()
    p.on_reply("b2", held, b.contiguous)
    assert b.applied_seq == 3 and p.entries_for("b2", 10) == []


def test_backup_with_a_gap_reports_contiguous_prefix() -> None:
    p = PrimaryLog("p", quorum=2, peers=["b1"])
    b = BackupLog()
    entries = [p.append(_op(i)) for i in range(1, 5)]
    b.receive([entries[0], entries[2], entries[3]])  # falta el 2
    assert b.contiguous == 1
    p.on_reply("b1", [1, 3, 4], b.contiguous)
    assert [e.seq for e in p.entries_for("b1", 10)] == [2, 3, 4]  # reenvía desde el hueco


def test_log_is_freed_once_every_backup_holds_it() -> None:
    p = PrimaryLog("p", quorum=2, peers=["b1", "b2"])
    for i in range(1, 4):
        p.append(_op(i))
    p.on_reply("b1", [1, 2, 3], 3)
    assert len(p._log) == 3  # b2 todavía no tiene nada
    p.on_reply("b2", [1, 2], 2)
    assert sorted(p._log) == [3]


def test_match_never_goes_backwards() -> None:
    p = PrimaryLog("p", quorum=2, peers=["b1"])
    for i in range(1, 4):
        p.append(_op(i))
    p.on_reply("b1", [1, 2, 3], 3)
    p.on_reply("b1", [], 0)  # una réplica reconstruida (vacía) contesta
    assert p.match["b1"] == 3


def test_backup_too_far_behind_is_detached_and_memory_stays_bounded() -> None:
    p = PrimaryLog("p", quorum=2, peers=["b1", "b2"], max_lag=3)
    for i in range(1, 6):
        p.append(_op(i))
        p.on_reply("b1", [i], i)
    assert "b2" in p.detached and p.entries_for("b2", 10) == []
    assert p.commit_seq == 5 and p._log == {}


@settings(max_examples=60, deadline=None)
@given(seed=st.integers(0, 10_000), n=st.integers(1, 30), loss=st.floats(0.0, 0.6))
def test_backups_converge_despite_lost_messages(seed: int, n: int, loss: float) -> None:
    """Con pérdidas, cada backup aplica siempre un prefijo y acaba igual que el primario."""
    rng = random.Random(seed)
    peers = ("b1", "b2")
    plog = PrimaryLog("p", quorum=2, peers=peers)
    backups = {name: (BackupLog(), ShardCore(0, [SPEC])) for name in peers}
    for i in range(1, n + 1):
        plog.append(_op(i))
    for _ in range(400):  # rondas de "bombeo": lote + commit_seq; ida o vuelta pueden perderse
        name = rng.choice(peers)
        batch = plog.entries_for(name, rng.randint(1, 5))
        if rng.random() < loss:
            continue
        blog, core = backups[name]
        held = blog.receive(batch, plog.commit_seq)
        for e in blog.ready_to_apply():
            core.apply(e)
        assert blog.applied_seq <= plog.commit_seq
        if rng.random() < loss:
            continue
        plog.on_reply(name, held, blog.contiguous)
    for name in peers:  # al final sin pérdidas, dos rondas por backup bastan
        for _ in range(2 * n + 2):
            blog, core = backups[name]
            held = blog.receive(plog.entries_for(name, 5), plog.commit_seq)
            for e in blog.ready_to_apply():
                core.apply(e)
            plog.on_reply(name, held, blog.contiguous)
    assert plog.commit_seq == n
    for blog, _ in backups.values():
        blog.receive([], plog.commit_seq)
    for blog, core in backups.values():
        for e in blog.ready_to_apply():
            core.apply(e)
        assert core.applied_seq == n
