"""experiments/cluster_restart.py: what counts as an answer that hides what is missing."""

from __future__ import annotations

from typing import Any

from experiments.cluster_restart import classify, ready_too_early


def test_only_an_unmarked_answer_with_other_ids_hides_something() -> None:
    truth = ["a", "b"]
    answers = [
        {"at_s": 1.0, "partial": False, "ids": ["a", "b"]},
        {"at_s": 1.1, "partial": True, "ids": ["a"]},  # the client knows
        {"at_s": 1.2, "status": 503, "ids": None},
        {"at_s": 1.3, "partial": False, "ids": []},  # an empty replica that said it was ready
        {"at_s": 1.5, "partial": False, "ids": ["b", "c"]},
    ]
    result = classify(answers, truth)
    assert (result["complete_and_right"], result["marked_partial"], result["errors"]) == (1, 1, 1)
    assert result["unmarked_incomplete"] == 2
    assert (result["unmarked_from_s"], result["unmarked_to_s"]) == (1.3, 1.5)
    assert classify([], truth)["unmarked_from_s"] is None


def test_a_replica_ready_before_applying_its_own_log_is_too_early() -> None:
    def event(name: str, incarnation: str, **fields: Any) -> dict[str, Any]:
        return {"event": name, "incarnation": incarnation, "replica_id": "s0/n1", **fields}

    events = [
        event("replica.not_ready", "first", recovered_entries=0),  # a new cluster: nothing to catch
        event("replica.ready", "first", applied_seq=1),
        event("replica.not_ready", "good", recovered_entries=50),
        event("replica.ready", "good", applied_seq=51),
        event("replica.not_ready", "early", recovered_entries=50),
        event("replica.ready", "early", applied_seq=0, role="follower"),
    ]
    result = ready_too_early(events)
    assert (result["replicas_restarted"], result["ready_too_early"]) == (2, 1)
    assert result["examples"][0]["applied_when_ready"] == 0
