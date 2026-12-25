"""J-14: the phase 2 fault injector, against a scripted Docker; the Admin client, against the
fake cluster over gRPC. The real Compose run is in docs/PLAN_FASE2.md (J-14)."""

from __future__ import annotations

import asyncio
import json
import shutil
import uuid
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from dvs.config import load_config
from dvs.native import faults as admin
from experiments import faults_native as fn
from experiments.faults_native import Fault, FaultError, NativeFaultController, parse_fault
from tools.fake_cluster import FakeCluster

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / "deploy" / "native" / "config.local.yaml"


class FakeDocker:
    """Five containers n1..n5 of the dvs-f2 project, driven through the docker CLI arguments."""

    def __init__(self) -> None:
        self.state = {n: "running" for n in fn.NODES}
        self.pids = {n: {"storage": 19, "gateway": 20} for n in fn.NODES}
        self.stopped: set[tuple[str, str]] = set()  # (node, process) frozen with SIGSTOP
        self.netem: set[str] = set()
        self.netem_scripts: dict[str, str] = {}
        self.chains: dict[str, str] = {}  # node -> partition script
        self.delays: dict[str, list[str]] = {}
        self.commands: list[list[str]] = []
        self.project = fn.PROJECT
        self.fail_on: str | None = None

    @staticmethod
    def node(cid: str) -> str:
        return cid.removeprefix("cid-")

    def __call__(self, args: Sequence[str], timeout_s: float) -> str:
        args = list(args)
        self.commands.append(args)
        if self.fail_on and self.fail_on in " ".join(args):
            raise FaultError(f"scripted failure: {self.fail_on}")
        if args[:2] == ["docker", "compose"]:
            assert args[-4:-1] == ["ps", "--all", "--quiet"]
            return f"cid-{args[-1]}"
        verb = args[1]
        if verb == "inspect":
            node = self.node(args[2])
            status = self.state[node]
            return json.dumps(
                [
                    {
                        "Name": f"/dvs-f2-{node}-1",
                        "Config": {
                            "Labels": {
                                "com.docker.compose.project": self.project,
                                "com.docker.compose.service": node,
                            }
                        },
                        "State": {
                            "Status": "running" if status == "running" else status,
                            "Paused": status == "paused",
                            "Health": {"Status": "healthy" if status == "running" else "none"},
                        },
                        "NetworkSettings": {
                            "Networks": {fn.NETWORK: {"IPAddress": f"172.20.0.{node[1]}"}}
                        },
                    }
                ]
            )
        if verb == "kill":
            self.state[self.node(args[-1])] = "exited"
            return ""
        if verb == "start":
            self.state[self.node(args[-1])] = "running"
            return ""
        if verb in ("pause", "unpause"):
            self.state[self.node(args[-1])] = "paused" if verb == "pause" else "running"
            return ""
        assert verb == "exec", args
        rest = args[4:] if args[2:4] == ["--user", "0"] else args[2:]
        node, command = self.node(rest[0]), rest[1:]
        if command[0] == "cat":
            return str(self.pids[node][Path(command[1]).stem])
        if command[:2] == ["kill", "-9"]:
            for process, pid in self.pids[node].items():
                if pid == int(command[2]):  # the supervisor restarts it with a new pid
                    self.pids[node][process] = pid + 100
            return ""
        if command[0] == "kill" and command[1] in ("-STOP", "-CONT"):
            (process,) = [p for p, pid in self.pids[node].items() if pid == int(command[2])]
            if command[1] == "-STOP":  # frozen: the supervisor does not see it, same pid
                self.stopped.add((node, process))
            else:
                self.stopped.discard((node, process))
            return ""
        if command[:3] == ["tc", "qdisc", "show"]:
            return "qdisc netem 7e57: root" if node in self.netem else "qdisc noqueue 0: root"
        if command[:3] == ["tc", "qdisc", "add"]:
            self.netem.add(node)
            return ""
        if command[:2] == ["sh", "-c"]:
            script = command[2]
            if script.startswith("tc qdisc add"):  # netem with scope=cluster
                self.netem.add(node)
                self.netem_scripts[node] = script
            elif script == fn._NETEM_DEL:
                if node not in self.netem:
                    raise FaultError("no qdisc")
                self.netem.discard(node)
            elif script == fn._CONT_SCRIPT:
                self.stopped = {(n, p) for n, p in self.stopped if n != node}
            elif script == fn._HEAL_SCRIPT:
                if node not in self.chains:
                    raise FaultError("no chain")
                del self.chains[node]
            else:
                if node in self.chains:
                    raise FaultError("chain exists")
                self.chains[node] = script
            return ""
        if command[:3] == ["python", "-m", "dvs.native.faults"]:
            if command[3] == "delay":
                self.delays[node] = command[4:]
            else:
                self.delays.pop(node, None)
            return "done"
        raise AssertionError(f"unexpected command {args}")


STATUS = {
    "replicas": [
        {"shard": 0, "node_id": n, "ready": True, "role": "leader" if n == "n3" else "follower"}
        for n in fn.NODES
    ]
    + [
        {
            "shard": 1,
            "node_id": n,
            "ready": n != "n1",
            "role": "leader" if n == "n5" else "follower",
        }
        for n in fn.NODES
    ]
}


def probe(url: str, headers: Mapping[str, str]) -> tuple[int, Any] | None:
    if url.endswith("/v1/admin/status"):
        assert headers["Authorization"] == "Bearer dev-admin"
        return 200, STATUS
    return 200, {"status": "ok"}


@pytest.fixture
def run_dir() -> Iterator[Path]:
    path = ROOT / "runs" / f"test-faults-native-{uuid.uuid4().hex[:8]}"
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def docker() -> FakeDocker:
    return FakeDocker()


@pytest.fixture
def controller(run_dir: Path, docker: FakeDocker) -> NativeFaultController:
    return NativeFaultController(
        run_dir, runner=docker, probe=probe, admin_key="dev-admin", sleep=lambda s: None
    )


def journal(controller: NativeFaultController) -> list[dict[str, Any]]:
    lines = controller.journal.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


# ───────────────────────────── syntax and planning ─────────────────────────────


def test_faults_are_written_kind_target_and_parameters() -> None:
    fault = parse_fault("netem:n2;delay_ms=200;loss_pct=5")
    assert fault == Fault("netem", "n2", (("delay_ms", "200"), ("loss_pct", "5")))
    assert str(fault) == "netem:n2;delay_ms=200;loss_pct=5"
    assert parse_fault("partition:n1,n2|n3,n4,n5").target == "n1,n2|n3,n4,n5"
    for bad in ("explode:n1", "node-kill", "node-kill:", "netem:n1;delay_ms"):
        with pytest.raises(FaultError):
            parse_fault(bad)


def test_roles_are_resolved_from_the_admin_status(controller: NativeFaultController) -> None:
    planned = controller.plan(
        [
            parse_fault("proc-kill:leader:s0/storage"),
            parse_fault("node-kill:follower:s1"),  # n1 is not ready in shard 1: n2
        ]
    )
    assert [str(f) for f in planned] == ["proc-kill:n3/storage", "node-kill:n2"]
    with pytest.raises(FaultError, match="no ready leader"):
        controller.plan([parse_fault("node-kill:leader:s7")])


def led_by(*leaders: str, unready: str | None = None) -> dict[str, Any]:
    """An admin status in which shard i is led by leaders[i]."""
    return {
        "replicas": [
            {
                "replica_id": f"s{shard}/{node}",
                "node_id": node,
                "shard": shard,
                "role": "leader" if node == leader else "follower",
                "ready": node != unready,
            }
            for shard, leader in enumerate(leaders)
            for node in fn.NODES
        ]
    }


def test_the_node_that_leads_the_most_and_the_ones_that_lead_nothing(
    controller: NativeFaultController,
) -> None:
    status = led_by("n4", "n2", "n4", "n2", "n4")
    assert controller.resolve_node("leader:most", status) == "n4"
    assert controller.resolve_node("idle:1", status) == "n1"
    assert controller.resolve_node("idle:2", status) == "n3"
    assert controller.resolve_node("leader:most", led_by("n3", "n2")) == "n2"  # tie: lowest id
    # a node that is still catching up is not a healthy target
    assert controller.resolve_node("idle:1", led_by("n4", "n2", unready="n1")) == "n3"
    assert controller.resolve_node("leader:most", led_by("n4", "n4", "n2", unready="n4")) == "n2"
    with pytest.raises(FaultError, match="only 3 ready nodes lead nothing"):
        controller.resolve_node("idle:4", status)
    for bad in ("idle:0", "idle:", "idle:s1", "follower:most", "most"):
        with pytest.raises(FaultError, match="bad node"):
            controller.resolve_node(bad, status)


def test_two_roles_of_one_plan_never_fall_on_the_same_node(
    controller: NativeFaultController, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(controller, "admin_status", lambda: led_by("n4", "n2", "n4", "n2", "n4"))
    faults = ["node-kill:leader:most", "proc-kill:idle:1/storage"]
    planned = controller.plan([parse_fault(f) for f in faults])
    assert [str(f) for f in planned] == ["node-kill:n4", "proc-kill:n1/storage"]


@pytest.mark.parametrize(
    ("faults", "failed"),
    [
        (["node-kill:n1", "node-kill:n2"], 2),
        (["proc-kill:n1/storage", "node-kill:n3"], 2),
        (["proc-kill:n1/gateway", "proc-kill:n2/gateway"], 2),
        (["proc-pause:n1/storage", "node-kill:n3"], 2),
        (["partition:n1,n2|n3,n4,n5"], 2),
        (["netem:n1;delay_ms=500", "native-delay:all;ms=100", "node-kill:n2"], 1),
    ],
)
def test_up_to_two_failed_components_are_allowed(
    controller: NativeFaultController, faults: list[str], failed: int
) -> None:
    planned = controller.plan([parse_fault(f) for f in faults])
    assert len(fn.failed_components(planned)) == failed


@pytest.mark.parametrize(
    "faults",
    [
        ["node-kill:n1", "node-kill:n2", "node-pause:n3"],
        ["partition:n1,n2|n3,n4,n5", "node-kill:n3"],
        ["partition:n1|n2|n3,n4,n5", "node-kill:n3"],  # 3 groups: n1 and n2 are both cut off
        ["partition:n1,n2|n3,n4|n5"],  # no group has a majority
        ["proc-kill:n1/storage", "proc-kill:n2/storage", "proc-kill:n3/gateway"],
        ["proc-pause:n1/storage", "proc-pause:n2/storage", "proc-kill:n3/storage"],
    ],
)
def test_more_than_two_needs_beyond_tolerance(
    controller: NativeFaultController, faults: list[str]
) -> None:
    parsed = [parse_fault(f) for f in faults]
    with pytest.raises(FaultError, match="beyond-tolerance"):
        controller.plan(parsed)
    assert len(controller.plan(parsed, beyond_tolerance=True)) == len(faults)


@pytest.mark.parametrize(
    "faults",
    [
        ["node-kill:n1", "node-pause:n1"],
        ["node-kill:n1", "proc-kill:n1/storage"],
        ["proc-kill:n2/storage", "proc-kill:n2/storage"],
        ["partition:n1|n2", "partition:n3|n4"],
        ["partition:n1,n2|n2,n3"],
        ["proc-kill:n1/raft"],
        ["node-kill:n1/storage"],
        ["proc-pause:n1"],
        ["proc-kill:n2/storage", "proc-pause:n2/storage"],
        ["node-pause:n2", "proc-pause:n2/gateway"],
    ],
)
def test_overlapping_or_malformed_faults_are_refused(
    controller: NativeFaultController, faults: list[str]
) -> None:
    with pytest.raises(FaultError):
        controller.plan([parse_fault(f) for f in faults])


# ───────────────────────────── apply and recover ─────────────────────────────


def test_node_kill_and_pause_come_back(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    tokens = controller.apply_all([parse_fault("node-kill:n2"), parse_fault("node-pause:n4")])
    assert docker.state["n2"] == "exited" and docker.state["n4"] == "paused"
    assert ["docker", "kill", "--signal", "KILL", "cid-n2"] in docker.commands
    controller.recover_all(tokens)
    assert set(docker.state.values()) == {"running"}


def test_proc_kill_uses_the_pidfile_and_waits_for_the_supervisor(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    (token,) = controller.apply_all([parse_fault("proc-kill:leader:s0/storage")])
    assert ["docker", "exec", "--user", "0", "cid-n3", "kill", "-9", "19"] in docker.commands
    controller.recover_all([token])
    assert token["new_pid"] == 119
    assert docker.pids["n3"]["gateway"] == 20  # only that process


def test_proc_pause_freezes_by_pidfile_and_resumes_the_same_process(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    (token,) = controller.apply_all([parse_fault("proc-pause:leader:s0/storage")])
    assert ["docker", "exec", "--user", "0", "cid-n3", "kill", "-STOP", "19"] in docker.commands
    assert docker.stopped == {("n3", "storage")}
    assert fn.failed_components(controller.plan([parse_fault("proc-pause:n3/storage")])) == {
        "n3/storage"
    }
    controller.recover_all([token])
    assert ["docker", "exec", "--user", "0", "cid-n3", "kill", "-CONT", "19"] in docker.commands
    assert docker.stopped == set() and docker.pids["n3"] == {"storage": 19, "gateway": 20}


def test_a_paused_process_that_was_replaced_is_not_resumed_blindly(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    (token,) = controller.apply_all([parse_fault("proc-pause:n2/gateway")])
    docker.pids["n2"]["gateway"] = 77  # not what a frozen process allows: the run is suspect
    with pytest.raises(FaultError, match="not the paused 20"):
        controller.recover_all([token])
    assert not any(c[-2:] == ["-CONT", "77"] for c in docker.commands)
    assert "fault_recovery_failed" in [e["event"] for e in journal(controller)]


def test_netem_adds_and_removes_only_its_own_qdisc(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    (token,) = controller.apply_all([parse_fault("netem:n2;delay_ms=200;loss_pct=5")])
    add = next(c for c in docker.commands if "add" in c and fn.NETEM_HANDLE in c)
    assert add[-5:] == ["netem", "delay", "200ms", "loss", "5%"]
    with pytest.raises(FaultError, match="already has a netem"):
        controller.apply_all([parse_fault("netem:n2;delay_ms=100")])
    controller.recover_all([token])
    assert docker.netem == set()


def test_netem_on_the_cluster_spares_the_gateway_replies_to_clients(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    """RJ-12 (Ronald): netem on a node also delayed its gateway's replies to the clients, a leg
    G8 assumes healthy. scope=cluster delays everything else and lets TCP source port 8080 out."""
    (token,) = controller.apply_all([parse_fault("netem:n2;delay_ms=200;scope=cluster")])
    script = docker.netem_scripts["n2"]
    root, netem, spare = script.split(" || ")[0].split(" && ")
    assert root.startswith(f"tc qdisc add dev eth0 root handle {fn.NETEM_HANDLE} prio bands 3")
    assert root.endswith("priomap " + " ".join(["2"] * 16))  # every packet to the netem band
    assert netem == "tc qdisc add dev eth0 parent 7e57:3 handle 7e58: netem delay 200ms"
    assert "match ip sport 8080 0xffff flowid 7e57:1" in spare  # replies: the plain band
    assert "grep -q 'prio 7e57:'" in script.split(" || ")[1]  # on failure, only our root goes
    controller.recover_all([token])  # the same removal as a plain netem: the shared root
    assert docker.netem == set()


@pytest.mark.parametrize(
    ("fault", "error"),
    [
        ("netem:n2;delay_ms=200;scop=cluster", "unknown"),  # a typo never means scope=all
        ("netem:n2;delay_ms=200;scope=gateway", "scope must be"),
    ],
)
def test_netem_refuses_unknown_parameters_and_scopes(
    controller: NativeFaultController, docker: FakeDocker, fault: str, error: str
) -> None:
    with pytest.raises(FaultError, match=error):
        controller.apply_all([parse_fault(fault)])
    assert docker.netem == set()


def test_a_partition_drops_traffic_between_the_groups_both_ways(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    (token,) = controller.apply_all([parse_fault("partition:n1,n2|n3,n4,n5")])
    assert sorted(docker.chains) == list(fn.NODES)
    minority = docker.chains["n1"]
    for ip in ("172.20.0.3", "172.20.0.4", "172.20.0.5"):
        assert f"-s {ip} -j DROP" in minority and f"-d {ip} -j DROP" in minority
    assert "172.20.0.2" not in minority  # its own group stays connected
    majority = docker.chains["n3"]
    assert "-s 172.20.0.1 -j DROP" in majority and "172.20.0.4" not in majority
    controller.recover_all([token])
    assert docker.chains == {}


def test_a_failed_partition_leaves_no_rules_behind(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    docker.chains["n4"] = "left over"  # n4 refuses: its chain already exists
    with pytest.raises(FaultError):
        controller.apply_all([parse_fault("partition:n1,n2|n3,n4,n5")])
    assert sorted(docker.chains) == ["n4"]


def test_native_delay_goes_through_the_admin_client(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    (token,) = controller.apply_all(
        [parse_fault("native-delay:all;ms=500;shards=0+1;ops=search+get")]
    )
    assert sorted(docker.delays) == list(fn.NODES)
    assert docker.delays["n1"] == [
        "--ms",
        "500",
        "--mode",
        "async",
        "--shards",
        "0",
        "1",
        "--ops",
        "search",
        "get",
    ]
    controller.recover_all([token])
    assert docker.delays == {}


def test_two_faults_start_together_and_are_journaled(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    tokens = controller.run(
        [parse_fault("proc-kill:n1/storage"), parse_fault("node-kill:n4")], duration_s=5
    )
    events = [e["event"] for e in journal(controller)]
    assert events[0] == "faults_started" and events[-1] == "faults_recovered"
    assert events.count("fault_applied") == 2 and events.count("fault_recovered") == 2
    assert all({"mono", "ts"} <= e.keys() for e in journal(controller))
    assert [t["fault"] for t in tokens] == ["proc-kill:n1/storage", "node-kill:n4"]
    assert docker.state["n4"] == "running"


def test_if_one_fault_fails_the_others_are_undone(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    docker.fail_on = "pause"
    with pytest.raises(FaultError, match="could not apply"):
        controller.apply_all([parse_fault("node-kill:n2"), parse_fault("node-pause:n3")])
    assert docker.state["n2"] == "running"  # restarted by the rollback
    assert "fault_failed" in [e["event"] for e in journal(controller)]


def test_heal_cleans_whatever_an_interrupted_run_left(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    docker.state.update({"n1": "exited", "n2": "paused"})
    docker.netem.add("n3")
    docker.chains["n4"] = "rules"
    docker.stopped.add(("n5", "storage"))
    done = controller.heal()
    assert set(docker.state.values()) == {"running"}
    assert docker.netem == set() and docker.chains == {} and docker.stopped == set()
    assert "n1: started" in done and "n2: unpaused" in done


# ───────────────────────────── safety checks ─────────────────────────────


def test_only_containers_of_the_project_are_touched(
    controller: NativeFaultController, docker: FakeDocker
) -> None:
    docker.project = "someone-else"
    with pytest.raises(FaultError, match="outside the dvs-f2"):
        controller.apply_all([parse_fault("node-kill:n1")])
    assert not any(c[1] == "kill" for c in docker.commands)


def test_evidence_must_go_under_runs(tmp_path: Path) -> None:
    with pytest.raises(FaultError, match="under"):
        NativeFaultController(tmp_path)


def test_recovery_waits_for_a_healthy_cluster(run_dir: Path, docker: FakeDocker) -> None:
    answers = iter([None, (503, None)] + [(200, {})] * 50)
    controller = NativeFaultController(
        run_dir, runner=docker, probe=lambda url, h: next(answers), sleep=lambda s: None
    )
    controller.wait_healthy()  # two failed rounds, then every gateway is ready
    with pytest.raises(FaultError, match="not healthy"):
        NativeFaultController(
            run_dir,
            runner=docker,
            probe=lambda url, h: None,
            sleep=lambda s: None,
            health_timeout_s=0,
        ).wait_healthy()


# ───────────────────────────── Admin client (python -m dvs.native.faults) ─────────────


async def test_the_admin_client_delays_and_clears_a_node() -> None:
    specs = load_config(LOCAL).collection_specs
    for enabled in (True, False):
        fake = FakeCluster({"n1": "127.0.0.1:0"}, 2, specs, fault_injection=enabled)
        await fake.start()
        try:
            address = fake.address("n1")
            args = [
                "--address",
                address,
                "delay",
                "--ms",
                "300",
                "--shards",
                "0",
                "--ops",
                "search",
            ]
            code = await asyncio.to_thread(admin.main, args)
            assert code == (0 if enabled else 1)
            if enabled:
                assert fake.faults("n1").delay_for(0, "search") is not None
                assert await asyncio.to_thread(admin.main, ["--address", address, "clear"]) == 0
                assert fake.faults("n1").delay_for(0, "search") is None
        finally:
            await fake.stop()


def test_the_admin_client_reports_an_unreachable_node() -> None:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    assert admin.main(["--address", f"127.0.0.1:{port}", "clear"]) == 2
