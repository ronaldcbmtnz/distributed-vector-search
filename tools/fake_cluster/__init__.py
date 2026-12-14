"""Fake storage cluster of phase 2 (task J-08). Run it with `python -m tools.fake_cluster`."""

from tools.fake_cluster.cluster import MODES, FakeCluster, Mode, from_config, replica_id

__all__ = ["MODES", "FakeCluster", "Mode", "from_config", "replica_id"]
