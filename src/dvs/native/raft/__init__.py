"""Raft consensus core, one instance per shard replica (feature 003, decision D05).

Pure and synchronous: no network, disk, clock or randomness of its own. The driver feeds events
(tick, step, propose, read_index) and executes the resulting `Ready` in a fixed order.
"""
