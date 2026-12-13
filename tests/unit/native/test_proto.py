"""J-02: the internal gRPC contract (agreement A3) and its versioned generated code."""

from __future__ import annotations

import numpy as np
import pytest

from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc

# Services of A3: method -> (request, reply).
SERVICES = {
    "ShardNode": {
        "Write": ("WriteRequest", "WriteReply"),
        "Search": ("SearchRequest", "SearchReply"),
        "Get": ("GetRequest", "GetReply"),
        "Status": ("StatusRequest", "StatusReply"),
    },
    "Raft": {
        "RequestVote": ("VoteRequest", "VoteReply"),
        "AppendEntries": ("AppendRequest", "AppendReply"),
    },
    "Admin": {
        "InjectDelay": ("DelayRequest", "AdminReply"),
        "DropPeers": ("DropRequest", "AdminReply"),
        "ClearFaults": ("ClearRequest", "AdminReply"),
    },
}


def test_versioned_code_matches_the_proto() -> None:
    pytest.importorskip("grpc_tools", reason="grpcio-tools (dev extra) regenerates the code")
    from tools.gen_proto import generate, stale_files

    assert stale_files(generate()) == [], "src/dvs/native/proto is stale: run `make proto`"


def test_services_and_methods_are_those_of_a3() -> None:
    assert pb.DESCRIPTOR.package == "dvs.v1"
    found = {
        name: {m.name: (m.input_type.name, m.output_type.name) for m in service.methods}
        for name, service in pb.DESCRIPTOR.services_by_name.items()
    }
    assert found == SERVICES


def test_every_request_carries_version_as_field_1() -> None:
    requests = {
        method.input_type
        for service in pb.DESCRIPTOR.services_by_name.values()
        for method in service.methods
    }
    for message in requests:
        field = message.fields_by_name.get("version")
        assert field is not None, message.name
        assert (field.number, field.type) == (1, field.TYPE_UINT32), message.name


def test_stubs_servicers_and_registration_are_generated() -> None:
    # Importing pb_grpc already checked that the installed grpcio is new enough for the code.
    for service, methods in SERVICES.items():
        assert callable(getattr(pb_grpc, f"{service}Stub"))
        assert callable(getattr(pb_grpc, f"add_{service}Servicer_to_server"))
        servicer = getattr(pb_grpc, f"{service}Servicer")
        assert all(callable(getattr(servicer, method)) for method in methods)


def test_modules_are_named_after_their_import_path() -> None:
    # tools.gen_proto rewrites protoc's "dvs.v1" module name (it follows the .proto path).
    assert pb.WriteOp.__module__ == "dvs.native.proto.internal_pb2"
    assert pb_grpc.dvs_dot_v1_dot_internal__pb2 is pb


def test_round_trip_keeps_raw_vectors_presence_and_oneof() -> None:
    data = np.array([0.1, -2.5, 3.0e-38], dtype="<f4")
    upsert = pb.WriteOp(
        kind="upsert",
        collection="demo",
        id="a",
        request_id="r1",
        vector=pb.Vector(dim=3, data=data.tobytes()),
        metadata_json=b"{}",
    )
    delete = pb.WriteOp(kind="delete", collection="demo", id="b", request_id="r2")
    request = pb.WriteRequest(version=1, shard=3, ops=[upsert, delete], timeout_ms=500)

    back = pb.WriteRequest.FromString(request.SerializeToString())

    assert back == request
    assert back.ops[0].vector.data == data.tobytes()
    # A3 tells "absent" from "empty": `{}` metadata is present, a delete has neither field.
    assert back.ops[0].HasField("metadata_json")
    assert not back.ops[1].HasField("metadata_json")
    assert not back.ops[1].HasField("vector")
    outcome = pb.OpOutcome(error=pb.Error(code="idempotency_conflict", message="x"))
    assert pb.OpOutcome.FromString(outcome.SerializeToString()).WhichOneof("outcome") == "error"
