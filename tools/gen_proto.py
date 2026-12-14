"""Regenerate the Python code of the internal gRPC contract (task J-02, agreement A3).

    python -m tools.gen_proto            # rewrite src/dvs/native/proto (make proto)
    python -m tools.gen_proto --check    # exit 1 if the versioned code does not match the .proto

Source: proto/dvs/v1/internal.proto. The output is versioned so that running the system never
needs grpcio-tools (dev extra, pinned to an exact version because the output depends on it).
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from importlib import resources
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROTO_ROOT = ROOT / "proto"
PROTO_FILE = "dvs/v1/internal.proto"
OUT_DIR = ROOT / "src" / "dvs" / "native" / "proto"
PACKAGE = "dvs.native.proto"
GENERATED = ("internal_pb2.py", "internal_pb2.pyi", "internal_pb2_grpc.py")

# protoc names the modules after the .proto path (dvs/v1 -> dvs.v1), but they live in PACKAGE.
# Both references to that name are rewritten; each must appear exactly once in protoc's output.
_REWRITES = {
    "internal_pb2.py": ("'dvs.v1.internal_pb2'", f"'{PACKAGE}.internal_pb2'"),
    "internal_pb2_grpc.py": (
        "from dvs.v1 import internal_pb2 ",
        f"from {PACKAGE} import internal_pb2 ",
    ),
}


def generate() -> dict[str, str]:
    """Run protoc and return {file name: content} of the modules to version, LF line endings."""
    from grpc_tools import protoc  # dev-only dependency: imported only when generating

    well_known_types = resources.files("grpc_tools") / "_proto"
    with tempfile.TemporaryDirectory() as tmp:
        status = protoc.main(
            [
                "protoc",
                f"--proto_path={PROTO_ROOT}",
                f"--proto_path={well_known_types}",
                f"--python_out={tmp}",
                f"--pyi_out={tmp}",
                f"--grpc_python_out={tmp}",
                str(PROTO_ROOT / PROTO_FILE),
            ]
        )
        if status != 0:
            raise RuntimeError(f"protoc failed on {PROTO_FILE} (exit status {status})")
        out = Path(tmp) / Path(PROTO_FILE).parent
        files = {name: (out / name).read_text(encoding="utf-8") for name in GENERATED}
    for name, (old, new) in _REWRITES.items():
        found = files[name].count(old)
        if found != 1:
            raise RuntimeError(f"{name}: expected {old!r} once in protoc's output, found {found}")
        files[name] = files[name].replace(old, new)
    return files


def stale_files(generated: dict[str, str], out_dir: Path = OUT_DIR) -> list[str]:
    """Names of the versioned files that are missing or differ from `generated`."""
    return [
        name
        for name, content in generated.items()
        if not (out_dir / name).exists() or (out_dir / name).read_text(encoding="utf-8") != content
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Regenerate src/dvs/native/proto from proto/.")
    parser.add_argument(
        "--check", action="store_true", help="do not write; fail if the versioned code is stale"
    )
    args = parser.parse_args(argv)
    generated = generate()
    stale = stale_files(generated)
    if args.check:
        if stale:
            print(f"stale vs {PROTO_FILE}: {', '.join(stale)}; run `make proto`", file=sys.stderr)
            return 1
        print(f"src/dvs/native/proto matches {PROTO_FILE}")
        return 0
    for name in stale:
        with (OUT_DIR / name).open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(generated[name])
    print(f"regenerated: {', '.join(stale)}" if stale else "already up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
