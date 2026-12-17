"""Read-only look at one replica's `raft.log` (argv[1] = the shard directory, like /data/s4).

Run inside a node container: `docker compose ... exec nX python /tmp/inspect_log.py /data/s4`.
Unlike `FileLogStore.load`, it never cuts a torn tail, so it shows the file as the crash left it.
"""

import json
import sys
from pathlib import Path

from dvs.native.persistence import file_store as fs

directory = Path(sys.argv[1])
data = (directory / "raft.log").read_bytes()
offset = 0
records = 0
last = None
while offset < len(data):
    found = fs._record_at(data, offset)
    if found is None:
        break
    entry, offset = found
    records += 1
    last = (entry.index, entry.term, len(entry.command))
print(
    json.dumps(
        {
            "dir": str(directory),
            "bytes": len(data),
            "valid_records": records,
            "last": last,
            "tail_bytes": len(data) - offset,
            "valid_after_tail": bool(offset < len(data) and fs._valid_record_after(data, offset)),
            "hardstate": (directory / "hardstate.json").read_text(),
        }
    )
)
