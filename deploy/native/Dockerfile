# Image of one phase 2 node: storage + gateway under deploy/native/supervisor.py (agreements A1,
# A6). No Ray: the build fails if `ray` can be imported.
#   make up-native                     build and start the 5 nodes (project dvs-f2)
#   DVS_STORAGE_IMPL=real make up-native   with the Raft storage node instead of the fake one
FROM python:3.12-slim

# iproute2: `tc` (netem); iptables: partitions; procps: `kill` of one process by pidfile (A9).
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 iptables procps \
    && rm -rf /var/lib/apt/lists/*

# uid 1000, so the files written to the mounted runs/ stay owned by the user. /data (the node's
# volume) and /run/dvs (pidfiles) are created here so a fresh named volume inherits the owner.
RUN useradd --create-home --uid 1000 --shell /bin/bash dvs \
    && mkdir -p /data /run/dvs /runs \
    && chown dvs:dvs /data /run/dvs /runs

WORKDIR /workspace
# Dependencies first, in their own layer: a code change does not reinstall them. The pip cache is
# a BuildKit cache mount (outside the image): on a slow network a failed build resumes from the
# wheels it already downloaded.
COPY deploy/native/constraints-image.txt ./deploy/native/constraints-image.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --retries 10 --timeout 120 -r deploy/native/constraints-image.txt

COPY pyproject.toml README.md ./
COPY src ./src
COPY tools/__init__.py ./tools/__init__.py
COPY tools/fake_cluster ./tools/fake_cluster
COPY deploy/native/supervisor.py deploy/native/check_cluster.py deploy/native/config.native.yaml ./deploy/native/

RUN --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --retries 10 --timeout 120 --no-deps -e . && python -m pip check

# tools.fake_cluster lives outside src/
ENV PYTHONPATH=/workspace PYTHONUNBUFFERED=1 DVS_CONFIG=/workspace/deploy/native/config.native.yaml

RUN python -c "import importlib.util as u, dvs.native.gateway, dvs.native.node.process, dvs.native.probe, tools.fake_cluster; assert u.find_spec('ray') is None, 'Ray must not be installed'"

USER dvs
CMD ["python", "/workspace/deploy/native/supervisor.py"]
