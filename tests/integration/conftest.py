"""Fixtures de integración: Ray local por módulo (no hace falta Docker).

Ray solo hace falta para los tests de la Fase 1 (los de esta carpeta). Los de la Fase 2
(`native/`) no lo usan y deben ejecutarse sin él: si Ray no está instalado, se ignoran solo los
módulos de la Fase 1, en vez de saltar toda la carpeta (un `importorskip` a nivel de módulo en
este conftest dejaba `make test-native` sin ejecutar nada, en silencio).
"""

import importlib.util
from collections.abc import Iterator

import pytest

HAVE_RAY = importlib.util.find_spec("ray") is not None

# phase 1 modules: they import ray (or dvs.ray_impl) at collection time
collect_ignore = (
    []
    if HAVE_RAY
    else [
        "test_faults_cli.py",
        "test_ray_backend.py",
        "test_ray_placement.py",
        "test_ray_semantics.py",
    ]
)


@pytest.fixture(scope="module")
def ray_local() -> Iterator[None]:
    import ray

    ray.init(num_cpus=16, include_dashboard=False, log_to_driver=False, namespace="dvs-test")
    yield
    ray.shutdown()
