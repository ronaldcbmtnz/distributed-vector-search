# RJ-13 — Cierre de la Fase 2: comprobaciones finales

Hechas el 2026-12-18 sobre la rama de RJ-09…RJ-13 (base `12638f7` más los cambios de este
trabajo), en Windows con Docker Desktop.

| Comprobación | Dónde | Resultado | Fichero |
|---|---|---|---|
| `make check`: `ruff check`, `ruff format --check`, `mypy` estricto, tests unitarios | Contenedor Linux (imagen nativa más las herramientas de desarrollo de `constraints/dev.txt`) sobre Docker Desktop | ruff sin errores (264 ficheros con formato); mypy sin errores en 42 ficheros; **792 pasan**, 1 saltado (no hay `make` en el contenedor) | [`linux-container/`](linux-container/) |
| `make test-native`: 5 procesos nodo reales (elección, `kill -9`, reinicio desde disco, partición 2\|3, error de disco) | El mismo contenedor | **7 de 7** | [`linux-container/native.txt`](linux-container/native.txt) |
| `make test-native` | Windows (anfitrión) | 7 de 7 | [`test-native-windows.txt`](test-native-windows.txt) |
| Suite de contrato contra **F2**: cada uno de los 5 gateways nativos (`make up-native`, proyecto `dvs-f2`) | Windows contra el Compose | 8 pasan y 2 se saltan en cada gateway | `contract-f2-n1.txt` … `contract-f2-n5.txt` |
| `make check` (793 pasan), `make test-native` (7 de 7), `make test-integration` de F1 con Ray (19), `make test-raft-long` (500 semillas) | Máquina Linux de Ronald (Ubuntu 24.04, anfitrión), sobre `main` tras fusionar este trabajo (`1401cbb`) | Todo en verde | [`linux-host/`](linux-host/) |
| Suite de contrato contra **F2** en Linux, con el transporte arreglado en RJ-09 | Linux contra el Compose (`Dockerfile.offline`) | 8 pasan y 2 se saltan en cada uno de los 5 gateways | `linux-host/contract-f2-n1.txt` … `n5.txt` |
| Suite de contrato contra **F1**: el gateway Ray (`make up-ray`, 1 cabeza y 3 workers) | Windows contra el Compose | 8 pasan y 2 se saltan | [`contract-f1-ray.txt`](contract-f1-ray.txt), [`f1-ray-status.txt`](f1-ray-status.txt) |
| **Sobre el código entregado** (`af9c9d4`, árbol limpio), después de la revisión de la fase (IP fijas, ReadIndex en los latidos), de RJ-14 y del arreglo de la réplica «lista» (`../restart-all/README.md`): `make check`, `make test-native`, `make test-raft-long`, `make test-integration` de F1 y la suite de contrato contra los 5 gateways nativos. El tag `v2-native` apunta al commit de `main` que añade a ese esta evidencia y los documentos, sin tocar código | Máquina Linux de Ronald, contra el Compose (`Dockerfile.offline`) | **814 pasan**; 7 de 7; 500 semillas; 19 de F1; 8 pasan y 2 se saltan en cada gateway. El contrato contra F1 no se repitió: desde `1401cbb` no cambió nada de lo que usa la Fase 1 (`src/dvs/core`, `coordinator`, `api/app.py`, `ray_impl`, `config.py`, `client`, `deploy/ray`, `tests/contract`) | [`v2-native/`](v2-native/) |

Los 2 tests saltados del contrato son los de resultados parciales
(`test_partial_search_is_explicit_when_faults_are_prepared` y
`test_search_without_partial_results_returns_unavailable_when_faults_are_prepared`): necesitan un
shard caído preparado y `DVS_FAULTS_EXPECT_PARTIAL=1`. Los cubrieron RJ-03 en F2
(`experiments/results/f2/f2-rj03-contract/`) y la campaña de F1.

Notas del entorno:
- En Windows, el puerto 8080 lo ocupaba otro servicio, y más tarde Windows reservó el rango
  8081-8180. El gateway Ray se publicó en `127.0.0.1:18080` (`DVS_GATEWAY_PORT`) y los
  experimentos de RJ-12 en 18081-18085, sin cambios en el código.
- El contenedor Linux corre sobre el núcleo WSL2 de Docker Desktop; la comprobación en la máquina
  Linux del equipo se hizo después (2026-12-19, filas `linux-host/`).
