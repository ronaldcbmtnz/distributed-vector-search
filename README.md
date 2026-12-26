# Distributed Vector Search

Proyecto final de Sistemas Distribuidos 2026 (MatCom, Universidad de La Habana), tema **P19 —
Motor distribuido de búsqueda vectorial**. Equipo:
- Ronald Cabrera Martínez, grupo C411.
- Josué Javier Senarega, grupo C411.

Informe de arquitectura de la Fase 2 (sin Ray), en un solo documento:
[`docs/informe_arquitectura/informe_completo.md`](docs/informe_arquitectura/informe_completo.md).

Prototipo académico de búsqueda vectorial para Sistemas Distribuidos, con la misma API HTTP en
dos implementaciones:
- **Fase 1 (Ray):** el gateway FastAPI enruta operaciones a réplicas de shards ejecutadas como
  actores Ray. Sirve para observar qué aporta el runtime Ray; no ofrece persistencia en disco ni
  failover durable.
- **Fase 2 (nativa, sin Ray):** 5 nodos, cada uno con un proceso de almacenamiento y un gateway.
  Cada shard es un grupo Raft de 5 réplicas, una por nodo, con el log en disco. Una escritura se
  confirma con mayoría (3 de 5): el diseño tolera 2 nodos caídos a la vez.

El repositorio también incluye `tools/stub_server`, un servidor en memoria que permite desarrollar
el cliente y probar el contrato HTTP sin desplegar ningún clúster. El stub no distribuye datos, no
tiene shards y no simula fallos ni respuestas parciales.

## Arquitectura de la Fase 1

- **SDK y CLI (`src/dvs/client`)**: cliente síncrono y asíncrono, generación de `request_id`,
  reintentos transitorios con backoff y jitter, tokens RYW e historiales JSONL.
- **Gateway (`src/dvs/api`, `src/dvs/coordinator`)**: API HTTP, validación y coordinación de
  operaciones sobre shards.
- **Runtime (`src/dvs/ray_impl`)**: catálogo y réplicas de shard como actores Ray. La configuración
  incluida define 4 shards, factor de replicación 3 y quorum de escritura 2; el estado vive en
  memoria.
- **Despliegue (`deploy/ray`)**: un head, tres workers y un gateway HTTP mediante Docker Compose.
- **Stub (`tools/stub_server`)**: backend independiente en memoria para pruebas del contrato y del
  cliente.
- **Experimentos (`experiments`)**: generación de datasets y ground truth, harness E1/E2/E3,
  análisis de latencia y recall, checker de E3 e inyector de fallos para el Compose del proyecto.

## Arquitectura de la Fase 2

- **SDK y CLI**: los mismos que en la Fase 1. Con varios gateways en `DVS_BASE_URL`, el SDK
  reparte las peticiones y, si uno no contesta, reintenta en otro con el mismo `request_id`.
- **Gateway (`src/dvs/native/gateway.py`, `transport.py`, `leaders.py`)**: la misma API y el
  mismo coordinador de la Fase 1 sobre un transporte gRPC. Sondea el estado de los 5 nodos para
  saber qué réplica lidera cada shard y habla con el storage de todos ellos, no solo con el suyo.
- **Storage (`src/dvs/native/node/`, `replica.py`, `raft/`)**: un proceso por nodo con una réplica
  de cada shard. Cada shard es un grupo Raft (pre-vote, check-quorum, ReadIndex para las lecturas
  `strong`); la réplica aplica las entradas confirmadas al mismo núcleo de shard de la Fase 1.
- **Persistencia (`src/dvs/native/persistence/`)**: log de Raft y estado duro en disco, con CRC y
  `fsync` antes de responder; un log corrupto impide que el nodo arranque vacío.
- **Contrato interno (`proto/dvs/v1/internal.proto`)**: servicios gRPC `ShardNode` (gateway →
  storage), `Raft` (entre nodos) y `Admin` (ganchos de fallos).
- **Despliegue (`deploy/native`)**: 5 contenedores con un supervisor que relanza los procesos
  caídos y un volumen de datos por nodo.
- **Experimentos**: inyector de fallos de la Fase 2, runner de los escenarios E1/E2/E3 contra los
  5 gateways y checker de historias.

La configuración incluida define 8 shards. Los detalles de arranque, puertos, logs y formatos están
en [`docs/interfaces_internas.md`](docs/interfaces_internas.md) (secciones 10 a 15) y el diseño
completo en el [informe de arquitectura](docs/informe_arquitectura/README.md).

## Estructura del repositorio

| Ruta | Contenido |
|---|---|
| `src/dvs/core/` | Núcleo de shard y modelos compartidos |
| `src/dvs/api/`, `src/dvs/coordinator/` | API HTTP y coordinación |
| `src/dvs/ray_impl/` | Actores y transporte de la Fase 1 |
| `src/dvs/native/` | Fase 2 (sin Ray): núcleo Raft, réplica de shard y proceso nodo, persistencia, gateway (transporte gRPC y seguimiento de líderes), sondas, cliente de los ganchos de fallos, codec y código gRPC generado |
| `proto/` | Contrato gRPC interno de la Fase 2 (fuente de `src/dvs/native/proto/`) |
| `src/dvs/client/` | SDK Python y CLI `dvs` |
| `tools/stub_server/` | Servidor simulado del contrato |
| `tools/fake_cluster/` | Storage falso de la Fase 2 (responde el contrato gRPC sin Raft), para probar el gateway |
| `experiments/` | Datos, workloads, análisis, fault injection y checker de historias de las dos fases |
| `deploy/ray/` | Dockerfile, Compose y configuraciones Ray |
| `deploy/native/` | Imagen, supervisor, Compose de 5 nodos y configuraciones de la Fase 2 |
| `tests/unit/`, `tests/contract/`, `tests/integration/` | Pruebas unitarias, HTTP y de integración |
| `docs/` | Documentación: introducción, Fase 1, informe de arquitectura y Fase 3 |
| `runs/` | Evidencia de experimentos; los resultados locales no se añaden a Git |

## Requisitos e instalación

Se requiere Python 3.12. Para los despliegues de las dos fases se requiere Docker Engine o Docker
Desktop con Docker Compose v2. La Fase 2 no necesita el extra `ray`: basta con `.[dev]`. GNU
Make permite usar los atajos del `Makefile`; desde Windows PowerShell se pueden usar los comandos
Python y Docker mostrados abajo directamente.

### Windows PowerShell

Desde la raíz del repositorio:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev,ray]"
```

Si la política de PowerShell no permite activar el entorno, ejecuta el intérprete explícitamente:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[dev,ray]"
```

### Linux, macOS o WSL (bash)

```bash
sudo apt install -y python3.12-venv   # Ubuntu, una vez: venv con pip
make install                          # crea .venv e instala los extras dev y ray
make check                            # ruff + mypy + tests unitarios
```

### Ejecución rápida sin Docker

Para probar el sistema real (Ray + gateway) sin Compose, todo en un proceso local:

```bash
make run-ray-local                    # gateway en http://127.0.0.1:8080, logs en runs/local/
```

En otra terminal, los tests de contrato contra ese sistema (sin `DVS_BASE_URL` corren contra el
stub en proceso):

```bash
DVS_BASE_URL=http://127.0.0.1:8080 make test-contract
```

## Configuración y uso del cliente

El Compose y el stub usan claves de desarrollo definidas para pruebas locales. No las uses fuera
del proyecto. `demo` tiene dimensión 128 y métrica L2; `demo_cos` tiene dimensión 128 y métrica
coseno.

Para levantar el stub en una terminal:

```powershell
python -m tools.stub_server
```

En otra terminal PowerShell configura el cliente y ejecuta operaciones:

```powershell
$env:DVS_BASE_URL = "http://127.0.0.1:8080"
$env:DVS_API_KEY = "dev-key-rw"
python -c "import json; open('vector.json', 'w', encoding='utf-8').write(json.dumps([1.0] + [0.0] * 127))"
dvs health
dvs upsert demo item-1 --vector "@vector.json" --metadata '{"source":"demo"}'
dvs search demo --vector "@vector.json" --k 10
```

Para cargar el dataset generado en la colección:

```powershell
python -m experiments.data_gen --name demo --metric L2 --seed 20261125 --n 5000 --dim 128 --n-clusters 32 --n-queries 200 --k-gt 10 --output-dir data
dvs load demo --data-dir data/demo --batch-size 500
```

Los vectores deben coincidir con la dimensión configurada para la colección. El SDK también
ofrece `AsyncDVSClient`; ambos clientes aceptan varios gateways en `DVS_BASE_URL`, tokens RYW e
historial JSONL mediante `history_path` o `DVS_HISTORY_PATH`. Con varios gateways, uno que no
contesta se salta durante un enfriamiento creciente (`FailoverPolicy`, de 1 s a 10 s) y la
petición se reintenta en otro con el mismo `request_id`.

## Despliegue Ray con Docker Compose

Desde la raíz del repositorio, con el daemon de Docker disponible:

```powershell
$env:DVS_RUN_ID = "f1-local"
docker compose -f deploy/ray/docker-compose.yml up --build --detach --wait --wait-timeout 300
docker compose -f deploy/ray/docker-compose.yml exec -T ray-head ray status --address=127.0.0.1:6379
docker compose -f deploy/ray/docker-compose.yml exec -T ray-head python /workspace/deploy/ray/check_cluster.py --expected-nodes 4
```

El gateway queda disponible en `http://127.0.0.1:8080`; el dashboard Ray se publica en
`http://127.0.0.1:8265`. El comando de comprobación valida cuatro nodos Ray (head y tres workers).
Para apagar los servicios:

```powershell
docker compose -f deploy/ray/docker-compose.yml down --remove-orphans
```

Los atajos `make up-ray` y `make down-ray` ejecutan el mismo ciclo desde un entorno con GNU Make.
La configuración de despliegue está en [`deploy/ray/README.md`](deploy/ray/README.md). Si el puerto
8080 está ocupado, establece `DVS_GATEWAY_PORT` antes del `up`.

Con una red lenta, la imagen base de Ray (~1 GB) puede tardar horas en descargarse. En ese caso,
`DVS_DOCKERFILE=deploy/ray/Dockerfile.offline make up-ray` construye la misma imagen reutilizando
el `.venv` local (ver [`deploy/ray/README.md`](deploy/ray/README.md)).

## Despliegue nativo (Fase 2) con Docker Compose

Cinco nodos `n1`..`n5`, un contenedor por nodo con dos procesos (storage y gateway) bajo un
supervisor que guarda sus PIDs en `/run/dvs/{storage,gateway}.pid` y relanza el que muere. Cada
nodo tiene su volumen `/data` con los logs de Raft. La imagen no lleva Ray: su construcción falla
si `ray` se puede importar.

```powershell
$env:DVS_RUN_ID = "f2-local"
docker compose -f deploy/native/docker-compose.yml up --build --detach --wait --wait-timeout 600
docker compose -f deploy/native/docker-compose.yml exec -T n1 python /workspace/deploy/native/check_cluster.py
```

Los gateways quedan en `http://127.0.0.1:8081` a `:8085`. El healthcheck de cada contenedor mira
solo su nodo (`python -m dvs.native.probe`); `check_cluster.py` espera a que los cinco gateways
vean una réplica lista de cada shard. El cliente se usa como en la Fase 1, con los cinco gateways
para que el SDK pase a otro si uno cae:

```powershell
$env:DVS_BASE_URL = "http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083,http://127.0.0.1:8084,http://127.0.0.1:8085"
$env:DVS_API_KEY = "dev-key-rw"
dvs health
```

Para apagar (los volúmenes se conservan; `-v` los borra):

```powershell
docker compose -f deploy/native/docker-compose.yml down --remove-orphans
```

Con GNU Make: `make up-native` y `make down-native` (`make down-native DOWN_ARGS=-v` borra los
volúmenes). Variables:
- Por defecto cada contenedor arranca el nodo Raft real (`python -m dvs.native.node`).
  `DVS_STORAGE_IMPL=fake` arranca en su lugar el storage falso, sin Raft, para probar el gateway.
- `DVS_LOG_LEVEL=DEBUG` registra además cada lectura en el storage (`read.served`, con el
  `query_id`): para seguir una búsqueda de extremo a extremo; no se usa bajo carga.
- `DVS_DOCKERFILE=deploy/native/Dockerfile.offline` construye la imagen con el `.venv` local de
  Linux, para redes lentas.

El supervisor relanza un proceso caído tras 0,5 s, 1 s, 2 s… hasta 5 s. No relanza el storage si
sale con 2 (configuración inválida) o 3 (log corrupto): el contenedor queda no sano y se ve en
`docker compose ps`.

## Pruebas y verificaciones

Desde un entorno con el paquete instalado:

```powershell
python -m ruff check .
python -m mypy
python -m pytest
```

`python -m mypy` comprueba los directorios configurados en `pyproject.toml` (`src/dvs/core`,
`src/dvs/coordinator` y `src/dvs/native`, salvo el código generado). `make check` reúne Ruff,
mypy y las pruebas unitarias.

`make test-native` (Linux) levanta 5 procesos `python -m dvs.native.node` reales en localhost,
con log en disco y gRPC entre ellos, y comprueba la elección, los tres niveles de lectura, un
`kill -9` del líder sin perder escrituras confirmadas, el reinicio de un nodo, una partición 2|3
con su reparación y un error de disco (unos 12 s). Con `DVS_NATIVE_RAFT=config` usa los tiempos
de Raft de `deploy/native/config.local.yaml` en lugar de los acelerados del test.
`make perf-native` mide el rendimiento con 100 000 vectores y 5 minutos de carga mixta (unos
10 minutos; resultados en `runs/perf-native-*/perf.json`).

El código gRPC de `src/dvs/native/proto/` se genera desde `proto/dvs/v1/internal.proto` y está
versionado, así que ejecutar el sistema no necesita `grpcio-tools`. Tras cambiar el `.proto` se
regenera con `make proto` (o `python -m tools.gen_proto`); un test unitario falla si el código
versionado no coincide con el `.proto`. Las pruebas de
contrato se ejecutan contra el stub en proceso si `DVS_BASE_URL` no está definida, o contra el
servidor indicado:

```powershell
$env:DVS_BASE_URL = "http://127.0.0.1:8080"
$env:DVS_API_KEY = "dev-key-rw"
python -m pytest tests/contract
```

Consulta [`tests/contract/README.md`](tests/contract/README.md) y
[`tools/stub_server/README.md`](tools/stub_server/README.md) para sus alcances. Las pruebas de
integración Ray son separadas y requieren el runtime Ray local; no se ejecutan con la suite
unitaria ordinaria. El target definido para ellas es `make test-integration` (o
`python -m pytest tests/integration -m integration`).

## Datos y experimentos

El generador `experiments.data_gen` usa una semilla explícita y escribe vectores, metadatos,
consultas y ground truth exacto. `make data` genera los datasets L2 y cosine configurados en el
`Makefile`. Cada ejecución del harness genera su propio dataset bajo `runs/<run_id>/dataset/` y
rechaza reutilizar un directorio que ya contiene resultados.

Con el stub activo, ejecuta un baseline E2:

```powershell
python -m experiments.runner --scenario e2 --target-kind stub --base-url http://127.0.0.1:8080 --run-id e2-stub-01
```

En Linux/macOS/WSL, el atajo del `Makefile` para el mismo escenario es:

```sh
make exp SCENARIO=e2 EXP_ARGS="--target-kind stub --base-url http://127.0.0.1:8080 --run-id e2-stub-01"
```

Para ejecutar E3 en el stub:

```powershell
python -m experiments.runner --scenario e3 --target-kind stub --base-url http://127.0.0.1:8080 --run-id e3-stub-01 --queries 20
```

E3 ejecuta lectores y escritores concurrentes sobre IDs compartidos y verifica que `metadata.ver`
coincida con `vector[0]`. Un baseline en el stub valida el harness y el contrato del stub; no
demuestra propiedades de actores Ray, distribución ni resiliencia.

El harness escribe `run.json`, `client/latencies.csv`, historiales JSONL, snapshots de estado y
métricas, dataset/ground truth y `report.md`. Calcula p50/p95/p99 por operación con interpolación
lineal de NumPy, incluyendo errores; la tasa de error usa todas las operaciones, el porcentaje de
parciales solo búsquedas y recall@k es `|resultados ∩ ground_truth| / min(k, |ground_truth|)`.
Una búsqueda fallida aporta recall cero. Las ejecuciones se guardan bajo `runs/`, directorio
ignorado por Git.

Cada ejecución comprueba además G8 (ninguna búsqueda por encima del plazo + 100 ms,
`deadline_check`) y, si hubo escrituras, que ninguna escritura confirmada falte en las réplicas
supervivientes (`durability_check`). Con un fallo, el runner divide además las operaciones en
antes / durante / después del fallo
(`fault_windows.json` y una tabla en `report.md`) y escribe una serie por segundo
(`client/timeline.csv`). `python -m experiments.analysis runs/<run_id>` lo recalcula para una
ejecución existente. La evidencia que cita el informe se copia a `experiments/results/` con
`python -m experiments.archive runs/<run_id> ...`: resúmenes en claro, y latencias, logs e
historias comprimidos. El dataset no se copia: se regenera con la semilla de `run.json`.

`python -m experiments.history_checker runs/<run_id>/client` comprueba las historias del SDK
contra las garantías del contrato:
- escrituras confirmadas perdidas (G1) y lecturas `strong` atrasadas (G7);
- read-your-writes (G6);
- resurrecciones tras un delete y versiones que ninguna escritura dejó;
- reaplicaciones de un `request_id` (G2) y dos escrituras en la misma posición de un shard (G4).

Con `--observations`, añade las mezclas de E3 (G3). Supone historias completas desde un clúster
vacío y clientes en un mismo anfitrión, porque compara sus relojes monotónicos.

La campaña completa de la Fase 1 (E1–E3 con sus fallos, un clúster nuevo por ejecución) se
reproduce con `experiments/campaign_f1.sh` (o `experiments/campaign_f1.sh <run_id> ...` para
algunas). La evidencia citada en `docs/fase1_ray/04_experimento_inicial.md` está en
`experiments/results/f1/`.

## Inyección de fallos

Los fallos Docker/SO solo apuntan a contenedores etiquetados del proyecto Compose `dvs-f1`. La
herramienta verifica esas etiquetas antes de actuar y registra solicitud, aplicación y recuperación
en `faults.jsonl`, con UTC y tiempo monotónico. La recuperación comprueba que Ray vuelva a mostrar
cuatro nodos y que el endpoint de salud responda. Usa el inyector solo con el Compose de este
repositorio.

Inspecciona servicios y réplicas antes de elegir un objetivo:

```powershell
python -m experiments.faults --run-dir runs/fault-inspection info
```

Escenarios disponibles: `docker-kill` (detiene un servicio Compose y lo vuelve a levantar),
`kill-pid` (termina el PID de un actor Ray seleccionado), `docker-pause`, `netem`,
`disconnect`, `ray-delay` (una réplica, `s1/r0`, o un shard entero, `s1`) y `ray-kill-shard`
(mata sin reinicio todas las réplicas de un shard;
F1 no las recrea, así que el shard queda caído hasta reiniciar el clúster). E1 acepta `kill-pid`
y `docker-kill`. Por ejemplo, una pausa controlada:

```powershell
python -m experiments.faults --run-dir runs/fault-pause run --kind docker-pause --target ray-worker-1 --duration-seconds 5
```

`netem` está limitado a los workers y necesita `NET_ADMIN`, concedido por el Compose. Solo añade
una regla cuando la interfaz parte del qdisc por defecto y elimina únicamente la regla que creó.
El modo `ray-delay` llama al gancho de fallos interno de Ray (`dvs.ray_impl.faults`); es un retraso dentro del actor, no una
degradación real de la red. No uses el stub para afirmar resultados de fallo Ray.

Para una carga con retraso de shard en Ray, elige un `replica_id` mostrado por `info` y úsalo en
el harness:

```powershell
python -m experiments.runner --scenario e2 --target-kind ray --base-url http://127.0.0.1:8080 --run-id e2-ray-delay-01 --fault-kind ray-delay --fault-target <replica_id> --fault-ms 200
```

E1 también requiere un clúster Ray activo y un `replica_id` válido. El harness lo combina con carga
mixta y `kill-pid`:

```powershell
python -m experiments.runner --scenario e1 --target-kind ray --base-url http://127.0.0.1:8080 --run-id e1-ray-kill-01 --fault-kind kill-pid --fault-target <replica_id>
```

Sustituye `<replica_id>` por uno que haya devuelto `info`; consulta también
`python -m experiments.runner --help` antes de elegir parámetros. Las ejecuciones de sistema y
resiliencia son distintas de los tests unitarios y no deben describirse como realizadas si no se
ejecutaron en el clúster real.

### Campaña de la Fase 3

`experiments/scenarios_f3.yaml` es el catálogo: qué se ejecuta, qué se afirma y qué se predice. Una
orden ejecuta un escenario sobre un clúster nuevo, comprueba que la ejecución vale como evidencia y la
archiva en `experiments/results/f3/` con su registro. Se niega a empezar si la predicción no está
commiteada.

```sh
make exp-native                       # lista los escenarios
make exp-native SCENARIO=F0-prueba    # uno; con SCENARIO=F0, todos los de ese ID
make campaign-f3                      # calentamiento y todos
```

En Windows, sin `make`: `python -m experiments.exp_native run F0-prueba`. Detalles en
[`docs/interfaces_internas.md` §16](docs/interfaces_internas.md).

### Fallos de la Fase 2 (proyecto `dvs-f2`)

`experiments/faults_native.py` actúa solo sobre los contenedores `n1`..`n5` del proyecto `dvs-f2`
y escribe cada paso en `faults.jsonl`. Un fallo se escribe `TIPO:OBJETIVO[;clave=valor]`, y el
objetivo puede ser un nodo o un rol que se resuelve al aplicarlo (`leader:s0`, `follower:s0`,
`leader:most`, el nodo que más lidera, o `idle:1`, uno que no lidera nada):

| Tipo | Ejemplo | Efecto |
|---|---|---|
| `node-kill` | `node-kill:n2` | `docker kill` del nodo; se recupera con su volumen |
| `node-pause` | `node-pause:leader:s0` | `docker pause` / `unpause` |
| `proc-kill` | `proc-kill:n1/storage` | `kill -9` por pidfile; lo relanza el supervisor |
| `proc-pause` | `proc-pause:leader:s0/storage` | `SIGSTOP` por pidfile (congelado, no muerto) y `SIGCONT` al recuperar |
| `netem` | `netem:n5;delay_ms=400;loss_pct=5` | `tc netem` en `eth0` del nodo: todo lo que sale de él. Con `scope=cluster`, todo menos las respuestas de su gateway a los clientes (un nodo lento para el resto del clúster, con el tramo cliente → gateway sano) |
| `partition` | `partition:n1,n2\|n3,n4,n5` | iptables `DROP` entre los grupos, en los dos sentidos |
| `native-delay` | `native-delay:all;ms=800;ops=search` | `Admin.InjectDelay` (`python -m dvs.native.faults`) |

Varios `--fault` en una orden se aplican a la vez; más de 2 componentes caídos se rechazan salvo
con `--beyond-tolerance`. Tras recuperar, espera a que los 5 nodos estén sanos y todos los gateways
vean una réplica lista de cada shard.

```powershell
python -m experiments.faults_native --run-dir runs/f2-faults info
python -m experiments.faults_native --run-dir runs/f2-faults run --fault proc-kill:leader:s0/storage --fault node-kill:n4 --duration-seconds 10
python -m experiments.faults_native --run-dir runs/f2-faults heal
```

El runner de la Fase 2 ejecuta los mismos escenarios (`e1`, `e2`, `e3`) contra los 5 nodos, con
el SDK repartiendo entre los gateways y los fallos de arriba, uno o dos a la vez:

```powershell
$env:DVS_RUN_ID = "f2-e1-leader"   # el mismo que al levantar el clúster: sus logs van a runs/<id>
python -m experiments.runner_native --scenario e1 --run-id f2-e1-leader --fault proc-kill:leader:s0/storage --fault node-kill:follower:s0 --fault-after 2 --fault-duration 8
```

La Fase 3 añade cargas que se combinan entre sí y con los fallos: `--scenario mix --write-percent 20`
(cualquier proporción de escrituras), `--hot-shard 0`, `--filter-percent 90` y `--client-timeout 2`. Y una
que va sola, `--scenario read-back --read-after 0,50,150`: cuánto tarda un cliente en ver su propia escritura.
Con `--scenario load --clients 1`, la carga masiva es la carga de trabajo y el fallo cae en mitad de ella.
Detalles en [`docs/interfaces_internas.md` §16](docs/interfaces_internas.md).

Además del informe de F1, `report.md` da el failover por shard (una sonda de escritura por shard),
el tiempo hasta que los nodos recuperados vuelven a estar listos, las elecciones, renuncias y
truncados de los logs, la lectura `strong` final de cada id escrito y el checker de historias.
`experiments/campaign_f2.sh` (Linux, GNU Make) repite cada ejecución sobre un clúster nuevo con
los volúmenes vacíos.

`heal` limpia lo que deje un experimento interrumpido (arranca, reanuda y quita reglas). `netem`
necesita el módulo `sch_netem` del núcleo: lo tiene un Linux normal, pero no el núcleo de WSL2 que
usa Docker Desktop en Windows.

## Documentación del proyecto

- [Introducción: el problema y las decisiones de diseño](docs/00_introduccion.md) e
  [interfaces internas](docs/interfaces_internas.md).
- [Contrato HTTP](docs/fase1_ray/01_contrato_api.md), [arquitectura Ray](docs/fase1_ray/02_arquitectura_ray.md)
  y [registro del experimento inicial](docs/fase1_ray/04_experimento_inicial.md).
- [Informe de arquitectura de la Fase 2](docs/informe_arquitectura/README.md).
- [Despliegue Ray](deploy/ray/README.md), el [SDK y CLI](src/dvs/client/) y
  [stub del contrato](tools/stub_server/README.md).
- [Declaración de uso de IA](ai_use.yaml).

## Uso de IA, terceros y licencias

[`ai_use.yaml`](ai_use.yaml) sigue el formato que exige la metodología del curso (`used`,
`tools`, `activities`, `verification`) y cubre a todo el equipo: Claude Code (Anthropic) y Codex
(OpenAI). Cada integrante es responsable de entender, probar y poder modificar todo lo entregado.

Ray es el runtime de terceros usado en Fase 1, fijado a `2.60.1`
([PyPI: Apache 2.0](https://pypi.org/project/ray/2.60.1/)). NumPy, Pydantic, PyYAML, FastAPI,
Uvicorn, HTTPX, gRPC (`grpcio`) y Protocol Buffers (`protobuf`) son dependencias directas
declaradas en `pyproject.toml`; las dos últimas, para el canal interno de la Fase 2. La tabla
muestra las versiones observadas al redactar este README y las licencias de sus metadatos; no
fija las versiones permitidas por el proyecto.

| Paquete | Versión observada | Licencia declarada |
|---|---:|---|
| [Ray](https://pypi.org/project/ray/2.60.1/) | 2.60.1 | Apache 2.0 |
| [NumPy](https://pypi.org/project/numpy/2.5.5/) | 2.5.5 | BSD-3-Clause, 0BSD, MIT, Zlib y CC0-1.0 |
| [Pydantic](https://pypi.org/project/pydantic/2.14.4/) | 2.14.4 | MIT |
| [PyYAML](https://pypi.org/project/pyyaml/6.0.4/) | 6.0.4 | MIT |
| [FastAPI](https://pypi.org/project/fastapi/0.165.0/) | 0.165.0 | MIT |
| [Uvicorn](https://pypi.org/project/uvicorn/0.54.0/) | 0.54.0 | BSD-3-Clause |
| [HTTPX](https://pypi.org/project/httpx/0.29.0/) | 0.29.0 | BSD-3-Clause |
| [gRPC (grpcio)](https://pypi.org/project/grpcio/1.85.4/) | 1.85.4 | Apache-2.0 |
| [Protocol Buffers (protobuf)](https://pypi.org/project/protobuf/6.33.6/) | 6.33.6 | BSD-3-Clause |
| [grpcio-tools](https://pypi.org/project/grpcio-tools/1.75.0/) (desarrollo) | 1.75.0 | Apache-2.0 |
| [types-protobuf](https://pypi.org/project/types-protobuf/6.32.1.20260221/) (desarrollo) | 6.32.1.20260221 | Apache-2.0 |
| [types-grpcio](https://pypi.org/project/types-grpcio/1.85.0.20261122/) (desarrollo) | 1.85.0.20261122 | Apache-2.0 |
| [pytest](https://pypi.org/project/pytest/9.2.0/) (desarrollo) | 9.2.0 | MIT |
| [pytest-asyncio](https://pypi.org/project/pytest-asyncio/1.5.0/) (desarrollo) | 1.5.0 | Apache-2.0 |
| [Hypothesis](https://pypi.org/project/hypothesis/6.170.17/) (desarrollo) | 6.170.17 | MPL-2.0 |
| [Ruff](https://pypi.org/project/ruff/0.17.6/) (desarrollo) | 0.17.6 | MIT |
| [mypy](https://pypi.org/project/mypy/2.4.1/) (desarrollo) | 2.4.1 | MIT |

La imagen de la Fase 2 (`deploy/native/Dockerfile`) parte de la imagen oficial de Docker
`python:3.12-slim` (CPython, licencia PSF, sobre Debian) y no lleva Ray. Instala con `apt` tres
herramientas del sistema que usan los ganchos de fallos: `iproute2` (`tc netem`), `iptables`
(particiones) y `procps` (`kill` por pidfile). Son software libre distribuido por Debian bajo
licencias GPL; el texto exacto está en `/usr/share/doc/<paquete>/copyright` dentro de la imagen.
Se ejecutan como programas aparte: el código del proyecto no las enlaza. Las versiones exactas de
los paquetes Python de esa imagen están en `deploy/native/constraints-image.txt` y pueden ser
más nuevas que las de la tabla.

La declaración del entorno no enumera exhaustivamente las dependencias transitivas ni reemplaza
los avisos de licencia distribuidos con cada paquete. Faiss, Milvus y Weaviate aparecen en la
documentación como referencias comparativas; no
están declarados como dependencias del proyecto. Los nombres y marcas pertenecen a sus titulares.
El proyecto es independiente y no está afiliado, patrocinado ni respaldado por esos titulares.
No se encontró un archivo `LICENSE` en la raíz del repositorio; este aviso tampoco concede una
licencia al código del proyecto.

## Problemas conocidos del entorno

- **Ruta del repositorio con espacios + Ray Client.** Si el `.venv` vive en una ruta con espacios
  (p. ej. `Proyecto SD/`), `ray start --head` no consigue lanzar el servidor de Ray Client
  (puerto 10001): Ray construye ese comando sin entrecomillar la ruta del intérprete. No afecta al
  Compose (la ruta en la imagen es `/workspace`) ni a `make run-ray-local` (no usa Ray Client).
- **Autenticación por token de Ray 2.60.** Si existe `~/.ray/auth_token` (Ray lo crea al hacer
  `ray.init()` local), `ray start --head` activa la autenticación por token y un cliente
  `ray://` debe arrancarse con `RAY_AUTH_MODE=token` para enviarlo. En los contenedores del
  Compose no hay token: la autenticación queda desactivada, coherente con el modelo de amenazas
  (red interna del clúster confiable).
- **`netem` en Docker Desktop.** El núcleo de WSL2 que usa Docker Desktop en Windows no trae el
  módulo `sch_netem`, así que los fallos `netem` de las dos fases solo funcionan en un Linux
  normal.
- **Cinco nodos en una sola máquina.** En Docker Desktop, con los 5 contenedores de la Fase 2
  compartiendo CPU bajo carga, se observó que un seguidor deja de oír al líder más de un segundo y
  empieza una elección innecesaria. Las mediciones de rendimiento y de failover en un solo
  anfitrión deben leerse con eso en cuenta.

## Limitaciones conocidas

- La Fase 1 conserva el estado en memoria; no implementa persistencia durable ni failover.
- El stub es un proceso único y no permite probar distribución, pérdida de shards ni respuestas
  parciales.
- Las propiedades de recuperación y degradación de red requieren ejecutar los escenarios contra
  el clúster real (el Compose Ray en la Fase 1, el nativo en la Fase 2; no el storage falso).
- En la Fase 2 el log de Raft no se compacta y no hay snapshots: crece con cada escritura y un
  nodo que arranca vuelve a aplicarlo entero (con 132 000 entradas, listo en 2,5 s). Es una
  decisión registrada en el informe de arquitectura.
- Los plazos de `deploy/native/config.native.yaml` están calibrados (RJ-04) para esta máquina:
  5 contenedores en un mismo anfitrión, que comparten CPU. La capacidad de búsqueda con 100 000
  vectores es ~25 búsquedas/s sin parciales (índice exacto en Python); por encima, las respuestas
  llegan dentro del plazo marcadas como parciales.
- El canal gRPC interno no usa TLS ni autenticación: supone una red interna de confianza.
  `config.native.yaml` deja activos los ganchos de fallos (`Admin`), pensados solo para
  desarrollo y experimentos, y sus claves de API son de prueba.
- Los checks de metadatos de dependencias reflejan el entorno de validación. Las versiones no
  fijadas pueden resolver a versiones diferentes al instalar en otra fecha.
