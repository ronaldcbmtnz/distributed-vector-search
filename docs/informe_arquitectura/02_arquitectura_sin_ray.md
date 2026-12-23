# 2. Arquitectura sin Ray

En la Fase 1, Ray ejecutaba las réplicas como actores, las colocaba en nodos distintos, servía de
directorio y las reiniciaba. En la Fase 2 no hay ningún middleware distribuido: cada una de esas
responsabilidades es un mecanismo nuestro, explícito y probado. Esta sección muestra qué
procesos hay, cómo se comunican (§2.1), qué reemplaza a cada cosa que hacía Ray (§2.2), qué no
se reconstruye (§2.3) y cómo se despliega (§2.4). El detalle de cada componente está en las
fichas de §3.

## 2.1 Nodos, procesos y canales

```
                 Clientes: SDK / CLI con la lista de los 5 gateways, o HTTP directo
                                  │ HTTP/JSON + API key
       ┌───────────────┬──────────┼──────────┬───────────────┐
       ▼               ▼          ▼          ▼               ▼
┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
│ nodo n1     │ │ nodo n2     │ │ nodo n3     │ │ nodo n4     │ │ nodo n5     │
│ supervisor  │ │ supervisor  │ │ supervisor  │ │ supervisor  │ │ supervisor  │
│ ├ gateway   │ │ ├ gateway   │ │ ├ gateway   │ │ ├ gateway   │ │ ├ gateway   │
│ │  :8080    │ │ │  :8080    │ │ │  :8080    │ │ │  :8080    │ │ │  :8080    │
│ └ storage   │ │ └ storage   │ │ └ storage   │ │ └ storage   │ │ └ storage   │
│    :7000    │ │    :7000    │ │    :7000    │ │    :7000    │ │    :7000    │
│  s0 … s7    │ │  s0 … s7    │ │  s0 … s7    │ │  s0 … s7    │ │  s0 … s7    │
│ [/data]     │ │ [/data]     │ │ [/data]     │ │ [/data]     │ │ [/data]     │
└──────┬──────┘ └──────┬──────┘ └──────┬──────┘ └──────┬──────┘ └──────┬──────┘
       └───────────────┴─────── red interna (gRPC) ────┴───────────────┘
   gateway de cualquier nodo → storage de los 5:  Write · Search · Get · Status
   storage ↔ storage, un grupo Raft por shard:   RequestVote · AppendEntries
```

Hay **5 nodos**, cada uno un contenedor con **dos procesos** bajo un supervisor:
- **storage** (`python -m dvs.native.node`): aloja una **réplica de cada uno de los 8 shards**
  (s0…s7). Cada réplica es un miembro del grupo Raft de su shard, con su log en el disco del nodo
  (§3.3–§3.6);
- **gateway** (`uvicorn dvs.api.main_native:app`): la API HTTP del contrato. No tiene estado
  propio; solo guarda en caché quién lidera cada shard (§3.2).

El fallo de un nodo es el de sus dos procesos. Como los 5 nodos alojan réplicas de todos los
shards, cada shard tiene 5 réplicas en 5 nodos distintos, y su líder lo elige Raft: no hay un
reparto de liderazgos asignado de antemano.

| Nodo | Procesos | Puertos | Disco |
|---|---|---|---|
| `n1`…`n5`, un contenedor cada uno | supervisor; gateway; storage con las réplicas `s0`…`s7` | gateway `8080`, publicado solo en `127.0.0.1:8081`…`8085`; storage `7000`, solo en la red interna | volumen propio en `/data`: por shard `s{k}/raft.log` y `hardstate.json` (sin snapshots: el log no se compacta) |

**Canales:**

| Canal | Extremos | Protocolo | Mensajes |
|---|---|---|---|
| Cliente → gateway | SDK, CLI o HTTP → **cualquiera** de los 5 gateways | HTTP/JSON con API key | Las operaciones del contrato (§1.2), `/v1/health`, `/v1/metrics`, `/v1/admin/status` |
| Gateway → storage | El gateway de un nodo → el storage de **los 5** nodos | gRPC, servicio `ShardNode` | `Write`: un lote de escrituras de un shard, al líder. `Search`: la búsqueda de un shard, a una réplica, con nivel de consistencia y token. `Get`: un id, con nivel y token. `Status`: rol, término, líder conocido y posiciones de cada réplica del nodo |
| Storage ↔ storage | Las 5 réplicas de cada shard (8 grupos Raft independientes) | gRPC, servicio `Raft` | `RequestVote` (también la ronda de pre-voto) y `AppendEntries` (entradas y heartbeats) |
| Operador → storage | `python -m dvs.native.faults` dentro de un nodo | gRPC, servicio `Admin` | `InjectDelay` y `ClearFaults` (`DropPeers` solo lo usan los tests locales sin Docker): solo para experimentos, con `fault_injection.enabled` |

Todos los mensajes internos están definidos en `proto/dvs/v1/internal.proto` y llevan un campo de
versión; el codec (`src/dvs/native/codec.py`) traduce entre ellos y el modelo del núcleo. Los
vectores viajan como bytes `float32` little-endian.

**Plazos de cada canal.** Ninguna espera remota es ilimitada. Los valores son los de
`deploy/native/config.native.yaml` y del SDK, calibrados con mediciones en el Compose (RJ-04,
`experiments/results/f2/rj04-calibration/`): con ellos hubo **0 elecciones** en 10 minutos de
carga sostenida, tanto con la carga de la campaña como en la capacidad de búsqueda. La tabla
dice qué hace cada uno al vencer y por qué tiene ese valor:

| Plazo | Canal | Qué pasa cuando vence | Valor y justificación |
|---|---|---|---|
| `deadline_ms` de la búsqueda | Cliente → gateway | El gateway responde con los shards que tenga, marcando los que faltan (G8) | 300 ms por defecto (el cliente elige entre 50 y 5000) |
| Timeout de petición del SDK | Cliente → gateway | El SDK reintenta con el mismo `request_id`; si el gateway no contestó, lo aparta durante un enfriamiento creciente y prueba otro | 5 s; hasta 3 reintentos con espera de 0,05 a 1 s; enfriamiento de 1 a 10 s. Si todos los gateways responden 503 (una elección en curso), las esperas entre reintentos suman como mucho 0,35 s (0,05 + 0,1 + 0,2 s, con *jitter*): la aplicación ve el 503 reintentable de C1 en vez de esperar |
| Plazo por intento (`attempt`) | Gateway → storage | La búsqueda de ese shard se repite en otra réplica (*hedge*, como mucho uno por shard); gana la primera respuesta | 120 ms: por debajo de la capacidad repite menos del 2 % de las llamadas a un shard. Por encima, casi todas lanzan su *hedge*: la carga de las réplicas se duplica como mucho (§1.6) |
| Plazo de escritura (`write`) | Gateway → storage | 504: resultado desconocido, que el cliente resuelve reintentando (G2) | 2000 ms. El criterio, fijado antes de medir, era `max(1000 ms, 4 × p99,9)` con un tope de 2000 ms: con 200 ms de retraso de red en el líder el p99,9 de las escrituras fue 611 ms (4 × 611 = 2444, por encima del tope). El gateway da a la llamada un margen sobre ese plazo (`max(0,5 s, 25 %)`), así que espera hasta 2,5 s, también a un líder aislado por una partición, antes de responder 504 |
| Sondeo de `Status` | Gateway → storage | El gateway actualiza a qué réplica lidera cada shard; entre sondeos, una respuesta `not_leader` con pista lo corrige al momento. Si el líder murió no hay pista: el sondeo es la única fuente | cada 500 ms (1 s antes de RJ-04): +1 punto de CPU por nodo en reposo; 250 ms costaba +2,9 |
| Copia del mapa de líderes (`map_cache_ttl`) | Dentro del gateway | — | 0: el coordinador lee siempre el seguimiento de líderes, que está en memoria. Con 2 s (el valor de F1, donde protege una llamada al `Catalog`) el gateway seguía mandando escrituras a un líder muerto hasta 2 s después de conocer al nuevo |
| Heartbeat | Storage ↔ storage | El líder manda `AppendEntries` aunque no haya entradas, para que los seguidores no lo den por caído | cada 100 ms (2 *ticks* de 50 ms): 10 latidos por cada mínimo de elección |
| Timeout de elección (aleatorio en un rango) | Storage ↔ storage | Un seguidor que no oye al líder hace una ronda de pre-voto y, si una mayoría lo apoya, convoca una elección | aleatorio en [1000, 2000) ms: 0 elecciones espurias con carga sostenida. No se baja: los 5 nodos comparten CPU, y con los plazos de antes de RJ-04, 2 de las 8 ejecuciones de pares de RJ-05 (con fallos) tuvieron una elección de más (con los valores finales, 1 de 8: un voto dividido, §5.2) |
| Plazo por RPC de Raft | Storage ↔ storage | La llamada se da por perdida; el líder reintentará con el siguiente heartbeat | 500 ms |

## 2.2 Qué hacía Ray y quién lo hace ahora

La tabla parte del mapa de dependencias de la Fase 1
([`../fase1_ray/03_mapa_dependencias_middleware.md`](../fase1_ray/03_mapa_dependencias_middleware.md)),
que además registra qué hacía Ray realmente, medido con una sonda.

| Responsabilidad que asumía Ray | Quién la asume ahora | Cómo, y dónde está en el código |
|---|---|---|
| **Ejecución remota** (métodos de actor con `.remote()`) | gRPC explícito | Llamadas unarias gateway → storage (`src/dvs/native/transport.py`) y entre réplicas (`src/dvs/native/node/grpc_bus.py`); servidor en `src/dvs/native/node/server.py` |
| **Worker con estado** (actor `ShardReplica` en memoria) | El proceso storage de cada nodo | Una `ShardReplica` por shard (`src/dvs/native/replica.py`), con su log durable (`src/dvs/native/persistence/file_store.py`); al reiniciar, el estado se reconstruye reaplicando ese log (no hay snapshot local, §6) |
| **Directorio** (actores con nombre en el GCS) | Configuración estática | La lista de nodos y direcciones es la misma en todos (`nodes` en `config.native.yaml`, `src/dvs/config.py`); el líder de cada shard se aprende con `Status` y con las pistas `not_leader` (`src/dvs/native/leaders.py`) |
| **Quién manda en cada shard** (primario fijo elegido al arrancar por el actor `Catalog`; no cambiaba nunca) | Elección de Raft por shard | `src/dvs/native/raft/node.py`: términos, votos con pre-voto, y renuncia del líder que pierde la mayoría (*check quorum*); un líder por término (§3.4) |
| **Replicación** (el primario reenviaba en memoria a los backups) | Log de Raft persistente | Una escritura se confirma cuando está guardada con `fsync` en 3 de 5 réplicas (§3.4, §3.6) |
| **Placement** (placement groups `STRICT_SPREAD`) | Fijo en la configuración | Cada nodo aloja una réplica de cada shard (RF = 5 = número de nodos); no hace falta decidir dónde va nada en tiempo de ejecución |
| **Resultado remoto** (`ObjectRef`, `ray.get`, `ray.wait`) | La respuesta de la RPC | No hay trabajos largos: cada RPC devuelve su resultado con un plazo |
| **Esperas con plazo y cancelación** (`asyncio.wait_for` + `ray.cancel`, porque un timeout local no detenía el trabajo remoto) | Plazos de gRPC | Cada llamada lleva su plazo; cancelar la espera cancela la RPC en el otro extremo (`transport.py`). El *hedge* de búsquedas está en `src/dvs/coordinator/scatter_gather.py` |
| **Supervisión y reinicio** (`max_restarts`, que devolvía el actor con el estado **vacío**) | Supervisor del nodo + recuperación desde disco | El supervisor relanza el proceso que muere, con pausa creciente (`deploy/native/supervisor.py`); la réplica recarga su log, se pone al día con el líder y no sirve lecturas hasta estar lista (§3.5) |
| **Serialización** (pickle/Arrow, transparente) | Protobuf con versión | `proto/dvs/v1/internal.proto` y el codec (`src/dvs/native/codec.py`) |
| **Orden de las operaciones en el estado** (el buzón del actor; la sonda mostró que Ray **no** respeta el orden de llamadas a un actor async) | La réplica | Una tarea por réplica consume una cola acotada en orden, y un único hilo aplica las entradas confirmadas y sirve las lecturas (`replica.py`, §3.5) |
| **Detección de fallos** (`RayActorError` al llamar a un actor muerto) | Timeouts propios en tres niveles | Raft sospecha del líder por el timeout de elección; el gateway aparta temporalmente una réplica que no responde y repite en otra; el SDK aparta un gateway que no contesta (§3.1, §3.2) |
| **Límites de recursos** (`num_cpus`, `max_pending_calls`) | Colas y semáforos acotados | Cola de comandos por réplica, máximo de propuestas sin confirmar por grupo (más → `overloaded`), admisión y límite por clave en el gateway (más → 429) |
| **Observabilidad** (dashboard y logs de Ray) | Lo nuestro | Logs JSON de cada proceso con término, posición e ids (`src/dvs/obs.py`), `/v1/metrics`, `/v1/admin/status`, historias de clientes con su checker (`experiments/history_checker.py`) |
| **Autenticación de las conexiones** (token de Ray) | API key en la frontera | El gateway autentica a cada cliente (`src/dvs/api/auth.py`); la red interna se supone confiable (§1.5) |

## 2.3 Capacidades de Ray que no reconstruimos

La pregunta que guía la Fase 2 es qué capacidades distribuidas necesita realmente este
problema. Lo que Ray ofrecía y el problema no necesita no se reimplementa:

- **Scheduler general de tareas y placement dinámico.** El número de shards y de nodos es fijo y
  cada nodo aloja todos los shards: no hay nada que colocar en tiempo de ejecución.
- **Object store distribuido.** No hay objetos grandes intermedios que compartir entre procesos:
  una búsqueda devuelve k resultados por shard, que caben en la respuesta de la RPC.
- **Reconstrucción por linaje** (volver a ejecutar las tareas que produjeron un objeto perdido).
  El estado se recupera desde el log durable, y la máquina de estados es determinista: aplicar
  el mismo log da el mismo estado.
- **Autoscaling y altas y bajas de nodos.** La membresía es estática (D11): cambiarla exigiría
  reconfigurar los grupos Raft y mover shards, y el contrato no lo pide.
- **Reinicio de actores con estado vacío.** Lo sustituye algo más fuerte: el proceso vuelve con
  su disco y se pone al día, en lugar de volver vacío.
- **Dashboard, Ray Client y envío de trabajos.** Los reemplazan los logs JSON, las métricas, el
  estado de administración y el harness de experimentos.

Tampoco se implementan mecanismos que el diseño no necesita, cada uno justificado en el registro
de decisiones (§6): compactación del log, snapshots y su transferencia entre réplicas (el log
completo cabe en disco, y un nodo con 132 000 entradas ya arranca en 2,5 s), *gossip* (la
membresía es estática), *2PC* (no hay transacciones entre shards) y CRDT (Raft da un orden total
por shard).

## 2.4 Despliegue

El despliegue es un proyecto Docker Compose, `dvs-f2` (`deploy/native/docker-compose.yml`),
que se levanta con `make up-native` y se para con `make down-native`.

- **Un contenedor por nodo** (`n1`…`n5`), todos de la misma imagen
  (`deploy/native/Dockerfile`): Python 3.12, las dependencias con versiones fijadas
  (`deploy/native/constraints-image.txt`) y el código. **La imagen no lleva Ray**: su
  construcción falla si `ray` se puede importar. Una variante para redes lentas
  (`Dockerfile.offline`) reutiliza el entorno local y borra Ray de la copia.
- **El supervisor** (`deploy/native/supervisor.py`) arranca el storage y el gateway, escribe sus
  PID en `/run/dvs/{storage,gateway}.pid` y relanza el que muere, con una pausa que crece de
  0,5 s a 5 s. No relanza el storage si sale con código 2 (configuración inválida) o 3 (log
  corrupto): una réplica nunca vuelve vacía. La variable `DVS_STORAGE_IMPL` elige el storage:
  `real`, el nodo Raft de esta arquitectura y el valor por defecto, o `fake`, un storage sin Raft
  para probar el gateway por separado.
- **Un volumen por nodo** montado en `/data`: el log y el estado duro de cada shard. Sobrevive a
  que el contenedor muera y vuelva.
- **Red:** una red interna de Compose, donde cada nodo se llama por su nombre (`n1:7000`). Cada
  nodo tiene una **IP fija** en esa red (`172.30.207.11`…`.15`; la subred se cambia con `DVS_NET`
  si choca con otra) y todos los contenedores llevan los 5 nombres en `/etc/hosts`: un nombre se
  resuelve sin preguntar al DNS de Docker, también con el nodo parado, y un nodo reiniciado vuelve
  con la misma dirección. Con el DNS de Docker, un nodo reiniciado tardaba hasta 6 s en verse
  (§5.4). Solo los gateways se publican, y solo en `127.0.0.1`.
- **Salud:** el healthcheck de cada contenedor comprueba **solo su nodo**
  (`python -m dvs.native.probe`: su storage responde a `Status` y su gateway responde HTTP), para
  que la caída de un nodo no marque a los demás. `make up-native` espera además a que los 5
  gateways vean una réplica lista de cada shard (`deploy/native/check_cluster.py`).
- **Configuración:** un único fichero para todos los nodos (`deploy/native/config.native.yaml`).
  Cada proceso sabe quién es por `DVS_NODE_ID`. Ahí se fijan los shards (8), los parámetros de
  Raft, el disco (`fsync`), los plazos, los límites
  del contrato, la admisión, las colecciones y las API keys (§3.7).
- **Evidencia:** la carpeta `runs/` del repositorio se monta en cada contenedor; con
  `DVS_RUN_ID`, los logs de todos los procesos de una ejecución quedan juntos en
  `runs/<id>/logs/`. Los contenedores tienen `NET_ADMIN` para que el inyector de fallos pueda
  usar `tc netem` e `iptables` (`experiments/faults_native.py`).

Los 5 contenedores corren en una sola máquina: simulan dominios de fallo, pero comparten núcleo,
CPU y disco (§1.5).
