# 3. Fichas por componente

> 🚧 **En redacción:** §3.3–3.5 completas (R-17); §3.1, §3.2, §3.6 y §3.7 pendientes (J-20).
> Se repite la misma ficha por cada componente.
> Componentes previstos (Raft por shard, RF = 5):
> 1. Cliente / SDK de referencia
> 2. Gateway (API + coordinador de consultas)
> 3. Proceso de almacenamiento (nodo)
> 4. Réplica de shard: módulo de consenso (Raft)
> 5. Réplica de shard: máquina de estados (`ShardCore` + dedup)
> 6. Almacenamiento persistente (log + estado de Raft + snapshots)
> 7. Configuración de clúster (bootstrap)
>
> Herramientas de verificación (fuera del runtime, pero se describen): inyector de fallos y
> checker de historias.

---

## Plantilla de ficha

### Componente: _nombre_

| Campo | Contenido |
|---|---|
| **Responsabilidad** | |
| **Ubicación** | (qué nodo/proceso; cuántas instancias) |
| **Entradas** | (mensajes que recibe, de quién) |
| **Salidas** | (mensajes que emite, a quién) |
| **Estado que posee** | (qué, dónde vive, si es durable, quién es autoritativo) |
| **Dependencias** | |
| **Protocolo** | (RPC, formato, versión, timeouts) |

**Cómo toma decisiones:** _(p. ej. qué réplica elegir, cuándo hacer hedge, cuándo confirmar,
cuándo convocar elección)_

**Por qué este diseño:** _(alternativas consideradas y compromiso)_

**Fallo propio:** _(qué pasa si este componente cae, se cuelga o se reinicia; quién lo detecta;
qué estado se pierde o se recupera)_

**Fallo de una dependencia:** _(qué hace si su dependencia está lenta, caída o particionada)_

**Evidencia:** _(tests y experimentos que lo respaldan)_

---

## 3.1 Cliente / SDK

_(pendiente)_

## 3.2 Gateway

_(pendiente)_

## 3.3 Proceso de almacenamiento

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Alojar las réplicas de un nodo (una por shard) y conectarlas con el resto del sistema: atiende al gateway (escrituras, lecturas por nivel, estado), intercambia los mensajes de consenso con los otros 4 nodos, da el ritmo de los timeouts de Raft (*ticks*) y aplica la política de fallos del disco. |
| **Ubicación** | Un proceso por nodo, 5 en total: `python -m dvs.native.node` ([`node/__main__.py`](../../src/dvs/native/node/__main__.py), [`node/process.py`](../../src/dvs/native/node/process.py)). En el despliegue, comparte contenedor con el gateway de su nodo (A1, D19). |
| **Entradas** | Del gateway: `ShardNode.Write`, `Search`, `Get`, `Status`. De los otros nodos: `Raft.RequestVote` y `Raft.AppendEntries`. Del operador o de la campaña: `Admin.InjectDelay`, `DropPeers`, `ClearFaults` (solo con `fault_injection.enabled`). Al arrancar: la configuración (`DVS_CONFIG`, A2), su identidad (`DVS_NODE_ID`) y su directorio de datos. |
| **Salidas** | Las respuestas de A3/A4 a cada RPC. Hacia los pares: las peticiones de consenso de sus réplicas (`GrpcPeerBus`). Logs JSON con los eventos de A8. Códigos de salida: 0 (SIGTERM), 2 (configuración inválida o `node_id` desconocido), 3 (log corrupto), 70 (error de disco en marcha). |
| **Estado que posee** | Volátil: la `incarnation` (UUID nuevo en cada arranque), los ganchos de fallos activos y los canales gRPC. Durable, a través de sus réplicas: `<data_dir>/s{shard}/raft.log` y `hardstate.json` (A1), uno por shard. No es autoritativo sobre nada por sí mismo: cada réplica lo es solo de su copia, y lo confirmado lo decide el grupo Raft de cada shard. |
| **Dependencias** | Configuración estática (A2), disco local (A5, `FileLogStore`), red hacia los otros 4 nodos. |
| **Protocolo** | gRPC (A3), un canal reutilizado por par. Plazos: cada RPC de consenso, `raft.rpc_timeout_ms` (500 ms); cada llamada recibida trabaja dentro del plazo que trae el cliente menos un margen (10 %, como mucho 50 ms) para que la respuesta llegue antes de que venza (`server.budget`); una escritura respeta además el plazo del líder (`WriteRequest.timeout_ms`). Todos los mensajes llevan `version = 1`. |

**Cómo toma decisiones:**
- **Traducción de A4.** La réplica decide cada caso y el servidor solo lo convierte en gRPC
  ([`node/server.py`](../../src/dvs/native/node/server.py)): cola llena → `RESOURCE_EXHAUSTED`;
  réplica parada o par descartado → `UNAVAILABLE`; sin respuesta de consenso a tiempo →
  `DEADLINE_EXCEEDED`; petición mal formada, shard desconocido o emisor que no es un par →
  `INVALID_ARGUMENT`; `not_leader` / `not_ready` → respuesta con ese estado y la pista del líder.
- **Quién habla de consenso.** Una petición de consenso solo se acepta de un nodo de la
  configuración (`candidate_id` o `leader_id`).
- **Ritmo.** Un *ticker* reparte un tick a cada réplica cada `raft.tick_ms` (50 ms), programado
  con el reloj monotónico sin acumular deriva. Si el proceso se retrasa, los ticks perdidos se
  descartan en vez de dispararse en ráfaga: un tick perdido solo alarga un timeout, que es la
  dirección segura.
- **Envíos a los pares.** Cada petición de consenso es un RPC independiente con plazo; si falla
  o vence, es un mensaje perdido y Raft lo reenvía en el siguiente latido. Como mucho 1024 en
  vuelo por par; el resto se descarta (D13). Un par que deja de responder se registra una vez
  por racha (`raft.peer_unreachable` / `raft.peer_recovered`).
- **Arranque y parada.** Carga cada réplica desde su disco antes de escuchar; con un log
  corrupto no arranca (salida 3). Con SIGTERM deja de hacer ticks, para las réplicas (lo
  pendiente se responde como resultado desconocido o no disponible) y deja terminar las llamadas
  en curso un segundo.

**Por qué este diseño:**
- **Un proceso por nodo, no uno por réplica.** Con 5 nodos y S = 8 serían 40 procesos: más
  memoria y un despliegue más complejo, sin ganar aislamiento de fallos (un nodo cae entero de
  todas formas). Coste: las 8 réplicas comparten el GIL de Python (ver §3.5).
- **asyncio para la red, hilos para el disco y el cálculo.** El bucle de eventos solo hace E/S;
  el `fsync` y la búsqueda van a hilos, para que una búsqueda larga no retrase los latidos
  (lección del directorio bloqueante de Ray en la Fase 1, `fase1_ray/03`).
- **Respuestas de consenso síncronas (A3).** `AppendEntries` devuelve su `AppendReply` en la
  misma llamada, aunque el núcleo de Raft produce las respuestas como mensajes de salida. El
  servidor empareja cada respuesta con su petición mediante una cola FIFO por (par, tipo); es
  correcto porque el núcleo responde exactamente una vez y en orden a cada petición, y un test de
  propiedad lo fija. Alternativa descartada: que la respuesta viaje como otra petición, que
  habría cambiado A3 y duplicado conexiones.
- **Error de disco = crash (C4-1).** Tras un `fsync` fallido no se sabe qué quedó en disco;
  seguir vivo es el error del "fsyncgate" de PostgreSQL (2018). Detenerse lo convierte en un
  fallo de proceso, que el diseño ya tolera.

**Fallo propio:**
- **Crash o `kill -9`.** Sus pares ven `UNAVAILABLE` o vencimientos y tratan sus mensajes como
  perdidos. En cada shard que lideraba, las otras 4 réplicas eligen líder nuevo: la primera
  escritura aceptada llega 1,1–1,5 s después del `kill -9` con los tiempos de producción (R-15).
  Lo confirmado no se pierde: estaba persistido en una mayoría.
- **Reinicio.** Nueva `incarnation`; carga su log del disco (0,33 s para 132 000 entradas) y
  todas sus réplicas quedan **no listas** hasta alcanzar lo que el líder había comprometido: en
  2,5 s las 8 estaban listas (R-16, RNF-4). Mientras tanto responde `unserved` a las lecturas.
- **Error de disco en marcha.** Sale con código 70 sin responder nada que dependa de esa
  escritura (C4-1); los otros 4 nodos siguen (R-15, con `RLIMIT_FSIZE`).
- **Log corrupto al arrancar** (un registro dañado con registros válidos detrás). No arranca
  (salida 3) y queda caído: cuenta como uno de los dos fallos tolerados. **No** se repara
  borrando su directorio: una réplica vacía vota y podría elegir a un líder sin una escritura
  confirmada. Perder el disco queda fuera del modelo (§1.4, §3.6).
- **Lento o sobrecargado.** Sus colas acotadas rechazan con `RESOURCE_EXHAUSTED`; el gateway
  prueba otra réplica en las lecturas y devuelve 429 en las escrituras. Una lectura cuyo
  solicitante ya se fue no se calcula (§3.5).

**Fallo de una dependencia:**
- **Un par caído o particionado:** sus RPC fallan rápido o por plazo; mensajes perdidos. Con
  hasta 2 pares caídos, cada shard conserva mayoría.
- **Disco lento:** cada `Ready` tarda más en persistirse; los eventos que llegan mientras tanto se
  agrupan en el siguiente (un solo `fsync` para todas las propuestas acumuladas: *group commit*
  sin código extra).
- **Configuración incoherente o `node_id` ajeno:** no arranca (salida 2).

**Evidencia:**
- `tests/unit/native/node/test_node_grpc.py`: 5 nodos con gRPC real y el transporte del gateway
  como cliente (cada respuesta de A4 vista desde los dos extremos; reinicio desde disco; disco
  que falla → 70; `Admin` deshabilitado).
- `tests/unit/native/node/test_node_main.py`: el ejecutable como subproceso (SIGTERM → 0,
  `node_id` desconocido → 2, log corrupto → 3).
- `make test-native` (`tests/integration/native/`): 5 procesos reales con `fsync`, `kill -9`,
  reinicio, partición 2|3 y error de disco real.
- `make perf-native`: rendimiento y recuperación (§3.5, cifras de R-16).

## 3.4 Consenso por shard

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Para cada shard, ordenar sus escrituras en un historial único (el log), confirmar cada entrada solo cuando está persistida en una mayoría (3 de 5), elegir un líder por término, poner al día y reconciliar réplicas atrasadas o divergentes, y saber, para una lectura `strong`, que se sigue siendo líder. |
| **Ubicación** | Una instancia por réplica: 8 grupos de 5, 40 instancias en el clúster. El núcleo es una librería pura sin red, disco, reloj ni azar propios ([`native/raft/node.py`](../../src/dvs/native/raft/node.py), `RaftNode`); lo ejecuta el *driver* de cada réplica ([`native/replica.py`](../../src/dvs/native/replica.py)). |
| **Entradas** | `tick()` (paso del tiempo), `step(mensaje)` (`VoteRequest`/`VoteReply` con `pre_vote`, `AppendRequest`/`AppendReply` con `read_ctx`), `propose(comando)` (una escritura serializada) y `read_index(ctx)` (una lectura `strong`). |
| **Salidas** | Un `Ready`: lo que hay que persistir (`hard_state`, `truncate_from`, `entries`), los mensajes a enviar, las entradas comprometidas a aplicar en orden, las lecturas `strong` ya confirmadas (o descartadas), el cambio de rol y los eventos de A8 (`raft.election_started`, `raft.stepped_down`, `raft.truncated`, …). |
| **Estado que posee** | **Durable** (A5): término actual, voto de ese término y el log completo. **Volátil**: rol, líder conocido, índice comprometido y aplicado, `next_index`/`match_index` por seguidor, temporizadores y rondas de lectura. Lo autoritativo es lo comprometido por la mayoría, nunca una réplica sola. |
| **Dependencias** | El almacenamiento durable de su réplica (A5), los mensajes que el proceso le entrega y un generador aleatorio para los timeouts de elección. |
| **Protocolo** | Raft (Figura 2 del artículo) con pre-voto, *check quorum*, ReadIndex y retroceso rápido, sobre los mensajes de A3. Latido cada 100 ms; elección con timeout aleatorio en [1, 2) s; RPC con plazo de 500 ms; hasta 256 entradas por `AppendEntries` y 1000 propuestas sin comprometer por grupo. |

**Cómo toma decisiones:**
- **Elección.** Un seguidor que pasa un timeout de elección sin oír a un líder hace primero una
  **ronda de pre-voto** (C3-1): pregunta si le votarían, sin subir su término. Un par concede el
  pre-voto solo si el candidato tiene un log al menos tan actualizado como el suyo **y** él mismo
  no ha oído a un líder en el último mínimo de elección. Solo con mayoría de pre-votos sube el
  término y pide votos reales: un voto por término, persistido antes de responder.
- **Confirmación.** El líder cuenta su propia copia solo cuando ya está persistida, y compromete
  por mayoría **solo entradas de su término** (regla de la Figura 8); las anteriores quedan
  comprometidas indirectamente. Por eso un líder nuevo añade primero una entrada vacía (no-op).
- **Reconciliación.** Un seguidor rechaza un `AppendEntries` cuyo `prev_log_index/term` no
  coincide; el líder retrocede saltando términos enteros (pista `conflict_index`/`conflict_term`).
  Si hay entradas en conflicto, el seguidor las **trunca** (`raft.truncated`) y adopta las del
  líder. Una entrada comprometida no se trunca nunca (aserción en el núcleo).
- **Renuncia (C3-2).** Un líder que pasa un mínimo de elección sin respuesta de una mayoría
  renuncia solo (`raft.stepped_down`, `reason = check_quorum`). Así un líder aislado deja de
  aceptar escrituras y el cliente ve `not_leader` en lugar de un 504.
- **Resultado de una propuesta** (`ProposalTracker`): confirmada solo si se aplica **su propia**
  entrada (mismo índice y término); si el líder pierde el liderazgo o la entrada se trunca, el
  resultado es **desconocido**, nunca "fallido": pudo comprometerse con el líder siguiente.
- **Lectura `strong` (ReadIndex).** El líder fija como posición de lectura su índice comprometido,
  confirma que sigue siendo líder con una ronda de latidos posterior a la petición (eco de
  `read_ctx` de una mayoría) y avisa cuando lo aplicado alcanza esa posición. Antes necesita
  tener comprometida su no-op.
- **Contrato del driver.** Con cada `Ready`: persistir (primero `hard_state`, luego truncado,
  luego entradas) → enviar → aplicar → resolver propuestas y lecturas → `advance()`. Persistir el
  término y el voto **antes** que las entradas garantiza que un crash entre dos escrituras nunca
  deja en disco entradas de un término que el estado persistido no alcanza.

**Por qué este diseño:**
- **Raft por shard con 5 réplicas (D05)** frente a un plano de control más primario-backup (el
  esquema de las conferencias): un solo protocolo que resuelve elección, *fencing* (el término),
  replicación, puesta al día y truncado. Con 5 réplicas, cualquier par de fallos deja mayoría. El
  coste por escritura es el mismo (una ida y vuelta a la mayoría); el coste real son 5 copias.
- **Núcleo puro y determinista.** Sin E/S ni reloj propios, todo el protocolo se prueba sin
  sleeps: una red simulada con semilla reproduce cualquier ejecución, y un comprobador de
  invariantes se ejecuta en cada tick.
- **Pre-voto y *check quorum*** (C3-1, C3-2): una réplica aislada no infla su término, así que al
  volver no derriba a un líder sano; y un líder zombi no bloquea los pre-votos de la mayoría.
- **El log no se compacta (A5).** Con la escala del proyecto cabe entero en disco y en memoria, así
  que no hace falta `InstallSnapshot`: un nodo atrasado se pone al día con `AppendEntries`
  normales. Coste: la memoria y el tiempo de arranque crecen con la historia (medido en R-16).
- **Sin cambio de membresía ni transferencia de liderazgo.** Los miembros son fijos por
  configuración (D11). Un nodo perdido para siempre deja el grupo con 4 réplicas hasta que vuelva.

**Fallo propio:**
- **Cae el líder de un shard.** Sus seguidores dejan de oír latidos; tras el timeout (1–2 s), el
  pre-voto y la elección, hay líder nuevo con término mayor. Medido: primera escritura aceptada
  1,1–1,5 s después del `kill -9` (R-15); en la simulación, nuevo líder p99 en 77 ticks. Durante la
  ventana, las escrituras de ese shard reciben 503 reintentable (C1) y las búsquedas siguen.
- **Cae un seguidor.** Nada que hacer mientras queden 3: la mayoría sigue confirmando. Al volver,
  el líder le reenvía lo que falta.
- **Líder aislado en la minoría.** No compromete nada nuevo; renuncia solo; sus entradas sin
  confirmar se truncan al reparar la red. Comprobado con procesos reales (R-15, partición 2|3).
- **Votos divididos.** Nadie gana; los timeouts aleatorios separan el siguiente intento.

**Fallo de una dependencia:**
- **Disco:** una escritura durable que falla detiene el proceso (C4-1, §3.3); un crash entre dos
  escrituras de un `Ready` deja un estado del que se arranca bien (hard state primero).
- **Red:** pérdidas, duplicados, retrasos y reordenamiento no cambian lo comprometido (Log
  Matching); en una partición solo el lado con mayoría compromete.

**Evidencia:**
- Feature 003: tests guionizados de cada regla; 8 escenarios en red simulada; fuzz con
  comprobador de invariantes en cada tick (Election Safety, Log Matching, Leader Completeness,
  State Machine Safety) con 500 semillas sin violaciones (`make test-raft-long`); 3 mutaciones
  deliberadas que el comprobador detecta (`tests/unit/native/raft/test_mutations.py`).
- Con procesos reales (`make test-native`): `kill -9` del líder sin perder escrituras confirmadas,
  partición 2|3 con renuncia por `check_quorum`, truncado (`raft.truncated`) y ninguna elección
  al reparar.
- Orden de persistencia: `test_a_crash_between_the_writes_of_one_ready_leaves_a_store_that_restarts`.

## 3.5 Máquina de estados del shard

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Convertir el log comprometido de un shard en el estado que ven los clientes: vectores, metadatos y tabla de deduplicación. En el líder, decidir qué escrituras se proponen; en cualquier réplica, servir las lecturas según el nivel pedido y decidir cuándo está **lista** para servir. |
| **Ubicación** | Una por réplica, dentro del proceso de almacenamiento. El estado es el `ShardCore` de la Fase 1 ([`core/shard_core.py`](../../src/dvs/core/shard_core.py), [`core/vector_store.py`](../../src/dvs/core/vector_store.py)), sin cambios de comportamiento; las reglas de la réplica están en [`native/replica.py`](../../src/dvs/native/replica.py). Cada réplica tiene **un hilo propio** para aplicar y leer. |
| **Entradas** | Las entradas comprometidas, en orden (del consenso). Lotes de escrituras de un shard (en el líder). Búsquedas y `get` con `consistency` y, en `read_your_writes`, la posición mínima del token. |
| **Salidas** | Por cada escritura, su resultado (`ok` con el token `{shard, seq}`, `already_exists`, `not_found`, `idempotency_conflict`) o `deadline_exceeded` si el resultado es desconocido. Por cada lectura: `ok` con su posición aplicada, `stale`, `unserved` o `not_leader` con pista (A4). |
| **Estado que posee** | Vectores (float32), metadatos, versión de cada id (el índice de la escritura vigente), tabla de deduplicación `(colección, id, request_id) → (huella, resultado)` y posición aplicada. Todo se **deriva del log**: no se persiste aparte; tras un reinicio se reconstruye reaplicando el log, sin snapshot local (J-07 descartada: con 132 000 entradas, 2,5 s hasta estar lista). |
| **Dependencias** | El consenso de su shard (§3.4), que le entrega entradas comprometidas y confirma el liderazgo para `strong`. |
| **Protocolo** | Llamadas locales dentro del proceso. El comando de cada entrada es el `WriteOp` de A3 serializado en protobuf; una entrada vacía es la no-op del líder. |

**Cómo toma decisiones:**
- **Escrituras, en el líder** (sin esperas entre la comprobación y la propuesta):
  - si no es líder → `not_leader` con la pista; si es líder pero aún no está listo → `not_ready`;
  - una operación de otro shard → `invalid_argument` sin proponerla;
  - `request_id` ya **aplicado** → el resultado original con el mismo token; **en vuelo** con la
    misma huella → espera el mismo resultado; con otra huella → `idempotency_conflict` (D07);
  - si no, la propone y espera, con plazo, a que se aplique **su** entrada. Si el plazo vence o se
    pierde el liderazgo → `deadline_exceeded` (resultado desconocido): sigue en vuelo, y un
    reintento con el mismo `request_id` la encuentra.
  - Si una escritura entra dos veces al log (reintentos cruzados con un cambio de líder), la
    aplicación detecta el duplicado y devuelve a las dos el resultado y el token del primero.
- **Lecturas:**
  - réplica no lista → `unserved`, en cualquier nivel;
  - `eventual` → el estado aplicado de esta réplica, con su posición;
  - `read_your_writes` → si la posición aplicada no alcanza el token, `stale` **de inmediato**, sin
    esperar (D08): el gateway prueba otra réplica o el líder;
  - `strong` → solo en el líder, con ReadIndex (§3.4) y esperando a tener aplicada la posición de
    lectura, todo dentro del plazo; un seguidor responde `not_leader`, y un líder que no confirma
    a tiempo, `unserved`. Nunca un estado sin confirmar.
  - La búsqueda y la posición que se devuelve se leen en el mismo turno del hilo: la respuesta
    describe exactamente el estado buscado.
  - Una lectura cuyo solicitante ya se fue (plazo vencido o *hedge* perdedor) **no se calcula**.
- **"Lista"**: tras arrancar, un seguidor fija como objetivo el índice comprometido del primer
  líder que oye y queda lista al aplicarlo; un líder, al aplicar su no-op. Una vez lista, solo un
  reinicio la devuelve a "no lista": una réplica en la minoría de una partición sigue sirviendo
  `eventual` sin límite de tiempo, con su posición en cada respuesta (C4-2).

**Por qué este diseño:**
- **Un solo hilo por réplica (D12).** Aplicar y leer de una en una da a cada lectura un estado
  coherente sin locks: nunca vector nuevo con metadatos viejos (G3). Es el mismo modelo que el
  actor de la Fase 1, así que `ShardCore` no cambia entre fases.
- **Deduplicación dentro del estado replicado (D07).** Al aplicarse desde el log, sobrevive a
  reinicios y a cambios de líder sin mecanismo extra.
- **No esperar en `read_your_writes`.** Si la réplica esperara dentro de la lectura, en un solo
  hilo bloquearía justo la aplicación que espera.
- **"Lista" solo tras alcanzar al líder.** Es la lección del experimento E1 de la Fase 1: Ray
  reiniciaba el actor vacío y, sin esta marca, una búsqueda habría perdido datos sin decirlo.
- **Coste medido (R-16).** Las 8 réplicas de un nodo comparten el GIL. El índice exacto calcula
  las distancias dimensión a dimensión, para que sean bit a bit iguales en todas las réplicas, y
  solo libera el GIL dentro de cada operación de NumPy: en la práctica, las búsquedas de un nodo
  se calculan en serie. Con 100 000 vectores, una búsqueda dentro de la réplica tarda p99 11 ms y
  el clúster se satura en ~30–35 búsquedas/s. Por encima, el contrato degrada como promete:
  parciales marcados dentro del plazo, sin elecciones ni escrituras perdidas. El objetivo de
  latencia se recalibra en RJ-04 en búsquedas/s. Las escrituras de una réplica esperan detrás
  de sus búsquedas (y al revés).

**Fallo propio:**
- **Reinicio.** El estado se reconstruye aplicando el log desde el principio; hasta alcanzar al
  líder, la réplica responde `unserved` y no puede servir datos incompletos.
- **Una búsqueda muy lenta** retrasa las aplicaciones de **ese** shard en esa réplica; los demás
  shards del nodo y los latidos no se ven afectados.
- **Una entrada comprometida ilegible** (no decodifica) es corrupción: detiene el proceso, igual
  que un error de disco.

**Fallo de una dependencia:**
- **Sin líder (elección en curso):** las escrituras reciben `not_leader` sin pista o `not_ready`
  (503 reintentable en el gateway); las lecturas `eventual` siguen.
- **Liderazgo perdido con escrituras en vuelo:** todas `deadline_exceeded` (desconocido).
- **Réplica aislada de la mayoría:** sigue en `eventual` (cada vez más atrasada), `stale` en RYW, y
  `strong` no se sirve.

**Evidencia:**
- `tests/unit/native/node/test_replica_writes.py`: un test por requisito de escritura, incluido el
  duplicado que entra dos veces al log y la pérdida de liderazgo con escrituras en vuelo.
- `test_replica_reads.py`: cada nivel, `stale` inmediato, `strong` en seguidor y en líder
  aislado, réplica aislada que sigue en `eventual`, "lista" tras reiniciar.
- `test_replica_runtime.py`: lecturas concurrentes con escrituras sin mezclas, búsqueda lenta que no
  frena el nodo, lecturas abandonadas que no se calculan, cada fila de A4.
- `make test-native` y `make perf-native` (cifras de arriba).

## 3.6 Almacenamiento persistente

_(pendiente)_

_A declarar aquí (revisión de J-05, 2026-12-15): (1) la regla de la cola rota supone fallos de
proceso o de contenedor; un corte de luz podría verse como corrupción, y entonces la réplica no
arranca sin perder nada confirmado. (2) Un log corrupto deja la réplica caída: arrancarla con el
disco vacío no es seguro, porque votaría y podría elegir a un líder sin una escritura
confirmada. Perder el disco queda fuera del modelo crash-recovery (detalle en
`src/dvs/native/persistence/file_store.py`)._

## 3.7 Configuración de clúster

_(pendiente)_
