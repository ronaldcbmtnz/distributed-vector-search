# 3. Fichas por componente

Cada componente tiene la misma ficha: una tabla con su responsabilidad, ubicación, entradas,
salidas, estado que posee, dependencias y protocolo; y después cómo toma decisiones, por qué este
diseño, qué pasa ante su propio fallo y ante el de una dependencia, y la evidencia que lo respalda.
Los componentes del sistema en marcha son el cliente (§3.1), el gateway (§3.2), el proceso de
almacenamiento (§3.3), el consenso por shard (§3.4), la máquina de estados del shard (§3.5), el
almacenamiento persistente (§3.6), la configuración del clúster (§3.7) y el supervisor de cada nodo
(§3.8). Las herramientas de verificación, fuera del runtime, van en §3.9.

## 3.1 Cliente / SDK

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Dar a las aplicaciones el contrato (§1.2) sin que tengan que resolver lo difícil: generar el `request_id`, reintentar sin duplicar, cambiar de gateway cuando uno no contesta, guardar los tokens de `read_your_writes` y dejar una historia de cada operación. |
| **Ubicación** | En el proceso de la aplicación, fuera del clúster: `DVSClient` y `AsyncDVSClient` ([`client/client.py`](../../src/dvs/client/client.py)) y la CLI `dvs` ([`client/cli.py`](../../src/dvs/client/cli.py)). Una instancia por aplicación o hilo de carga. |
| **Entradas** | Las llamadas de la aplicación; la lista de gateways (`base_url` o `DVS_BASE_URL`, separada por comas) y la API key (`DVS_API_KEY`). |
| **Salidas** | Peticiones HTTP/JSON a un gateway; los resultados o un error tipado (`APIError`, `TransportError` con `maybe_applied`, `ProtocolError`); opcionalmente una historia JSONL, una línea por operación (`history_path`, `DVS_HISTORY_PATH`). |
| **Estado que posee** | Volátil y local: el último token por shard y por id (para `read_your_writes`), y la sospecha sobre cada gateway (hasta cuándo se salta y cuántos fallos seguidos lleva). No es autoritativo sobre nada del sistema. |
| **Dependencias** | Al menos un gateway alcanzable. |
| **Protocolo** | HTTP/JSON del contrato. Timeout por petición `timeout` (5 s); hasta `max_retries` reintentos (3) con espera exponencial con *jitter* (0,05 s a 1 s, `RetryPolicy`); enfriamiento de un gateway que no contesta de 1 s a 10 s (`FailoverPolicy`, [`client/retry.py`](../../src/dvs/client/retry.py)). |

**Cómo toma decisiones:**
- **Qué gateway.** Los usa por turnos, saltándose los que están en enfriamiento. Si todos lo
  están, prueba el que antes lo termina: una sospecha puede ser falsa y el cliente nunca deja de
  intentarlo.
- **Cuándo sospechar.** Solo cuando el gateway **no contesta** (conexión rechazada, cortada o sin
  respuesta en el timeout). Un 503, 504 o 429 significa que el gateway está vivo y el problema
  está detrás: se reintenta en el siguiente sin marcarlo. El enfriamiento se duplica con cada
  fallo seguido y se reinicia con la primera respuesta.
- **Cuándo reintentar.** Ante 429, 503, 504 o un fallo de transporte, siempre con el **mismo**
  `request_id`, en el mismo gateway o en otro.
- **Qué resultado registrar.** Una escritura es **desconocida** si cualquiera de sus intentos pudo
  llegar al clúster (timeout, corte después de enviar, 503 o 504), aunque el último intento fuera
  una conexión rechazada. Solo es `error` si ningún intento pudo aplicarla.

**Por qué este diseño:** la deduplicación por `request_id` (D07) hace seguro reintentar en
cualquier gateway, y los gateways no tienen estado propio (D15): por eso el punto de entrada se
replica 5 veces y el failover vive en el cliente, sin un balanceador que sería otro componente
único. La sesión de `read_your_writes` (los tokens) la lleva el cliente, así que cambiar de
gateway no la rompe. Coste: un cliente que no use el SDK tiene que hacer esto por su cuenta.

**Fallo propio:** si la aplicación cae, solo se pierden sus peticiones en curso. Una escritura en
vuelo queda con resultado desconocido; la aplicación la resuelve reintentándola con el mismo
`request_id` cuando vuelva.

**Fallo de una dependencia:** un gateway caído cuesta, como mucho, el timeout de un intento; luego
el cliente lo aparta y usa otro. Con los 5 gateways caídos agota sus reintentos y devuelve
`TransportError`.

**Evidencia:**
- `tests/unit/test_client_failover.py`: enfriamiento creciente, sospecha solo sin respuesta, mismo
  `request_id` en el reintento, historia con el gateway y los intentos fallidos, y resultado
  desconocido calculado sobre todos los intentos.
- `tests/unit/native/test_gateway_failover.py`: 5 gateways reales, 2 muertos con SIGKILL a mitad de
  carga sin duplicar ni perder escrituras; una respuesta perdida tras aplicarse se aplica una sola
  vez.

## 3.2 Gateway

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Ser la API HTTP del contrato: autenticar y autorizar, validar, limitar la carga, dirigir cada escritura al líder de su shard y repartir cada búsqueda entre los 8 shards con plazo, fusionando los resultados. |
| **Ubicación** | Un proceso por nodo, 5 en total (`uvicorn dvs.api.main_native:app`): montaje en [`native/gateway.py`](../../src/dvs/native/gateway.py), API en [`api/app.py`](../../src/dvs/api/app.py), coordinador en [`coordinator/`](../../src/dvs/coordinator/), transporte gRPC en [`native/transport.py`](../../src/dvs/native/transport.py) y seguimiento de líderes en [`native/leaders.py`](../../src/dvs/native/leaders.py). |
| **Entradas** | Peticiones HTTP de los clientes; las respuestas de `ShardNode` de los 5 storage; la configuración (A2) y su `DVS_NODE_ID`. |
| **Salidas** | Respuestas del contrato; `Write`, `Search`, `Get` y `Status` hacia los storage; logs JSON y métricas. |
| **Estado que posee** | Solo caché, volátil y no autoritativa: quién lidera cada shard (término incluido) y la sospecha local sobre réplicas que no responden. Nada que se pierda al reiniciar. |
| **Dependencias** | Los 5 storage (le basta, por shard, una réplica para leer y el líder para escribir); la configuración. |
| **Protocolo** | HTTP/JSON hacia fuera; gRPC (A3) hacia dentro, un canal por nodo con reconexión de 0,1 s a 1 s y keepalive HTTP/2 (ping cada 1 s: una conexión que una partición dejó muerta se cierra y se rehace en ~2 s). Los nombres de los nodos salen de `/etc/hosts`, con una IP fija por nodo (§2.4): un nodo reiniciado vuelve con la misma dirección y su nombre se resuelve aunque esté parado. Los canales vuelven a resolver el nombre como mucho cada 1 s (de RJ-09, cuando un nodo podía volver con otra IP), y un canal que llega a otro nodo se rehace sin cortar las llamadas que aún lleva (el viejo se cierra en segundo plano, con margen). Plazos: búsqueda `deadline_ms` (300 ms por defecto, de 50 a 5000); por intento `timeouts_ms.attempt` (120 ms); escritura `timeouts_ms.write` (2000 ms); sondeo de líderes `gateway.status_poll_ms` (500 ms); sospecha de una réplica `timeouts_ms.suspect_ttl` (2000 ms); el coordinador lee el seguimiento de líderes sin copia con caducidad (`timeouts_ms.map_cache_ttl` = 0). Valores calibrados en RJ-04 (§2.1). |

**Cómo toma decisiones:**
- **A quién escribe.** Al líder del shard según su caché. Si la réplica responde `not_leader` con
  una pista de un término mayor, actualiza la caché y reintenta (`gateway.leader_retry`, 1 vez).
  Sin líder conocido, prueba el nodo `s mod 5`. Si el plazo vence, devuelve 504: resultado
  desconocido (A4). Un líder que muere no deja pista: el gateway sigue recibiendo 503 de él hasta
  que el sondeo (cada 500 ms) le trae al nuevo, y desde ese momento escribe allí (RJ-04 quitó la
  copia del mapa que lo retrasaba hasta 2 s más).
- **A quién lee.** `eventual`, a cualquier réplica lista; `read_your_writes`, a una que haya
  aplicado el token, y si va atrasada redirige al líder sin esperar; `strong`, al líder, que
  confirma su liderazgo con una mayoría antes de leer.
- **Plazo y *hedge*.** Consulta los 8 shards **en paralelo**. Si un intento tarda más de
  `attempt`, lanza **un** intento más en otra réplica y gana la primera respuesta. Al vencer el
  plazo global cancela lo pendiente (la cancelación llega al servidor) y marca los shards que
  faltan con su motivo (`stale`, `unserved` o `unreachable`).
- **Fusión.** Une los top-k de cada shard por (`distance`, `id`), con el mismo desempate en todas
  partes ([`core/merge.py`](../../src/dvs/core/merge.py)).
- **Admisión.** Antes de trabajar: API key y permiso de la colección (401/403,
  [`api/auth.py`](../../src/dvs/api/auth.py)), límite por clave (`admission.rate_per_key`, 500/s,
  ráfaga 1000) y concurrencia acotada (64 búsquedas y 256 escrituras): lo que excede recibe 429.

**Por qué este diseño:** sin estado propio, cualquier gateway sirve cualquier petición y su
caída no pierde nada (D15); por eso hay 5 y no un coordinador único. Se reutiliza el
coordinador de la Fase 1 y solo cambia el transporte: el contrato y sus tests no cambian. La
caché de líderes puede estar desactualizada, y no pasa nada: la réplica que ya no lidera lo
dice y nombra al nuevo. Coste: tras un cambio de líder, la primera escritura paga un salto más.

**Fallo propio:** se reinicia vacío y reconstruye la caché con el primer sondeo de `Status`. Las
peticiones en curso se cortan: las escrituras quedan con resultado desconocido y el cliente las
reintenta en otro gateway (§3.1).

**Fallo de una dependencia:** una réplica lenta o caída se esquiva con el *hedge* y la sospecha
local (que solo reordena réplicas, nunca cambia roles). Un shard sin líder devuelve 503 en
escrituras durante la elección y sigue sirviendo `eventual` desde sus réplicas. Un shard sin
ninguna réplica a tiempo aparece en `missing_shards`, o 503 con `allow_partial: false`.
`/v1/health` responde 503 mientras algún shard no tenga una réplica lista. Una llamada de
`Status` fallida o cancelada (por ejemplo, al rehacer el canal de un nodo) deja a ese nodo como
desconocido hasta el siguiente sondeo, sin parar el sondeo: antes de RJ-09, esa cancelación lo
paraba y el gateway solo aprendía líderes por las pistas `not_leader`.

**Evidencia:**
- `tests/unit/native/transport/test_grpc_transport.py`: cada fila de A4 contra el clúster falso;
  un canal mal dirigido se retira sin cancelar las llamadas que lleva.
- `tests/unit/native/leaders/test_leaders.py`: término mayor, pistas sin término, lectura
  `strong` que sigue al líder nuevo, sondeo que sobrevive a una llamada cancelada.
- `experiments/results/f2/f2-rj09-three/`: tras 3 fallos y la vuelta de los nodos, los 5
  gateways aprenden el líder nuevo en 1,3 s (§5.5).
- `tests/unit/coordinator/`: *hedge*, redirección de `stale`, parciales marcados y plazos.
- `tests/unit/native/test_gateway.py`: el gateway nativo completo; la suite de contrato
  (`tests/contract/`) pasa sin cambios contra él.

## 3.3 Proceso de almacenamiento

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Alojar las réplicas de un nodo (una por shard) y conectarlas con el resto del sistema: atiende al gateway (escrituras, lecturas por nivel, estado), intercambia los mensajes de consenso con los otros 4 nodos, da el ritmo de los timeouts de Raft (*ticks*) y aplica la política de fallos del disco. |
| **Ubicación** | Un proceso por nodo, 5 en total: `python -m dvs.native.node` ([`node/__main__.py`](../../src/dvs/native/node/__main__.py), [`node/process.py`](../../src/dvs/native/node/process.py)). En el despliegue, comparte contenedor con el gateway de su nodo (A1, D19). |
| **Entradas** | Del gateway: `ShardNode.Write`, `Search`, `Get`, `Status`. De los otros nodos: `Raft.RequestVote` y `Raft.AppendEntries`. Del operador o de la campaña: `Admin.InjectDelay`, `DropPeers`, `ClearFaults` (solo con `fault_injection.enabled`). Al arrancar: la configuración (`DVS_CONFIG`, A2), su identidad (`DVS_NODE_ID`) y su directorio de datos. |
| **Salidas** | Las respuestas de A3/A4 a cada RPC. Hacia los pares: las peticiones de consenso de sus réplicas (`GrpcPeerBus`). Logs JSON con los eventos de A8. Códigos de salida: 0 (SIGTERM), 2 (configuración inválida o `node_id` desconocido), 3 (log corrupto), 70 (error de disco en marcha). |
| **Estado que posee** | Volátil: la `incarnation` (UUID nuevo en cada arranque), los ganchos de fallos activos y los canales gRPC. Durable, a través de sus réplicas: `<data_dir>/s{shard}/raft.log` y `hardstate.json` (A1), uno por shard. No es autoritativo sobre nada por sí mismo: cada réplica lo es solo de su copia, y lo confirmado lo decide el grupo Raft de cada shard. |
| **Dependencias** | Configuración estática (A2), disco local (A5, `FileLogStore`), red hacia los otros 4 nodos. |
| **Protocolo** | gRPC (A3), un canal reutilizado por par. Plazos: cada RPC de consenso, `raft.rpc_timeout_ms` (500 ms); cada llamada recibida trabaja dentro del plazo que trae el cliente menos un margen (10 %, como mucho 50 ms) para que la respuesta llegue antes de que venza (`server.budget`); una escritura respeta además el plazo del líder (`WriteRequest.timeout_ms`). Todos los mensajes llevan `version = 1`. Los canales llevan keepalive HTTP/2 (ping cada 1 s; el servidor lo admite): sin él, tras reparar una partición la conexión TCP abierta tardaba hasta 11 s en volver a transmitir (RJ-07). Cada llamada nombra su nodo destino (cabecera gRPC `dvs-to`): el nodo que no es ese destino la rechaza sin efecto y quien llama rehace el canal. Sin esto, cuando Docker dio a un contenedor reiniciado la IP vieja de otro nodo, el líder contó la respuesta de n1 como de n2 (§3.4). Desde la revisión de la fase, cada nodo tiene una IP fija y su nombre en `/etc/hosts` (§2.4): un nodo reiniciado conserva su dirección, dos nodos ya no pueden intercambiarlas y `dvs-to` queda como segunda defensa. Los canales siguen volviendo a resolver el nombre del par como mucho cada 1 s (con el valor de gRPC, 30 s, el líder tardó ~9 s en ver a nodos reiniciados con otra IP, RJ-09); con el DNS de Docker eso dejaba al canal sin dirección mientras el nodo estaba parado (§5.4), lo que ya no pasa con `/etc/hosts`. |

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
  2,5 s las 8 estaban listas (R-16). Mientras tanto responde `unserved` a las lecturas.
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
| **Protocolo** | Raft (Figura 2 del artículo) con pre-voto, *check quorum*, ReadIndex y retroceso rápido, sobre los mensajes de A3. Latido cada 100 ms; elección con timeout aleatorio en [1, 2) s; RPC con plazo de 500 ms; hasta 256 entradas por `AppendEntries` y 1000 propuestas sin comprometer por grupo. Un voto o una copia solo cuentan si los da el nodo al que se pidieron: los mensajes van por nombre de nodo y el receptor comprueba que es él (§3.3); si no, un mismo nodo podría contar dos veces y romper la mayoría. |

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
  tener comprometida su no-op. Mientras haya rondas pendientes, cada latido lleva la más reciente:
  si se pierde una respuesta, la del latido siguiente la sustituye (una respuesta a una ronda
  confirma todas las anteriores). Si no se reúne la mayoría antes del plazo de la lectura, no hay
  respuesta: el `get` da 503 y la búsqueda marca el shard como `unserved`, nunca datos atrasados
  (`test_read_index.py::test_a_lost_reply_of_a_read_round_is_made_up_by_the_next_heartbeat`).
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
- Tests del núcleo (`tests/unit/native/raft/`): tests guionizados de cada regla; 8 escenarios en red simulada; fuzz con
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
  líder que oye y queda lista cuando lo ha aplicado **y** ha aplicado alguna entrada del término de
  ese líder; un líder, al aplicar su no-op. La segunda condición hace falta porque un líder solo sabe
  hasta dónde llega lo confirmado cuando compromete una entrada de su término: uno que también
  acaba de arrancar anuncia un 0. Una vez lista, solo un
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
  el clúster de 5 contenedores da hasta ~27 búsquedas/s sin parciales y ~34 con alguno (RJ-04);
  el objetivo declarado es 25 búsquedas/s con p99 ≤ 200 ms (§1.6). Por encima, el contrato
  degrada como promete: parciales marcados dentro del plazo, sin elecciones ni escrituras
  perdidas. Las escrituras de una réplica esperan detrás de sus búsquedas (y al revés).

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
  aislado, réplica aislada que sigue en `eventual`, "lista" tras reiniciar una réplica, las 5 a la vez
  (`test_when_every_replica_restarts_none_is_ready_with_an_empty_state`) y dos con el líder viejo
  reelegido (`test_two_restarted_replicas_wait_even_if_the_old_leader_wins_again`).
- `test_replica_runtime.py`: lecturas concurrentes con escrituras sin mezclas, búsqueda lenta que no
  frena el nodo, lecturas abandonadas que no se calculan, cada fila de A4.
- `make test-native` y `make perf-native` (cifras de arriba).

## 3.6 Almacenamiento persistente

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Guardar el estado de Raft de cada réplica de forma que nada devuelto como guardado se pierda en un crash: el log de entradas y el estado duro (término y voto). No hay snapshot local: el log no se compacta (§6). |
| **Ubicación** | Dentro del proceso storage, una instancia por réplica: `FileLogStore` ([`persistence/file_store.py`](../../src/dvs/native/persistence/file_store.py)), que cumple la interfaz `RaftLogStore` (A5). En disco, `<data_dir>/s{shard}/`. |
| **Entradas** | Del hilo de disco de la réplica: `append`, `truncate_from`, `save_hard_state` y, al arrancar, `load`. |
| **Salidas** | El estado recuperado al arrancar (estado duro y entradas) o `CorruptLogError`. |
| **Estado que posee** | Durable: `raft.log` (registros `[longitud u32 · CRC32 u32 · índice u64 · término u64 · comando]`, little-endian) y `hardstate.json`. Es autoritativo sobre la copia de **su** réplica; lo confirmado lo decide el grupo (§3.4). |
| **Dependencias** | El sistema de archivos local y su `fsync`. |
| **Protocolo** | Llamadas síncronas que vuelven solo cuando lo escrito es durable: **un `fsync` por llamada**, no por entrada (`storage.fsync`, activado). `hardstate.json` se reemplaza de forma atómica: archivo temporal, `fsync`, `rename` y `fsync` del directorio. |

**Cómo toma decisiones:**
- **Al arrancar**, lee el log registro a registro y comprueba cada CRC. Si el final está roto y
  después no hay ningún registro válido, es una **cola rota** de una escritura que no terminó:
  la corta en disco y sigue (nunca se devolvió como guardada). Si después del registro dañado
  hay registros válidos, es **corrupción**: lanza `CorruptLogError` y la réplica no arranca
  (salida 3 del proceso).

**Por qué este diseño:** Raft solo es seguro si un voto o una entrada aceptada sobreviven a un
crash, así que la réplica no responde hasta que vuelve el `fsync` (§3.3). Un `fsync` por llamada
deja que la réplica agrupe en una llamada todo lo acumulado (*group commit*). Medido en un
contenedor sobre un volumen con nombre, como `/data`: un `append` de 1 entrada con `fsync` tarda
0,41 ms de mediana, y uno de 64 entradas, 0,61 ms; sin `fsync`, todo queda por debajo de 0,2 ms
([`experiments/results/f2/j06-fsync/`](../../experiments/results/f2/j06-fsync/)). Casi todo el
coste es el `fsync`, y meter muchas entradas en uno cuesta casi lo mismo que una: el *group
commit* natural basta. El log no se compacta y no hay snapshot local (A5; §6): unas 12 500
entradas por shard caben en disco y en memoria, un nodo con 132 000 entradas está listo en 2,5 s,
y uno atrasado se pone al día con `AppendEntries` normales, sin transferir snapshots.

**Fallo propio:**
- **Crash del proceso o del contenedor** a mitad de una escritura: queda una cola rota que se
  corta al arrancar, sin perder nada devuelto como guardado. Esa regla supone fallos de proceso
  o de contenedor: tras un corte de luz, un disco que reordene escrituras podría dejar un daño
  con registros válidos detrás. Entonces se trata como corrupción y la réplica no arranca, pero
  no pierde nada confirmado.
- **Log corrupto:** la réplica queda caída a propósito. Arrancarla con el disco vacío **no es
  seguro**: votaría sin recordar lo que aceptó y podría ayudar a elegir un líder al que le falta
  una escritura confirmada. Perder o corromper el disco queda fuera del modelo crash-recovery
  (§1.5); esa réplica cuenta como un fallo.
- **Error de escritura en marcha** (incluido el `fsync`): el proceso termina como si cayera
  (salida 70), porque ya no puede garantizar lo que responde.

**Fallo de una dependencia:** un disco lento alarga cada `Ready`; lo que llega mientras tanto se
agrupa en el siguiente `fsync`.

**Evidencia:**
- `tests/unit/native/persistence/test_file_store.py`: el contrato de A5, un corte en cada byte de
  la última entrada, `kill -9` de un subproceso en mitad de escrituras, un espía que comprueba cada
  `fsync`, corrupción en cada campo y una comparación con un modelo en memoria (Hypothesis).
- `python -m experiments.fsync_cost` (`tests/unit/test_fsync_cost.py`): el coste del `fsync` con
  el log real, en el anfitrión y en el contenedor.

## 3.7 Configuración de clúster

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Decir a cada proceso cómo es el clúster: qué nodos hay y en qué direcciones, cuántos shards, los parámetros de Raft, del disco y del gateway, los plazos y límites, las colecciones y las API keys. Es el **directorio** del sistema. |
| **Ubicación** | Un fichero YAML, el mismo en los 5 nodos (`deploy/native/config.native.yaml`, A2), cargado y validado por [`config.py`](../../src/dvs/config.py). No hay ningún proceso de configuración. |
| **Entradas** | El fichero (`DVS_CONFIG`); la identidad del proceso (`DVS_NODE_ID`); opcionalmente `DVS_DATA_DIR`, que sustituye a `storage.data_dir`. |
| **Salidas** | Una configuración validada, o un error y el proceso no arranca (el storage sale con código 2). |
| **Estado que posee** | Ninguno en ejecución: se lee al arrancar. |
| **Dependencias** | Ninguna. |
| **Protocolo** | Se distribuye con el despliegue (el Compose monta el fichero en cada contenedor, solo lectura). |

**Cómo toma decisiones:** valida al cargar y rechaza lo incoherente antes de que haga daño:
- el factor de replicación tiene que ser igual al número de nodos (`replication_factor = 5`), y
  el quórum de escritura, la mayoría (`write_quorum: null`): otro valor se rechaza;
- los `node_id` (`[a-z0-9_-]{1,64}`) y las direcciones `host:puerto` tienen que ser válidos y
  únicos, y `DVS_NODE_ID` tiene que ser uno de ellos;
- los tiempos de Raft se comprueban en *ticks* redondeados, igual que los cuenta el núcleo: el
  latido tiene que ser menor que el timeout mínimo de elección, y este menor que el máximo;
- las API keys se guardan como `sha256`, nunca en claro.

**Por qué este diseño:** con 5 nodos fijos, todos pueden conocer el mapa completo desde el
arranque, y descubrirlo en ejecución (registro, *gossip*) añadiría otra fuente de verdad que
también puede fallar (D11). La identidad lógica de un nodo (`node_id`) es estable; cada arranque
de un proceso tiene una `incarnation` nueva, así que los logs y `Status` distinguen un proceso
reiniciado del anterior. Coste: cambiar los nodos o los shards exige parar y redistribuir el
fichero; el contrato no pide hacerlo en caliente.

**Fallo propio:** no hay proceso que pueda caer. Un fichero inválido o un `node_id` que no está en
él impiden arrancar a ese proceso, de forma visible (salida 2), en lugar de dejarlo funcionando con
una visión distinta del clúster.

**Fallo de una dependencia:** no aplica.

**Evidencia:**
- `tests/unit/test_config.py` y `tests/unit/test_config_native.py`: cada regla de validación,
  incluidas las de los *ticks* y `DVS_DATA_DIR`.
- `tests/unit/native/node/test_node_main.py`: `node_id` desconocido → salida 2.

## 3.8 Supervisor del nodo

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Mantener en marcha los dos procesos de su nodo: arranca el storage y el gateway, relanza al que muere y guarda sus PID. No participa en ninguna petición ni en el consenso. |
| **Ubicación** | El proceso principal de cada contenedor, 5 en total: `python deploy/native/supervisor.py` ([`supervisor.py`](../../deploy/native/supervisor.py)). |
| **Entradas** | Variables de entorno (`DVS_NODE_ID`, `DVS_STORAGE_IMPL`, `DVS_GATEWAY_PORT`, `DVS_PID_DIR`), los códigos de salida de sus procesos y SIGTERM (`docker stop`). |
| **Salidas** | Los dos procesos; `/run/dvs/{storage,gateway}.pid`; logs JSON (`process.started`, `process.restart`, `process.given_up`). |
| **Estado que posee** | Solo volátil: cuánto esperará antes del próximo relanzamiento de cada proceso. |
| **Dependencias** | Ninguna remota: no habla con otros nodos. |
| **Protocolo** | Señales y códigos de salida del sistema operativo. |

**Cómo toma decisiones:**
- **Relanzar.** Un proceso que termina se relanza tras una pausa de 0,5 s, que se duplica con cada caída
  seguida hasta 5 s y vuelve a 0,5 s si el proceso aguantó 10 s: un proceso que cae al arrancar no
  consume la CPU del nodo.
- **No relanzar.** Un storage que sale con 2 (configuración inválida) o 3 (log corrupto) se queda
  parado: reintentarlo no lo arregla, y volver con el disco vacío no es seguro (§3.6). El gateway sigue,
  y el contenedor aparece como no sano.
- **Parar.** Con SIGTERM deja de relanzar, avisa a los dos con SIGTERM y, si no terminan en 10 s, los mata.

**Por qué este diseño:** un nodo del sistema es un contenedor con dos procesos, y Docker solo vigila el
principal. Sin supervisor, la caída del gateway dejaría el nodo a medias, o habría que tirar los dos. Es lo
que hacía Ray con `max_restarts`, con una diferencia: el proceso vuelve con su disco y se pone al día, no
vacío (§2.2). Es código propio y corto, para no añadir una dependencia por un bucle.

**Fallo propio:** si muere, el contenedor se para con sus dos procesos: es la caída de ese nodo, que el
diseño ya cubre (§5.1), y Docker lo vuelve a arrancar (`restart: unless-stopped`).

**Fallo de una dependencia:** no tiene dependencias remotas. Si un proceso no arranca nunca, lo sigue
intentando cada 5 s y el healthcheck del nodo lo delata.

**Evidencia:**
- `tests/unit/native/test_native_deploy.py`: pausas crecientes y su reinicio, un proceso matado que
  vuelve con otro PID, códigos que no se reintentan y parada de los dos procesos.
- En el Compose, un storage con `kill -9` vuelve a estar en marcha 1,1 s después (RJ-06,
  `experiments/results/f2/rj05-07-summary/`).

## 3.9 Herramientas de verificación

No forman parte del sistema en marcha, pero producen la evidencia de las secciones 1 y 5.

| Herramienta | Qué hace | Qué comprueba | Dónde |
|---|---|---|---|
| **Inyector de fallos** | Provoca fallos reproducibles sobre los 5 nodos del Compose: `node-kill`, `node-pause`, `proc-kill` (por pidfile), `proc-pause` (`SIGSTOP` y `SIGCONT` por pidfile: un proceso congelado, ni muerto ni respondiendo), `netem` (todo lo que sale del nodo, o con `scope=cluster` solo lo que va al resto del clúster), `partition` (iptables `DROP` en los dos sentidos) y `native-delay` (`Admin.InjectDelay`); objetivos por rol (`leader:s0`); dos fallos a la vez; más de 2 componentes caídos solo con `--beyond-tolerance`. Anota cada paso en `faults.jsonl` y espera a que el clúster vuelva a estar sano. | Que el sistema mantiene sus garantías ante cada clase de fallo y de par (§5.2). | [`experiments/faults_native.py`](../../experiments/faults_native.py) |
| **Checker de historias** | Lee las historias de todos los clientes y empareja cada lectura con la escritura que vio por su `seq`. Las escrituras con resultado desconocido se tratan como "pudo aplicarse". | G1 (escrituras perdidas), G2 (reaplicaciones), G3 (mezclas, con el checker de E3), G4 (dos escrituras en la misma posición), G5–G7 (lecturas atrasadas, resurrecciones y versiones que nadie escribió). | [`experiments/history_checker.py`](../../experiments/history_checker.py) |
| **Harness** | Ejecuta un escenario completo: dataset, carga con el SDK sobre los 5 gateways, fallos a mitad, lectura `strong` final de cada id escrito, checker, y `report.md` con el failover por shard (una sonda de escritura por shard; opcionalmente, otra de lecturas en los tres niveles durante el fallo), el tiempo hasta que los nodos recuperados están listos y las elecciones de los logs. | La liveness medida (§1.6) y la safety de cada ejecución. | [`experiments/runner_native.py`](../../experiments/runner_native.py), [`experiments/campaign_f2.sh`](../../experiments/campaign_f2.sh) |

Supuesto del checker: compara los tiempos de clientes distintos, así que todos tienen que correr
en la misma máquina (un único reloj monotónico). Las tres tienen pruebas propias:
`tests/unit/test_faults_native.py`, `tests/unit/test_history_checker.py` y
`tests/unit/test_runner_native.py`.
