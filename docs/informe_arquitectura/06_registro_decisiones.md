# Registro de decisiones

Una tabla compacta que muestra que las abstracciones de Ray se retiraron **deliberadamente**, y
no que se sustituyó Ray por una colección aleatoria de tecnologías. Las 17 decisiones
arquitectónicas que enumera la metodología tienen su fila (§A.1); las que no necesitan un
mecanismo propio lo justifican en §A.2. Detalle de cada decisión en
[`../00_introduccion.md`](../00_introduccion.md) §5 (Dnn) y evidencia en las fichas (§3) y en §5.

## A.1 Tabla de decisiones

Las filas marcadas con ★ son las 17 decisiones de la metodología, en su orden.

| Requisito | Fase 1 (Ray) | Alternativas nativas | Diseño elegido | Razón / compromiso |
|---|---|---|---|---|
| ★ Comunicación | Llamadas a actores (`.remote()`) por el core worker de Ray | REST / gRPC / broker de mensajes | REST/JSON hacia el cliente; gRPC + protobuf entre procesos; sin broker (D14) | Contrato tipado, deadlines nativos y vectores en binario. Un broker sustituiría la replicación que el proyecto debe mostrar |
| ★ Identidad | Nombres de actor del GCS; PID | UUID / nombre estable / dirección | `node_id` estable (config), `incarnation` nueva por arranque, `replica_id = s{shard}/{node}`, `request_id` del cliente, `query_id` del gateway (D06, A1); cada llamada interna nombra su `node_id` destino y el receptor lo comprueba (A3) | Cada identificador tiene su regla de cambio: distingue un proceso reiniciado del viejo y un reintento de una escritura nueva. La dirección no identifica: una IP puede pasar a otro nodo al reiniciar contenedores |
| ★ Descubrimiento / bootstrap | GCS + actores con nombre; el gateway entra por Ray Client | Estático / registro con leases / gossip / DHT | Lista estática de nodos en un fichero idéntico en todos (D11, A2) | Con 5 nodos el lookup es de un salto; no hay un registro que pueda caer. Coste: añadir un nodo exige reconfigurar |
| ★ Membresía | Runtime de Ray (nodos y actores vivos) | Estática / cambio de membresía de Raft / gossip | Estática por configuración; lo único dinámico, quién lidera cada shard, lo decide Raft (D11) | Gossip sería una segunda fuente de verdad. Un nodo perdido para siempre deja su grupo con 4 réplicas hasta que vuelva |
| ★ Propiedad del estado | Actor primario de cada shard, elegido por el `Catalog` y fijo | Primario fijo / primario elegido / sin líder | El grupo Raft de cada shard es autoritativo; su líder del término ordena las escrituras; cada réplica es dueña exclusiva de su copia (D05, D12) | Ninguna réplica sola es autoritativa: lo confirmado es lo que tiene la mayoría |
| ★ Durabilidad | Ninguna (estado en memoria; `max_restarts` reinicia vacío) | Sin persistencia / WAL / WAL + snapshots + `InstallSnapshot` | Log de Raft en disco con `fsync` antes de responder; término y voto persistidos antes que las entradas; el log no se compacta (D10, A5) | "Confirmada" = persistida en 3 de 5. Coste: `fsync` en el camino crítico, amortizado agrupando un `Ready` por `fsync` |
| ★ Replicación | Primario → backups en memoria, W = 2 de 3 | Primario-backup con quórum / Raft por shard / sin líder (R + W > N) / plano de control + primario-backup | Raft por shard, RF = 5, mayoría 3 (D05) | Tolera cualquier par de fallos con un solo protocolo. Coste: 5 copias y un latido por grupo |
| ★ Consistencia | 3 niveles sobre primario/backups | Solo lineal / solo eventual / niveles elegibles | `eventual`, `read_your_writes` y `strong` (ReadIndex) por petición; sin snapshot global entre shards (D08) | Cada nivel dice qué historias puede ver el cliente; solo paga coordinación quien la pide |
| ★ Reintentos y duplicados | Ninguno automático (`max_restarts = 0`); reintentos del SDK | Idempotencia natural / dedup / no reintentar | `request_id` obligatorio y tabla de dedup dentro del estado replicado (D07) | Reintentar es seguro también tras un cambio de líder; una escritura que entra dos veces al log se aplica una vez. Contrato v1.2 (aclaración, sin cambio de API): un 503 en una escritura, como un 504, puede dejar el resultado desconocido si el líder murió con ella dentro; el remedio es el mismo reintento con el mismo `request_id` |
| ★ Detección de fallos | `RayActorError` y reinicio del actor | Heartbeats + leases / timeout de elección / detector externo | Timeout de elección aleatorio en cada grupo (1–2 s) con pre-voto; *check quorum* en el líder; en el gateway, sospecha local por timeouts que solo cambia el enrutamiento (D11, C3) | Un timeout es sospecha, no certeza: nunca borra estado y la seguridad no depende de acertar |
| ★ Partición | No aplicaba | Ambos lados escriben (y reconcilian) / solo la mayoría | Solo el lado con mayoría de cada shard confirma; la minoría sirve `eventual` sin límite de tiempo (C4-2) | Las escrituras priorizan consistencia; las lecturas, disponibilidad con su posición declarada |
| ★ Recuperación | Reinicio del actor **vacío**, marcado "no listo" | Reconstruir de otra réplica / snapshot / log local | Cargar el log local, ponerse al día con el líder por `AppendEntries` y no servir hasta estar "lista" (D10) | Medido: 2,5 s con 132 000 entradas. Un log corrupto deja la réplica caída: arrancar vacía no es seguro |
| ★ Reconciliación | No aplicaba (primario fijo) | Anti-entropía / read-repair / truncado por log | Comprobación de `prev_log_index/term` y truncado de las entradas no confirmadas del líder viejo (D05) | Log Matching lo garantiza; evidencia `raft.truncated` |
| ★ Scheduling / placement | Placement groups `STRICT_SPREAD` y recursos lógicos | Dinámico / estático | Estático: cada nodo aloja una réplica de cada shard (A1) | El problema no necesita mover trabajo; ver §A.2 |
| ★ Backpressure | `max_pending_calls`, `max_concurrency` | Colas sin límite / admisión acotada | Semáforos y límite de tasa en el gateway, cola acotada por réplica, propuestas sin confirmar acotadas, 429 inmediato; una lectura cuyo cliente ya se fue no se calcula (D13) | Fallar rápido evita la amplificación; el trabajo abandonado dejaba sin CPU a los latidos (R-16) |
| ★ Observabilidad | Dashboard y logs de Ray + logs propios | Logs / métricas / trazas / historias | Logs JSON con `node_id`, `incarnation`, `shard`, `term`, `seq`, `request_id`, `query_id`; `Status` por réplica; métricas p50/p95/p99; historias del cliente y su checker (J-15) (D17, A7, A8) | Evidencia legible por máquina que reconstruye el orden sin fiarse de las horas |
| ★ Seguridad | Ninguna (Ray sin token en el Compose) | mTLS / API key / sin control | API key por cliente con permisos por colección, límites de entrada, rate limit; red interna confiable (D16) | Declarado: sin nodos bizantinos ni atacante dentro del host |
| Failover del líder | El shard quedaba sin primario para siempre | Reinicio / elección / reroute | Elección Raft + reroute del gateway por pistas `not_leader` y sondeo; ventana acotada `T_FAILOVER` ≤ 10 s con 503 reintentable (C1) | Cero interrupción no es alcanzable con un líder por shard. Medido: 1,1–1,5 s en local; 1,1–1,8 s en el Compose con dos fallos a la vez (RJ-05, tiempos calibrados en RJ-04, código final), y 2,7 s en un shard con voto dividido; con dos nodos congelados, 2,6–7,8 s, por los plazos con que el cliente los descarta |
| Ordenación de escrituras | `seq` del primario (Ray no ordena las llamadas) | Relojes / vectores de versión / secuencia del líder | Índice del log por shard = `seq` del token (D06) | Un escritor por shard: orden total sin relojes |
| Lecturas `strong` | Solo el primario | Lease de líder / ReadIndex / pasar por el log | ReadIndex tras la no-op del término | No depende de relojes, a diferencia de un lease |
| Error de disco | No aplicaba | Seguir vivo rechazando / detener el proceso | Detener el proceso (salida 70): es un crash más (C4-1) | Tras un `fsync` fallido no se sabe qué hay en disco; seguir es el error "fsyncgate" |
| Compactación del log | No aplicaba | Snapshots + `InstallSnapshot` / snapshot local solo para arrancar / sin compactar | Sin compactar y sin snapshot local (A5; J-07 descartada) | A esta escala el log cabe en disco y memoria (≈ 640 MB por nodo con 130 000 escrituras, R-16), y reaplicarlo es rápido: un nodo con 132 000 entradas está listo en 2,5 s. Un snapshot solo acortaría ese arranque, a cambio de un segundo formato durable y más riesgo en la recuperación. Coste: memoria y arranque crecen con la historia |
| Concurrencia en la réplica | Actor async + `seq` | Locks / copy-on-write / un hilo por réplica | Un hilo de máquina de estados por réplica; el bucle asyncio solo para E/S (D12) | Lecturas coherentes sin locks. Coste medido: las búsquedas de un nodo comparten el GIL (con 100 000 vectores, ~27 búsquedas/s sin parciales en el Compose; objetivo declarado 25/s, §1.6) |
| Degradación de las búsquedas | `asyncio.wait_for` + `ray.cancel` | Esperar / fallar / parcial | Plazo global + timeout por intento + un *hedge* + parcial marcado (D09) | Por encima de la capacidad, las respuestas siguen dentro del plazo y marcadas |
| Colecciones | Actor `Catalog` cargado de la config | Config estática / catálogo replicado | Config estática (C3) | Sin un grupo de consenso de metadatos; la API ya admite añadirlo |
| Lenguaje | Python | Python / Go | Python 3.12 (D18) | Reutilización del núcleo, el SDK y los tests de la Fase 1, y comparación Ray/nativo con el lenguaje constante; las bibliotecas solo dan transporte y cálculo. Coste: el GIL limita las búsquedas de un nodo |

**Por qué Python y no Go**, la opción normal según la metodología. Los mecanismos distribuidos
son todos nuestros y están a la vista: el consenso (`src/dvs/native/raft/`), la réplica, la
persistencia, el seguimiento de líderes, el failover del cliente. Las bibliotecas solo dan
transporte y formato: `grpcio` mueve mensajes con un plazo, `asyncio` reparte el tiempo de un
proceso y NumPy calcula distancias; ninguna replica, elige ni decide nada distribuido. Quedarse en
Python permitió reutilizar el núcleo del shard, el SDK y los tests de la Fase 1, y comparar Ray
con la versión nativa con el lenguaje fijo. El coste es medido: el índice exacto de un nodo
calcula sus búsquedas en serie por el GIL, y el clúster da unas 27 búsquedas/s sin parciales con
100 000 vectores (§1.6, RJ-04); Go habría usado todos los núcleos. No se usa Faiss: el índice es
NumPy, con distancias calculadas siempre en el mismo orden para que sean idénticas bit a bit en
todas las réplicas (G9).

## A.2 Mecanismos que no se implementan, y por qué

| Mecanismo | Por qué no hace falta aquí |
|---|---|
| Scheduler dinámico, autoscaling, object store | No hay trabajos que mover: cada búsqueda va a todos los shards y cada escritura a su líder. Los resultados viajan en la respuesta de la RPC |
| Gossip / SWIM, DHT (Chord, Kademlia) | Con 5 nodos todos conocen el mapa completo y el lookup es de un salto; gossip sería una segunda fuente de verdad junto a Raft |
| Cambio de membresía de Raft y transferencia de liderazgo | La membresía es fija (D11). Declarado: un nodo perdido para siempre deja su grupo con 4 réplicas; los líderes pueden concentrarse en un nodo (observado y medido, R-16) |
| `InstallSnapshot` | El log no se compacta (A5): un nodo atrasado se pone al día con `AppendEntries` |
| Snapshot local para arrancar antes (J-07) | El arranque ya tarda 2,5 s con 132 000 entradas; no mejora ninguna garantía ni ahorra memoria |
| 2PC / sagas | Ninguna operación toca más de un shard (D01) |
| Relojes vectoriales, CRDT | Un único escritor por shard; la minoría no acepta escrituras desconectadas |
| Leases de líder, sincronización de relojes | La corrección no depende de relojes: `strong` usa ReadIndex y el orden lo dan término e índice |
| Snapshot global entre shards | Costaría coordinar los shards en cada búsqueda; se declara como no garantía (G10) |
| Reparar una réplica con el disco perdido | Una réplica vacía vota y podría elegir a un líder sin una escritura confirmada: queda fuera del modelo (§1.4) |
