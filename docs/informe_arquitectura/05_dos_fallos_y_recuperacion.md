# 5. Dos fallos y recuperación

Esta sección justifica por qué el diseño cubre **cualquier par** de componentes caídos, agrupando
los pares que se comportan igual (§5.1–5.2), sigue la petición de la sección 4 durante el fallo de
un par representativo y su recuperación (§5.3), dice cómo se comprueba (§5.4) y qué pasa más allá
de dos fallos (§5.5). El fallo de un nodo es el de **todos** los procesos que aloja.

## 5.1 Argumento general

**Qué componentes pueden fallar.** Hay 5 nodos y cada uno aloja dos procesos (A1, D19):
- un **proceso de almacenamiento**, con una réplica de cada uno de los S = 8 shards (§3.3);
- un **gateway** sin estado, que solo guarda en caché quién lidera cada shard (§3.2).

Son 10 procesos en 5 nodos, y el fallo de un nodo es el de sus dos procesos. Cada contenedor
tiene además un supervisor (`deploy/native/supervisor.py`) que lanza los dos y relanza el que
muere; si muere el propio supervisor, el contenedor se para, que es el fallo de ese nodo: no es un
punto único de fallo nuevo. Fuera del runtime
quedan el cliente y la configuración, que es un fichero estático idéntico en cada nodo (D11):
no hay ningún servicio de configuración, coordinador, registro ni broker que pueda caer.

**Por qué cualquier par está cubierto.** Cualquier combinación de dos fallos (dos procesos, dos
nodos, o un proceso y un nodo distinto) elimina como mucho:
- **2 procesos de almacenamiento.** Como cada nodo aloja una réplica de **cada** shard, cada
  grupo Raft pierde como mucho 2 de sus 5 miembros y conserva 3, que son mayoría
  (⌊5/2⌋ + 1 = 3). Con mayoría, el grupo sigue confirmando escrituras y, si el caído era su
  líder, elige otro (§3.4). Nada confirmado se pierde: cada escritura confirmada está persistida
  en 3 réplicas y, con 2 caídas, al menos una de ellas sobrevive y entra en cualquier mayoría
  futura (propiedad *Leader Completeness* de Raft, comprobada por `tests/unit/native/raft/invariants.py`).
- **2 gateways.** Quedan 3, todos equivalentes porque no tienen estado propio: el cliente de
  referencia cambia a otro con el mismo `request_id` (D15), y la deduplicación hace el
  reintento seguro (D07).

Por eso no existe ningún componente cuyo fallo junto con otro cualquiera deje al sistema sin
mayoría en algún shard o sin punto de entrada. El requisito fija el número 5: con 3 réplicas
por shard (la guía de las conferencias), dos caídas dejarían 1 de 3 y el shard dejaría de
aceptar escrituras (D05, §6).

**Qué se recupera solo.** Un proceso o un nodo que vuelve carga su log del disco, se pone al día
con los `AppendEntries` normales del líder (el log no se compacta, así que no hace falta
transferir snapshots) y no sirve lecturas hasta estar **listo** (§3.5). Medido: 2,5 s con
132 000 entradas (R-16).

**Supuestos del argumento** (§1.5): fallos de parada con recuperación y disco estable (un disco
perdido o corrupto deja esa réplica caída y cuenta como fallo); red no bizantina; los
contenedores de una misma máquina simulan dominios de fallo. Una partición que aísla a 2 nodos
equivale, para la mayoría, a dos nodos caídos, y la minoría no confirma nada (§3.4).

## 5.2 Clases de pares

La tabla agrupa los pares por lo que de verdad cambia el comportamiento: cuántas réplicas pierde
cada shard, si entre ellas está su líder, y cuántos gateways quedan. En las columnas, "líder"
significa líder de **algún** shard: con S = 8 shards repartidos, casi cualquier nodo lidera
alguno.

| Clase | Ejemplos | Efecto inmediato | Qué lo cubre | Ventana de indisponibilidad | Qué observa el cliente |
|---|---|---|---|---|---|
| **A. 2 gateways** | `kill -9` de los gateways de n1 y n4 | Peticiones en curso contra esos gateways cortadas o sin respuesta | Los otros 3 gateways; failover del cliente con el mismo `request_id` (D15); dedup (D07) | Lo que tarde el cliente en detectar el fallo: inmediato si la conexión se rechaza, el plazo de la petición si cuelga | Un reintento transparente. Una escritura cortada tras enviarse tiene resultado **desconocido** hasta el reintento, que devuelve el mismo token |
| **B. Gateway + proceso de almacenamiento** (de nodos distintos) | gateway de n2 + storage de n5 | La clase A con un gateway, más la clase C o D con una réplica por shard | Lo de A y lo de C/D, que son independientes | El máximo de las dos | Lo de A y lo de C/D |
| **C. 2 procesos de almacenamiento, ningún líder entre ellos** | storage de n3 y n4 cuando no lideran nada | Cada shard pierde 2 seguidores; quedan 3 réplicas con su líder | Mayoría intacta; el gateway prueba otra réplica en las lecturas (*hedge* tras 120 ms, sospecha local de 2 s, D09) | Ninguna para escrituras. En lecturas, solo latencia: el intento que cae en una réplica muerta falla rápido o vence a los 120 ms y se repite en otra | Búsquedas con cobertura completa, alguna más lenta; escrituras normales |
| **D. 2 procesos de almacenamiento, alguno líder** (el caso habitual) | storage de n1 (líder de s0, s5) + storage de n2 | Los shards que lideraban se quedan sin líder; los demás, como en C | Elección Raft en cada shard afectado, en paralelo e independiente, entre sus 3 réplicas vivas (§3.4); el gateway aprende el líder nuevo por las pistas `not_leader` y el sondeo de `Status` | Escrituras de esos shards: 503 reintentable hasta el líder nuevo (C1). Medido en local: **1,1–1,5 s** tras un `kill -9` (R-15); techo declarado `T_FAILOVER` ≤ 10 s. Búsquedas `eventual`/RYW: como en C | Algunas escrituras con 503 que el cliente reintenta con el mismo `request_id` (una que ya estaba en el líder cuando murió puede haberse aplicado: resultado desconocido, contrato v1.2; el reintento devuelve el mismo token); 504 solo si el líder sigue vivo pero no consigue la mayoría a tiempo (partición, pausa); ninguna escritura confirmada perdida; lecturas `strong` de esos shards como parciales marcados durante la ventana (`unreachable` si iban al líder caído, `unserved` si una réplica responde que no hay líder) |
| **E. 2 nodos completos** | `docker kill` de n1 y n2 | D (2 procesos de almacenamiento) + A (2 gateways) a la vez | Lo de A y lo de D | El máximo de las dos | Lo de A y lo de D |
| **F. Proceso + nodo distinto** | storage de n3 + nodo n5; o gateway de n3 + nodo n5 | Storage + nodo: 2 réplicas por shard y 1 gateway (D + A). Gateway + nodo: 1 réplica por shard y 2 gateways (C/D + A) | Lo de sus componentes | El máximo de sus componentes | Lo de sus componentes |
| **P. Partición 2\|3** (extensión: campaña F5/F7) | n1, n2 \| n3, n4, n5 | Para la mayoría, como E. La minoría sigue viva pero aislada | Solo la mayoría confirma; el líder aislado renuncia solo (`check_quorum`); al reparar, sus entradas sin confirmar se truncan y el pre-voto evita elecciones innecesarias | Como D en los shards cuyo líder quedó en la minoría | Escrituras como en D. Un cliente conectado a un gateway de la minoría lee `eventual` atrasado con su posición (C4-2) y no puede escribir; con el failover del cliente pasa a la mayoría |
| **Pausa de 2 nodos** (fallo gris; extensión: campaña F3) | `docker pause` de n1 y n4 | Para Raft, como E: los seguidores dejan de oír al líder congelado. Pero lo congelado no rechaza las conexiones: lo que se le envía espera | Elección Raft como en D; el líder congelado no confirma nada mientras duerme y, al despertar, ve un término mayor y se baja sin provocar elecciones | Mayor que en E: el cliente solo descarta un gateway o un líder congelado cuando vence su plazo (la sonda, 2,5 s; el gateway espera al líder hasta 2,5 s y responde 504) | Escrituras a ese líder: 504 (resultado desconocido) en vez de 503, y el reintento con el mismo `request_id` es seguro; una petición a un gateway congelado espera el plazo del cliente. Ninguna escritura confirmada perdida |

**Por qué cada agrupación es válida:**
- **Todos los nodos son iguales** (A1): cada uno aloja una réplica de cada shard y un gateway, y la
  colocación no depende de la identidad del nodo. Por eso basta con contar qué pierde cada
  shard, sin mirar qué nodos concretos caen.
- **Los shards son independientes**: cada grupo Raft decide solo sobre su shard. Un par de fallos
  le quita a **cualquier** grupo como mucho 2 réplicas, y lo único que cambia su comportamiento es
  si su líder estaba entre ellas (clase D) o no (clase C). Varios shards afectados a la vez se
  recuperan en paralelo, sin coordinarse.
- **Los gateways son intercambiables**: no tienen estado autoritativo (solo una caché de líderes que
  se reconstruye con el sondeo), así que perder 1 o 2 solo cambia cuántos quedan (al menos 3).
- **Un nodo es la suma de sus dos procesos**, y los efectos de la capa de almacenamiento y la de
  gateways no interactúan: una escritura necesita **un** gateway vivo **y** mayoría en su shard,
  y los dos se cumplen en todas las clases. Por eso B, E y F son combinaciones de A, C y D, y su
  ventana es el máximo de las de sus componentes.
- **El peor caso de reparto no cambia la clase.** Raft no reparte los liderazgos: un nodo puede
  liderar casi todos los shards (se ha visto liderar 5–7 de los 8). Si cae, todos esos shards
  pierden el líder a la vez y eligen otro en paralelo, cada uno en su grupo: la ventana es la del
  más lento, aunque afecte a casi todas las escrituras durante ese tiempo (con 6 shards sin líder
  a la vez, en `f2-rj14-two-nodes` y `f2-rj07-partition-a`, todos volvieron a aceptar escrituras
  en 1,3 s y 1,9 s).
- **Lo que distingue a D de C es solo el tiempo**: la ventana de elección. La seguridad (ninguna
  escritura confirmada perdida, sin dos líderes por término) es la misma en todas las clases
  porque no depende de cuál caiga, sino de que siempre quedan 3 de 5.

**Evidencia por clase.** Cada clase se ejecutó en el despliegue real (Compose de 5 nodos con el
nodo Raft), con carga de 8 clientes del SDK repartidos entre los 5 gateways, una sonda de
escritura por shard y el checker de historias al final (RJ-05 a RJ-07, con los tiempos
calibrados en RJ-04 y el código final de la fase; detalle y registro experimental en
`experiments/results/f2/rj05-07-summary/`, y la pausa en `experiments/results/f2/review-final/`).
En todas: **0 violaciones del checker, 0 escrituras confirmadas perdidas y todas las búsquedas de
la ventana del fallo con cobertura completa**, salvo 7 parciales marcados (0,35 % de las búsquedas)
en el primer medio segundo de cada partición; y una elección por cada shard que perdió su líder, con
una sola excepción (el voto dividido, más abajo). Esos 7 tienen cobertura 0 y llegan por cualquiera de los 5 gateways: el turno de réplicas
avanza a la vez en todos los shards (`src/dvs/coordinator/routing.py`, `read_order`), así que en
una búsqueda todos empiezan por el mismo nodo y el *hedge* va al siguiente; si esos dos son
justo los de la minoría y el gateway aún no sabe que no responden, los 8 shards agotan el plazo.
En cuanto el gateway sospecha de esas réplicas, deja de pasar (salieron 7 y 7 también en las tandas
anteriores). Repartir el turno entre shards no los quitaría: perdería las mismas lecturas, repartidas en
más búsquedas a las que les falta un shard o dos. Los quitaría un segundo *hedge*, que se valora en la
Fase 3 ([`../PLAN_FASE3.md`](../PLAN_FASE3.md), J3-08). La tanda que se cita se hizo con la
máquina anfitriona en calma; en una anterior, su firmware la congeló durante segundos y hubo que
repetir ocho ejecuciones (README del resumen).

| Clase | Par ejecutado | Shards que perdieron su líder | Escrituras de esos shards de nuevo aceptadas tras | Resto de shards |
|---|---|---|---|---|
| A | gateways de n2 y n4 | 0 | — | 0,16 s |
| B | storage del líder de s1 + gateway de otro nodo | 2 | 1,1 s | 0,14 s |
| C | storage de dos nodos que no lideraban nada | 0 | — | 0,14 s |
| D | storage del líder y de un seguidor de s0 | 4 | 1,4 s | 0,23 s |
| E | nodos n1 y n2; nodos del líder y de un seguidor de s0 | 5 y 5 | 2,7 s (voto dividido) y 1,4 s | ≤ 0,33 s |
| F | gateway de n1 + nodo n3; storage del líder de s1 + otro nodo | 2 y 3 | 1,7 y 1,5 s | ≤ 0,24 s |
| P | particiones 2\|3 de 15 s (dos) | 6 y 4 (aislados) | 1,9 y 1,9 s | — |
| Pausa | `docker pause` de los nodos del líder y de un seguidor de s0, 10 s | 6 | 7,8 s (líder nuevo a 0,9–1,2 s) | 2,6 s |

Los tiempos son los que ve un cliente: incluyen la elección (≈ 1 s) y lo que tarda el gateway en
aprender el líder nuevo (por la pista `not_leader` si el líder viejo sigue vivo; si no, por el
sondeo de `Status`, cada 0,5 s). Antes de la calibración (RJ-04) la clase E tardaba 3,5–3,7 s:
el gateway usaba además una copia del mapa de shards con caducidad de 2 s y seguía escribiendo al
líder muerto. Todos quedan muy por debajo del techo declarado (`T_FAILOVER` ≤ 10 s). En la partición,
además: la minoría no confirma nada, sus réplicas no inician elecciones (solo pre-votos), una
lectura `strong` por un gateway de la minoría da 503 (nunca datos atrasados), las `eventual` y
las búsquedas se siguen sirviendo, y al reparar las entradas sin confirmar se truncan en menos de
1 s sin ninguna elección.

**El voto dividido.** Los 2,7 s de la clase E son de un solo shard, s2. Con dos nodos caídos quedan 3 de 5,
así que ganar exige los tres votos. Dos de los supervivientes se presentaron en el mismo término con
milisegundos de diferencia, cada uno se votó a sí mismo y ninguno llegó a tres; ganó uno en la ronda
siguiente, un plazo de elección después. Es el caso que los plazos aleatorios hacen raro, no imposible:
pasó en 1 de los 66 shards que perdieron su líder en esta tanda. La seguridad no cambia, y los otros 4
shards sin líder de esa ejecución volvieron a escribir en 1,5 s o menos.

**La pausa** es la única fila donde la ventana crece, y no por Raft: las elecciones van igual de
rápido que con un `docker kill`. Lo que tarda es el cliente en descartar lo congelado: la sonda
espera 2,5 s cada vez que le toca un gateway congelado (por eso también el resto de shards ve 2,6
s), y el gateway espera hasta 2,5 s al líder congelado antes de responder 504 (hubo 4). Según cuántas
de esas esperas toquen seguidas, la primera escritura confirmada por el líder nuevo llega a 2,6 o a 5,1 s;
los 7,8 s de la tabla son de la primera que **empezó** después del fallo. Al despertar, los seis
líderes viejos se bajan por término mayor en ~0,1 s como mucho, sin ninguna elección después; checker
limpio.

**Recuperación.** Un nodo que vuelve tras 10 s caído tiene sus 8 réplicas listas 1,6–2,1 s después
de recuperarlo, en las cinco ejecuciones de la clase E (las dos de la tabla y tres más de la
revisión, `experiments/results/f2/review-final/`): cada líder vuelve a hablarle 0,7–1,1 s después
de que arranque su storage. Con 100 000 vectores (RJ-06), un nodo que estuvo caído 30 s lee su log
en 0,35 s y tiene sus 8 réplicas listas y al día en 2,4 s.

## 5.3 Par representativo: caen a la vez el nodo con el líder del shard s y otro nodo

Es la clase E de §5.2 con el peor reparto para la petición de la sección 4. El nodo que muere es
el que lidera el shard de `trace-0`, así que esa petición pierde a la vez su líder, una réplica más
y dos gateways. Se siguió **la misma petición de la sección 4** durante el fallo y la recuperación:
la misma colección, el mismo filtro `{lang: es, price ≤ 100}` y la misma pareja de operaciones,
sobre ids del shard s = 3:
- un `upsert`, que devuelve un token;
- en seguida, una búsqueda `read_your_writes` con ese token. Si el `upsert` falla, la búsqueda va
  con el último token confirmado: así se ve qué lee un cliente mientras no puede escribir.

Cada pareja empieza 0,25 s después de la anterior, con el SDK de referencia y los 5 gateways.

A la vez, una **sonda** escribe en el shard 3 cada 0,1 s, sin reintentos y por un gateway que no
cae. La sonda mide cuándo vuelve a aceptar escrituras el sistema, independientemente de cómo
cambie de gateway el cliente.

La ejecución es real: el Compose de 5 nodos con el nodo Raft y volúmenes nuevos, en Docker
Desktop (`experiments/rj09_pair_trace.sh`; evidencia en `experiments/results/f2/f2-rj09-pair/`).
`docker kill` de `n1` (líder de `s3`, término 1) y de `n5`; 15 s después, `docker start` de los dos.

Todos los instantes están en **un solo reloj**, el de los contenedores, y se cuentan desde la
primera muerte:
- **Muertes y arranques:** eventos `kill` (SIGKILL) y `start` del demonio de Docker, escuchados
  en directo.
- **Logs:** los JSON de los procesos.
- **Cliente:** corre en el anfitrión, y sus instantes se pasan al reloj de los contenedores con un
  desfase medido por el algoritmo de Cristian. Incertidumbre: ±0,16 s.

| Instante | Evento | Estado del sistema | Lo que ve el cliente |
|---|---|---|---|
| −0,15 s | Carga normal: la pareja de la sección 4 | `s3`: líder `n1`, término 1; 5 réplicas listas | `upsert` → 200 con token; búsqueda con `partial = false` y su propio vector primero |
| **0** (+8 ms) | SIGKILL de `n1` y de `n5` | Mueren sus dos procesos: 2 réplicas de cada shard (entre ellas el líder de `s3`) y 2 gateways. Los otros 3 seguidores de `s3` dejan de recibir latidos | — |
| 0,05 s | Primera escritura que falla | `s3` sin líder; los gateways vivos todavía apuntan a `n1` | El SDK prueba gateways: los de `n5` y `n1` cortan la conexión (`connection_lost`), el de `n2` responde **503** (no hay líder: reintentable). Agotados los reintentos, 503. Su búsqueda, con el último token, **responde completa** (cobertura 8/8): las lecturas no dependen del líder |
| 1,24 s | Pre-voto en `s3` | Un seguidor no oye al líder desde hace más que su plazo de elección (1-2 s, aleatorio). Pregunta antes si ganaría, sin subir el término (D05) | Las escrituras a `s3` siguen con 503; las búsquedas, completas |
| 1,26 s | Elección | Gana el pre-voto (los 3 nodos vivos, mayoría de 5, le dan la razón) y pasa a candidato en el término 2 | — |
| **1,31 s** | **`n2` líder de `s3`, término 2** | Tiene la mayoría (3 de 5) con su log al día. Ninguna escritura confirmada se pierde: estaba en el disco de 3 réplicas y al menos una sigue viva (§5.1) | — |
| 1,36-1,70 s | Los gateways vivos aprenden el líder nuevo | Por el sondeo de `Status`, cada 0,5 s (RJ-04); `n4` a 1,36 s, `n2` a 1,66 s, `n3` a 1,70 s | — |
| 1,73 s | Primera escritura comprometida en `s3` | `write.committed` de `n2`, término 2, posición 152 | — |
| **1,78 s** | La sonda vuelve a escribir | **Hueco de escrituras de 1,79 s** (17 respuestas 503, reintentables) | Un cliente pegado a un gateway vivo vuelve a escribir aquí |
| 5,46 s | El cliente con los 5 gateways vuelve a escribir | — | En esta ejecución, 3,7 s después que la sonda: el SDK volvió a probar los gateways muertos al acabar su enfriamiento, y en Windows cada conexión a un puerto cerrado tarda ~2 s en rechazarse (en Linux, al instante). Es un efecto del anfitrión, no del sistema |
| 16,7-17,5 s | `docker start` de `n1` y `n5` | El supervisor arranca storage y gateway de cada nodo | — |
| 18,4-19,5 s | Los procesos storage leen su log del disco | `n5`: 185 entradas en 50 ms; `n1`: 186 en 68 ms. Vuelven como **seguidores** del término 2: no votan por nadie con un log más corto, ni sirven lecturas antes de estar listos | — |
| **20,15 s** | Todas sus réplicas, listas | Se ponen al día con los `AppendEntries` normales del líder (el log no se compacta: no hay snapshots que transferir). RF efectivo = 5 otra vez | Nada visible: los 5 gateways vuelven a estar disponibles para el SDK |

**Resultado del checker** (las historias del SDK, de la sonda y de las lecturas `strong` finales):
- **0 violaciones**;
- 636 escrituras confirmadas y 20 de resultado desconocido (el SDK anota así, por prudencia, un
  503 o un corte después de enviar: el checker acepta que se aplicaran o no, nunca dos veces);
- 616 lecturas finales.

Ninguna escritura confirmada se perdió y ninguna se aplicó dos veces. Ninguna búsqueda devolvió
un resultado incompleto sin marcarlo.

**Qué sostiene cada fila:**
- la disponibilidad de las lecturas, que no esperan al líder (`eventual`/RYW a cualquier réplica
  lista, D08);
- Raft con pre-voto (D05);
- la persistencia antes de responder (D10);
- el sondeo de líderes en el gateway (D11);
- el reintento idempotente del SDK (D07, D15).

En Linux, la clase E con 8 clientes (RJ-05, §5.2) dio un failover visto por el cliente de
1,1–1,8 s en cuatro ejecuciones y de 2,7 s en la quinta, la del voto dividido. Es coherente con los
1,79 s de la sonda.

**Repetido en Linux** (el mismo guion, con el código final; evidencia en
`experiments/results/f2/f2-rj09-pair-linux/`): `docker kill` de `n5` (líder de `s3`) y de `n4`;
pre-voto a 1,01 s, líder nuevo (`n3`, término 2) a 1,02 s, hueco de escrituras de la sonda de
1,20 s, y el cliente con los 5 gateways vuelve a escribir a 1,34 s (un hueco de 1,46 s desde su
última escritura antes del fallo): los 5,46 s de la ejecución en Windows eran el rechazo lento de
las conexiones a los gateways muertos, no el sistema. Las réplicas de los nodos reiniciados están
todas listas 1,4–1,5 s después de su `docker start`. Checker: 0 violaciones (532 escrituras
confirmadas, 507 lecturas finales).

## 5.4 Cómo se comprueba

La propiedad prometida tiene tres partes, y cada una se mide:

| Qué se promete | Cómo se mide | Resultado |
|---|---|---|
| **Seguridad:** nada confirmado se pierde, nada se aplica dos veces, cada lectura ve tanto como pidió o lo declara | Checker de historias (J-15) sobre todas las historias del SDK, con una lectura `strong` final de cada id escrito. Comprueba escrituras perdidas, lecturas `strong` atrasadas, RYW, resurrecciones, versiones fantasma, reaplicaciones y dos escrituras en la misma posición | 0 violaciones en el par representativo, en las 12 ejecuciones de RJ-05 a RJ-07 (todas las clases de §5.2), en la pausa de dos nodos y en las tres de RJ-14, con lecturas de los tres niveles durante el fallo |
| **Escrituras disponibles tras una ventana acotada** (`T_FAILOVER` ≤ 10 s) | Sonda de escritura por un gateway vivo, sin reintentos; y el primer `write.committed` del shard en los logs | 1,79 s en el par representativo (Docker Desktop) y 1,20 s al repetirlo en Linux; 1,1–1,8 s en las clases de §5.2 (Linux), 2,7 s con un voto dividido; 2,6–7,8 s con dos nodos congelados (`docker pause`) |
| **Búsquedas con cobertura completa** durante el fallo | `coverage` y `missing_shards` de cada búsqueda de la ventana | 8/8 en el par representativo y en las clases A–F de §5.2; en las dos particiones, todas salvo 7 parciales marcados en el primer medio segundo del corte (§5.2) |
| **Recuperación automática** | Eventos `storage.started` (entradas leídas del disco), `raft.peer_recovered` y `replica.ready` de los nodos que vuelven | Clase E (cinco ejecuciones): cada líder vuelve a hablar al nodo 0,7–1,1 s después de que arranque su storage y sus réplicas están listas 1,6–2,1 s después de recuperarlo. Par representativo: 0,65 s (`n1`) y 1,38 s (`n5`) tras arrancar su storage en Docker Desktop; 1,4–1,5 s tras el `docker start` en Linux. Con 100 000 vectores, 2,4 s (RJ-06) |

**Qué lecturas juzgó el checker.** «0 violaciones» vale lo que valgan las lecturas que recibió. En RJ-05 a
RJ-07 son casi todas `strong` finales, con el clúster ya recuperado: prueban que nada confirmado se
perdió, no que las lecturas cumplan su nivel **durante** el fallo. Para eso está RJ-14
(`experiments/results/f2/rj14-reads/`): por cada shard, un lector pide el id que otro cliente está
escribiendo, en los tres niveles y sin reintentos, mientras cae el nodo líder, caen dos nodos o la red se
parte 2|3. Con el fallo activo se respondieron 1 024 lecturas `eventual`, 841 `read_your_writes` y 788
`strong`; de ellas, 663, 523 y 472 en shards que habían perdido su líder. **0 violaciones**, y toda versión
leída es la de una escritura confirmada.

La partición enseña la diferencia entre los niveles. Por los gateways de la minoría, pasado el primer
segundo, `eventual` respondió 179 veces, 175 con una versión atrasada (hasta 55 escrituras confirmadas por
detrás). Por los mismos gateways y sobre los mismos ids, `strong` dio 503 las 190 veces, 8 de ellas ante
un líder aislado que aún se creía líder, y `read_your_writes`, en cuanto hubo un token posterior al corte.

Un límite del diseño, visto en un shard de cada una de las tres ejecuciones: una escritura confirmada está en
el log de 3 réplicas, pero los seguidores no la aplican hasta el siguiente mensaje del líder. Si el líder
muere en ese hueco (decenas de ms), un `read_your_writes` con ese token da 503 (`stale`) hasta que hay líder
nuevo, igual que una lectura `strong`: tarda, pero no miente.

Además, `make test-native` repite en local, sin Docker, el `kill -9` de un líder con el checker
(`tests/integration/native/test_crash_recovery.py`) y la partición 2|3.

**Lo que destapó esta medición** (arreglado y vuelto a medir; tests en
`tests/unit/native/leaders/test_leaders.py` y `tests/unit/native/transport/test_grpc_transport.py`):
- **El sondeo de líderes de un gateway podía morir.** Cuando una llamada llega a un nodo
  equivocado (una IP reasignada por Docker, antes de las IP fijas), el transporte rehace el canal. Antes cerraba el viejo
  de golpe, y eso cancelaba las llamadas que aún corrían por él, entre ellas el `Status` del
  sondeo. El sondeo trataba esa cancelación como si fuera la suya y se paraba. A partir de ahí,
  ese gateway solo corregía líderes con las pistas `not_leader`. Lo observado: tras 3 fallos, un
  gateway siguió creyendo líder a un nodo muerto durante 10 s.
  - Arreglo: el canal viejo se cierra en segundo plano, dejando terminar lo que lleva (cada llamada
    tiene su plazo).
  - Arreglo: el sondeo solo se detiene si se cancela su propia tarea.
- **Un nodo que vuelve con otra IP tardaba en ser visto.** gRPC solo vuelve a consultar el DNS cada
  30 s por defecto, así que un canal antiguo seguía intentando la IP vieja: el líder tardó ~9 s en
  ver a dos nodos reiniciados. Arreglo: consultar como mucho cada 1 s. En la repetición, el líder
  recuperó cada enlace menos de 0,6 s después de que el nodo arrancara, aunque hubo un cruce de
  IP.
- **Ese arreglo tenía un efecto secundario** (lo encontró la revisión de la fase). Volver a
  resolver el nombre tras un fallo pregunta al DNS de Docker, que no resuelve un contenedor
  parado: gRPC se quedaba sin dirección y reintentaba la resolución con espera exponencial, y un
  nodo reiniciado tardaba hasta 6,2 s en verse (2 de 3 repeticiones del escenario de la clase E).
  Arreglo: cada nodo tiene una IP fija y los 5 nombres están en `/etc/hosts` de todos los
  contenedores (§2.4), así que el nombre se resuelve sin el DNS de Docker, también con el nodo
  parado, y un nodo reiniciado conserva su dirección (dos nodos ya no pueden intercambiarlas). En
  las cinco ejecuciones de la clase E con el código final, el enlace más lento vuelve a 0,7–1,1 s
  y las réplicas están listas a 1,6–2,1 s, frente a 6,2 s y 7,3 s antes
  (`experiments/results/f2/review-h2-reconnect/`, `experiments/results/f2/review-final/`; test en
  `tests/unit/native/test_native_deploy.py`).

Ninguno de los tres afectaba a la seguridad (el checker dio 0 violaciones también antes); sí a
cuánto tarda el sistema en volver a la normalidad.

**Lo que destapó la revisión previa a la entrega.** Un seguidor que arranca quedaba «listo» al aplicar el
índice confirmado del primer líder que oía. Pero un líder que también acaba de arrancar no sabe qué hay
confirmado hasta que compromete la no-op de su término, y mientras tanto anuncia un 0: el seguidor se daba por
al día con el estado vacío y servía búsquedas `eventual` incompletas sin marcarlas. Pasaba al reiniciar los
5 nodos a la vez, y podía pasar con dos fallos si el líder caído volvía a ganar la elección. Ninguna
medición anterior lo había provocado. Ahora la réplica espera además a haber aplicado una entrada del
término de ese líder (§3.5). Medido con tres reinicios de los 5 nodos bajo búsquedas: de 17 respuestas
incompletas sin marcar y 96 de 120 réplicas listas antes de tiempo, a **0 y 0**
(`experiments/results/f2/restart-all/`). No afectaba a las escrituras confirmadas, a `read_your_writes` ni a
`strong`, que comprueban su posición. Todo lo medido en Linux que cita esta sección es posterior al arreglo;
las trazas en Docker Desktop de §5.3 y §5.5 son anteriores, y por eso llevan al lado su repetición en Linux.

## 5.5 Más allá de lo garantizado: tres nodos a la vez

La garantía es para **dos** fallos. Con tres, cada shard se queda con 2 réplicas de 5, sin mayoría.
El diseño elige entonces la consistencia sobre la disponibilidad para las escrituras, y la
disponibilidad marcada para las lecturas (D05 para las escrituras, D09 para las lecturas). Se ejecutó el mismo experimento de §5.3 con
`--beyond-tolerance`: `docker kill` de `n1` (líder de `s3`), `n5` y `n4`, 15 s caídos
(`experiments/results/f2/f2-rj09-three/`).

| Instante | Lo que pasa |
|---|---|
| 0 | SIGKILL de los tres nodos: 3 réplicas de cada shard y 3 gateways |
| 0,2 s → 19,9 s | **Ninguna escritura se confirma:** ningún shard tiene mayoría, y la sonda (shard 3) recibe 196 respuestas 503. Nunca un éxito falso: sin mayoría no hay compromiso |
| 1,6 s en adelante | Los supervivientes de `s3` hacen pre-votos una y otra vez y **no ganan ninguno**: con 2 de 5 no hay mayoría, así que no suben el término. Sin el pre-voto, cada intento inflaría el término y molestaría al volver los demás (D05) |
| toda la ventana | **Las búsquedas siguen respondiendo** desde las réplicas vivas: 7 de 7 con cobertura 8/8 en esta ejecución, porque los supervivientes ya habían aplicado el último token del cliente. Si una réplica no lo tuviera, el shard aparecería en `missing_shards` como `stale`, con `partial = true`: nunca datos atrasados presentados como completos. Una lectura `strong` no tiene líder al que preguntar: no devuelve datos atrasados (un `get` da 503; una búsqueda marca el shard), como en la minoría de una partición (RJ-07) |
| 16,9-18,5 s | Vuelven los tres nodos; leen su log (193 entradas, 49-93 ms) |
| **19,71 s** | `n3` es líder de `s3` en el término 2 (el siguiente al de antes: los pre-votos no lo inflaron) |
| 19,91-19,99 s | Primera escritura comprometida; la sonda vuelve a escribir |
| 20,71 s | Todas las réplicas, listas |

Checker: **0 violaciones**, con 633 lecturas finales. Repetido en Linux
(`experiments/results/f2/f2-rj09-three-linux/`, caen `n5`, `n4` y `n3`): ninguna escritura
confirmada en 17,4 s (173 respuestas 503 de la sonda), 66 de 66 búsquedas completas mientras las
escrituras fallaban, líder nuevo de `s3` en el término 2 a 17,34 s (1,9 s después del primer
`docker start`) y 0 violaciones (507 lecturas finales).
Más allá de la garantía, el sistema deja de
aceptar escrituras, pero no corrompe nada ni pierde nada que hubiera confirmado. Las búsquedas
siguen sirviéndose y declaran lo que no pueden garantizar. En cuanto vuelve una mayoría, se
recupera solo.
