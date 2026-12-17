# 5. Dos fallos y recuperación

> 🚧 **En redacción:** §5.1–5.2 completas (R-18); §5.3–5.5, con la evidencia de RJ-05 y RJ-06
> (RJ-09). **Qué pide la metodología:**
> - Justificar por qué el diseño cubre **cualquier par** de componentes. Se pueden agrupar
>   pares que se comportan igual, si se explica por qué.
> - Para un **par representativo**, seguir la misma petición de la sección 4 durante los fallos
>   y la recuperación.
> - Describir qué observaría el cliente y cómo se comprueba que conserva la funcionalidad
>   prometida.
>
> Recordatorio: el fallo de un nodo afecta a **todos** los procesos que aloja.

## 5.1 Argumento general

**Qué componentes pueden fallar.** Hay 5 nodos y cada uno aloja dos procesos (A1, D19):
- un **proceso de almacenamiento**, con una réplica de cada uno de los S = 8 shards (§3.3);
- un **gateway** sin estado, que solo guarda en caché quién lidera cada shard (§3.2).

Son 10 procesos en 5 nodos, y el fallo de un nodo es el de sus dos procesos. Fuera del runtime
quedan el cliente y la configuración, que es un fichero estático idéntico en cada nodo (D11):
no hay ningún servicio de configuración, coordinador, registro ni broker que pueda caer.

**Por qué cualquier par está cubierto.** Cualquier combinación de dos fallos (dos procesos, dos
nodos, o un proceso y un nodo distinto) elimina como mucho:
- **2 procesos de almacenamiento.** Como cada nodo aloja una réplica de **cada** shard, cada
  grupo Raft pierde como mucho 2 de sus 5 miembros y conserva 3, que son mayoría
  (⌊5/2⌋ + 1 = 3). Con mayoría, el grupo sigue confirmando escrituras y, si el caído era su
  líder, elige otro (§3.4). Nada confirmado se pierde: cada escritura confirmada está persistida
  en 3 réplicas y, con 2 caídas, al menos una de ellas sobrevive y entra en cualquier mayoría
  futura (Leader Completeness, REQ-7.3).
- **2 gateways.** Quedan 3, todos equivalentes porque no tienen estado propio: el cliente de
  referencia cambia a otro con el mismo `request_id` (D15), y la deduplicación hace el
  reintento seguro (D07).

Por eso no existe ningún componente cuyo fallo junto con otro cualquiera deje al sistema sin
mayoría en algún shard o sin punto de entrada. El requisito fija el número 5: con 3 réplicas
por shard (la guía de las conferencias), dos caídas dejarían 1 de 3 y el shard dejaría de
aceptar escrituras (`analisis_fuentes`, §3.1 y D05).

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
| **C. 2 procesos de almacenamiento, ningún líder entre ellos** | storage de n3 y n4 cuando no lideran nada | Cada shard pierde 2 seguidores; quedan 3 réplicas con su líder | Mayoría intacta; el gateway prueba otra réplica en las lecturas (*hedge* tras 120 ms, sospecha local de 2 s, D09) | Ninguna para escrituras. En lecturas, solo latencia: el intento que cae en una réplica muerta falla rápido o vence a los 120 ms y se repite en otra | Búsquedas con cobertura completa (REQ-7.1), alguna más lenta; escrituras normales |
| **D. 2 procesos de almacenamiento, alguno líder** (el caso habitual) | storage de n1 (líder de s0, s5) + storage de n2 | Los shards que lideraban se quedan sin líder; los demás, como en C | Elección Raft en cada shard afectado, en paralelo e independiente, entre sus 3 réplicas vivas (§3.4); el gateway aprende el líder nuevo por las pistas `not_leader` y el sondeo de `Status` | Escrituras de esos shards: 503 reintentable hasta el líder nuevo (C1). Medido en local: **1,1–1,5 s** tras un `kill -9` (R-15); techo declarado `T_FAILOVER` ≤ 10 s. Búsquedas `eventual`/RYW: como en C | Algunas escrituras con 503 (o 504 si estaban en vuelo) que el cliente reintenta con el mismo `request_id`; ninguna escritura confirmada perdida; lecturas `strong` de esos shards como parciales marcados durante la ventana (`unreachable` si iban al líder caído, `unserved` si una réplica responde que no hay líder) |
| **E. 2 nodos completos** | `docker kill` de n1 y n2 | D (2 procesos de almacenamiento) + A (2 gateways) a la vez | Lo de A y lo de D | El máximo de las dos | Lo de A y lo de D |
| **F. Proceso + nodo distinto** | storage de n3 + nodo n5; o gateway de n3 + nodo n5 | Storage + nodo: 2 réplicas por shard y 1 gateway (D + A). Gateway + nodo: 1 réplica por shard y 2 gateways (C/D + A) | Lo de sus componentes | El máximo de sus componentes | Lo de sus componentes |
| **P. Partición 2\|3** (extensión: campaña F5/F7) | n1, n2 \| n3, n4, n5 | Para la mayoría, como E. La minoría sigue viva pero aislada | Solo la mayoría confirma; el líder aislado renuncia solo (`check_quorum`); al reparar, sus entradas sin confirmar se truncan y el pre-voto evita elecciones innecesarias | Como D en los shards cuyo líder quedó en la minoría | Escrituras como en D. Un cliente conectado a un gateway de la minoría lee `eventual` atrasado con su posición (C4-2) y no puede escribir; con el failover del cliente pasa a la mayoría |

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
- **Lo que distingue a D de C es solo el tiempo**: la ventana de elección. La seguridad (ninguna
  escritura confirmada perdida, sin dos líderes por término) es la misma en todas las clases
  porque no depende de cuál caiga, sino de que siempre quedan 3 de 5.

**Evidencia por clase.** Cada clase se ejecutó en el despliegue real (Compose de 5 nodos con el
nodo Raft), con carga de 8 clientes del SDK repartidos entre los 5 gateways, una sonda de
escritura por shard y el checker de historias al final (RJ-05 a RJ-07, con los tiempos
calibrados en RJ-04; detalle y registro experimental en `experiments/results/f2/rj05-07-summary/`).
En todas: **0 violaciones del checker, 0 escrituras confirmadas perdidas y todas las búsquedas de
la ventana del fallo con cobertura completa**; y ninguna elección más que una por shard que perdió
su líder.

| Clase | Par ejecutado | Shards que perdieron su líder | Escrituras de esos shards de nuevo aceptadas tras | Resto de shards |
|---|---|---|---|---|
| A | gateways de n2 y n4 | 0 | — | 0,08 s |
| B | storage del líder de s1 + gateway de otro nodo | 3 | 1,1 s | 0,09 s |
| C | storage de dos nodos que no lideraban nada | 0 | — | 0,11 s |
| D | storage del líder y de un seguidor de s0 | 4 | 1,5 s | 0,23 s |
| E | nodos n1 y n2; nodos del líder y de un seguidor de s0 | 4 y 4 | 1,9 y 1,6 s | ≤ 0,3 s |
| F | gateway de n1 + nodo n3; storage del líder de s1 + otro nodo | 0 y 4 | — y 1,4 s | ≤ 0,3 s |
| P | particiones 2\|3 de 15 s (dos) | 7 y 4 (aislados) | 1,8 y 2,0 s | — |

Los tiempos son los que ve un cliente: incluyen la elección (≈ 1 s) y lo que tarda el gateway en
aprender el líder nuevo (por la pista `not_leader` si el líder viejo sigue vivo; si no, por el
sondeo de `Status`, cada 0,5 s). Antes de la calibración (RJ-04) la clase E tardaba 3,5–3,7 s:
el gateway usaba además una copia del mapa de shards con caducidad de 2 s y seguía escribiendo al
líder muerto. Todos quedan muy por debajo del techo declarado (`T_FAILOVER` ≤ 10 s). En la partición,
además: la minoría no confirma nada, sus réplicas no inician elecciones (solo pre-votos), una
lectura `strong` por un gateway de la minoría da 503 (nunca datos atrasados), las `eventual` y
las búsquedas se siguen sirviendo, y al reparar las entradas sin confirmar se truncan en menos de
1 s sin ninguna elección. La recuperación con 100 000 vectores (RJ-06): un nodo que estuvo caído
30 s vuelve, lee su log en 0,3 s y tiene sus 8 réplicas listas y al día en 2,3 s.

## 5.3 Par representativo: caen a la vez el nodo con el líder del shard s y otro nodo

| Instante | Evento | Estado del sistema | Lo que ve el cliente |
|---|---|---|---|
| t0 | Carga normal: upsert + búsqueda RYW (sección 4) | | |
| t1 | `docker kill` de los nodos X e Y | | |
| t1 + δ | Gateways: timeouts → sospecha → hedge a otras réplicas | | |
| t1 + election timeout | Elección en el shard s; nuevo líder con término + 1 | | |
| … | Escrituras reintentadas con el mismo `request_id` | | |
| t2 | Vuelven X e Y: recuperación desde disco y puesta al día | | |
| t3 | Réplicas "listas"; RF efectivo = 5 de nuevo | | |

## 5.4 Cómo se comprueba

_(escenario de la campaña, métricas: tiempo hasta aceptar escrituras de nuevo, cobertura de
búsquedas durante la ventana, checker de historias sin pérdidas ni duplicados; enlace a la
evidencia)_

## 5.5 Más allá de lo garantizado

_(qué pasa con 3 fallos: shards sin mayoría rechazan escrituras; búsquedas parciales marcadas o
`eventual` desde réplicas vivas; sin corrupción. Se muestra como límite de la garantía.)_
