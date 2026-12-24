# Predicciones de la línea R

> Escritas y versionadas **antes** de ejecutar la campaña de la Fase 3 (tarea R3-01). Pasarán al
> catálogo (`experiments/scenarios_f3.yaml`, acuerdo B1) cuando exista; hasta entonces, el historial
> de git de este fichero prueba cuándo se escribieron. **No se corrigen después de ejecutar:** si una
> falla, el registro del experimento lo dice y explica por qué.

**Con qué se hicieron.** Con el código de la Entrega 2, sus plazos
(`deploy/native/config.native.yaml`) y lo medido en la Fase 2. Se escribieron antes del arreglo de la
réplica «lista» (commit `5ee6115`) y se **revisaron con la evidencia final, antes de ejecutar ningún
escenario de la campaña**: el historial de git guarda las dos versiones. Si el código cambia antes de
la campaña, las que dependan de lo que cambie se revisan otra vez, también antes de ejecutar.

Varias repiten un escenario ya medido, así que son predicciones informadas; la columna *Base* lo dice:
- **medido:** hay una ejecución parecida de la Fase 2;
- **derivado:** sale de razonar sobre el código, sin ninguna medida.

Las derivadas son las que más enseñan, sobre todo si fallan.

## Tiempos de los que salen casi todas

Un seguidor inicia el pre-voto entre 1 y 2 s después del último latido, así que manda el **primero**
de los seguidores vivos. La escritura del cliente vuelve algo después: cada gateway conoce al líder
nuevo en su siguiente sondeo (≤ 0,5 s), y la sonda escribe cada 0,2 s y prueba hasta 4 gateways. Con
varios shards sin líder manda el **más lento** de ellos.

Simulado con 8 000 repeticiones por fila (percentiles 5 / 50 / 95), contando desde que el inyector fecha
el fallo, ~0,2 s después de la muerte real en un `docker kill`. Los tiempos son los de las ejecuciones
**sin** voto dividido; la última columna dice en cuántas lo hay:

| Seguidores vivos | Shards sin líder | Líder nuevo en todos | Todos aceptan escrituras | Con algún voto dividido |
|---|---|---|---|---|
| 4 (un fallo) | 1 | 0,74 / 0,93 / 1,30 s | 0,95 / 1,22 / 1,64 s | 0,5 % |
| 4 | 4 | 0,90 / 1,13 / 1,43 s | 1,18 / 1,45 / 1,78 s | 2 % |
| 4 | 7 | 0,98 / 1,20 / 1,48 s | 1,28 / 1,53 / 1,84 s | 4 % |
| 3 (dos fallos) | 1 | 0,75 / 0,97 / 1,40 s | 0,97 / 1,27 / 1,74 s | 2 % |
| 3 | 4 | 0,94 / 1,22 / 1,53 s | 1,23 / 1,54 / 1,90 s | 6 % |
| 3 | 7 | 1,04 / 1,30 / 1,58 s | 1,35 / 1,63 / 1,96 s | 10 % |

**Contra lo medido:** en las diez ejecuciones finales con un nodo o un storage caído, 5 000 vectores y sin
voto dividido, las escrituras volvieron en 1,10–1,76 s. El modelo da ~0,1 s de más de media.

**Voto dividido.** Con dos nodos caídos quedan 3 de 5 y hacen falta los 3 votos. Si dos seguidores se
presentan casi a la vez, cada uno se vota a sí mismo, ninguno gana y hay otra ronda un plazo después.
Simulado: ~1,5 % por shard con 3 vivos y ~0,5 % con 4. Medido en la tanda final: 1 de los 66 shards que
perdieron su líder (2,7 s; `f2-rj05-e-two-nodes`). Cuando pasa, las escrituras vuelven en 2,1–3,3 s.

**Criterio de tiempo de F15 y P1.** Un voto dividido es azar, no un fallo, y se ve en los logs: dos
`raft.election_started` del mismo shard y término. La predicción se refuta si un shard tarda **> 2,5 s sin
voto dividido, o > 4,5 s con él**. Por azar, menos de 1 de cada 1 000 ejecuciones.

**Criterio común a todos los escenarios:** 0 violaciones del checker, 0 escrituras confirmadas
perdidas y ningún parcial sin marcar. Un solo caso refuta la garantía, no la predicción.

## Campaña mínima

| ID | Escenario | Predicción | Se refuta si | Base |
|---|---|---|---|---|
| **F1** | `node-kill` de un nodo que no lidera nada, 10 s | Ninguna elección. Ninguna ventana en las escrituras (< 0,5 s: lo que tarda la sonda en volver a escribir y en saltarse el gateway muerto). Búsquedas completas. Vuelve y está listo en 1,5–2,5 s | hay una elección, o algún shard tarda > 0,8 s en volver a confirmar | medido (clase C) |
| **F15** | `node-kill` del nodo que más lidera, 10 s | Una ronda de elección por shard que lideraba, salvo voto dividido, y ninguna en los demás. Escrituras de vuelta en 1,0–1,9 s. Búsquedas completas | el criterio de tiempo de arriba, o alguna elección en otro shard | medido |
| **F2** | `kill -9` y `node-kill` con 100 000 vectores | Lee su log en 0,3–0,4 s. Las 8 réplicas listas en 2,0–3,0 s desde que arranca el proceso. Reaplicar el log cuesta más que leerlo | > 4 s, o no alcanza al líder | medido (RJ-06) |
| **F5, F7, P4** | Partición 2\|3 de 15 s y heal | Los líderes aislados renuncian solos (`check_quorum`) en < 2 s. La minoría: 0 confirmaciones, 0 elecciones, `strong` siempre 503, `eventual` siempre responde. Failover de 1,5–2,3 s, salvo voto dividido. Tras el heal: truncado en < 1 s y **0 elecciones** | la minoría confirma algo, sirve un `strong`, o hay una elección tras el heal | medido (RJ-07) |
| **F16, F17** | 8 clientes en bucle cerrado con 100 000 vectores, con y sin *hedge* | Con *hedge*, > 60 % de parciales, todos dentro del plazo. **Sin *hedge*, más búsquedas completas por segundo** (al menos 1,3×): por encima de la capacidad, el *hedge* duplica trabajo que nadie aprovecha. 0 elecciones en los dos | sin *hedge* da las mismas o menos | derivado; R-16 midió la misma capacidad total sin *hedge*, así que puede fallar |

## Resto del vocabulario y específicos

### F6 — partición en la que ningún lado es especial

Con 5 nodos no hay dos mitades iguales, así que el equivalente es **F6b**: tres trozos y ninguno con
mayoría. **F6a** es el caso intermedio: varios trozos, uno con mayoría. En las dos, el corte es en los
dos sentidos.

### F6a — `n1 | n2 | n3,n4,n5`

- Los 8 shards siguen escribiendo en el trío. Para las escrituras, es igual que un 2|3.
- n1 y n2, cada uno solo: 0 confirmaciones, 0 elecciones, solo pre-votos. Su gateway responde
  `eventual` con cobertura completa desde la réplica local en cuanto sospecha de las otras cuatro.
- **Más parciales que en el 2|3**, porque a un nodo solo no le contestan 4 de las 5 réplicas y el
  gateway prueba dos por shard (el intento y un *hedge*): **6–12, con cobertura 0 y en el primer segundo
  del corte**, dos tercios de ellos por n1 y n2. Simulado con el coordinador real: 6–9, frente a 4–6 en el
  2|3, donde se midieron 7.
- **Se refuta si** un nodo solo confirma algo, o si alguna búsqueda sale parcial pasados 3 s. *Base:
  derivado.*

### F6b — `n1,n2 | n3 | n4,n5`

- **Ningún shard escribe:** no hay 3 nodos juntos en ningún lado. Los 8 líderes renuncian en < 2 s;
  0 elecciones durante el corte, porque el pre-voto nunca reúne 3. Todas las escrituras y las
  `strong` dan 503 o 504; `eventual` responde en los tres lados, con 8–13 búsquedas parciales en el primer
  segundo, por los cinco gateways.
- **El término no sube durante el corte.** Al reparar, una ronda por shard, todos en el término
  siguiente, y escrituras de vuelta en 0,5–2,5 s.
- **Se refuta si** algo se confirma durante el corte, o si el término sube más de 2. *Base: derivado;
  parecido a los tres nodos caídos de RJ-09.*

### F11, P5 — ventana de lectura obsoleta

Un seguidor aplica una escritura cuando le llega el índice confirmado, y eso solo viaja con el
siguiente `AppendEntries`. En un shard sin más tráfico, ese es el **latido, cada 100 ms**. El líder la
ve al momento. Las lecturas `eventual` rotan entre las 5 réplicas, de modo que, leyendo `d` ms
después de la confirmación:

> **P(no ver la propia escritura) ≈ 0,8 × (1 − d/100)**, y 0 a partir de unos 110 ms.

| Nivel | Leyendo de inmediato (`d` ≈ 5 ms) | A 50 ms | A 150 ms |
|---|---|---|---|
| `eventual` | **~75 %** no la ve | ~40 % | 0 % |
| `read_your_writes` | 0 %; ~75 % de las lecturas pagan una redirección al líder | 0 %; ~40 % | 0 %; 0 % |
| `strong` | 0 % | 0 % | 0 % |

- Con más escrituras en el mismo shard, la ventana se acorta al tiempo entre escrituras.
- **Se refuta si** RYW o `strong` fallan una sola vez (sería un fallo de safety), o si `eventual`
  queda fuera de 60–85 % en la primera columna. *Base: derivado.*
- **Cómo medirla sin acortarla:** cada nivel en su propio shard y sin otra carga. Una lectura `strong`
  manda un mensaje a los seguidores con el índice confirmado, así que en el mismo shard cierra la ventana
  que se quiere medir. Los lectores de cada shard empiezan en un gateway distinto.
- La parte **con fallos** (los tres niveles con el líder caído y en la partición) ya está hecha: es
  RJ-14, aquí debajo.

### RJ-14 — lecturas en los tres niveles durante un fallo (cierre de la Fase 2)

> **Ejecutada.** Resultado y comparación con esta predicción, que queda como se escribió:
> [`rj14-reads`](../../experiments/results/f2/rj14-reads/README.md).

Concreta el último punto de F11. Se escribe antes de la primera ejecución de
`experiments/rj14_reads_under_faults.sh`: carga E1 y, por shard, un escritor y un lector (`eventual`,
`read_your_writes` con el último token del escritor y `strong`, cada ~0,2 s, sin reintentos). Cuentan las
lecturas que empiezan **y** se responden con el fallo activo (`reads_in_fault` en `run.json`).

**En las tres ejecuciones:** 0 `stale_strong_read`, 0 `read_your_writes`, 0 `phantom`, 0 `resurrection`;
y lecturas **respondidas** en los tres niveles también en los shards que perdieron su líder. Sin esto
último, la ejecución no prueba nada y no vale.

| Ejecución | `eventual` | `read_your_writes` | `strong` |
|---|---|---|---|
| `f2-rj14-leader`: cae el nodo que lidera s0, 10 s | Respondidas todas las que llegan a un gateway vivo | Igual, salvo el caso de abajo | 503 en los shards sin líder hasta 1,2–2,1 s; después, todas. En los demás shards, ninguna 503 |
| `f2-rj14-two-nodes`: cae además un seguidor de s0 | Igual | Igual | Igual, hasta 1,2–2,3 s |
| `f2-rj14-partition`: 2\|3, 15 s, por un gateway de la **minoría** | Respondidas (≤ 5 con 503, en el primer medio segundo) y **congeladas**: pasado 1 s, cada id devuelve siempre la misma versión | Solo al principio, mientras el token sea anterior al corte; pasados 4 s, **todas 503** | **Ninguna respondida** |
| La misma, por un gateway de la **mayoría** | Respondidas (≤ 5 con 503, ídem) | Igual, salvo el caso de abajo | 503 en los shards cuyo líder quedó aislado hasta 1,5–2,3 s; después, todas |

- **Un RYW puede quedarse sin respuesta toda la elección, aunque solo haya caído el líder.** Que una
  escritura esté confirmada significa que está en el **log** de 3 réplicas, no que estén aplicándola: los
  seguidores se enteran con el siguiente `AppendEntries`. Si el líder muere en ese hueco (~30 ms),
  ningún superviviente llega al token, todos dicen `stale` y el gateway responde 503 hasta que el líder
  nuevo confirma su no-op. Probabilidad ≈ 10 % por shard sin líder: lo normal son 0 o 1 shards por
  ejecución. Es lo correcto: no puede servirlo, y lo dice.
- **Gateways muertos:** cada lector prueba uno como mucho 4 veces en 10 s (enfriamiento de 1, 2, 4 s…).
  Salen ≤ 32 lecturas sin respuesta por nivel y nodo caído (columna `other`), que no son del sistema.
- **Versiones sin escritura confirmada que las explique** (`unmatched`): 0 por la minoría y en los shards
  que conservan su líder. En los que lo pierden, ≤ 5 por shard: la escritura que estaba en vuelo al caer
  el líder puede acabar aplicada con resultado desconocido para el cliente.
- **La sonda cambia los parciales de las búsquedas en la partición.** El turno de réplicas es por shard y
  por gateway, y un `get` también lo avanza, así que los shards dejan de ir a la par. En RJ-07 fueron 7,
  todos con cobertura 0. Simulado con el coordinador real (20 repeticiones): sin sonda, 5–7, todos con
  cobertura 0; con sonda, **5–8, de los que 3–6 con cobertura 0** y el resto con una parte de los
  shards. En las dos ejecuciones con nodos caídos, 0 parciales, como en RJ-05.
- **Elecciones:** una ronda por shard sin líder, como en RJ-05 y RJ-07. La sonda no cambia el failover.

**Se refuta si** hay una sola violación; si un gateway de la minoría responde un `strong`, o un RYW
pasados 4 s; si por la minoría cambia la versión de un id pasado 1 s; si tres o más shards de una misma
ejecución se quedan sin RYW toda la elección (por azar, < 3 % con 7 shards sin líder); o si aparecen
`unmatched` donde no se esperan. Lo resume `python -m experiments.rj_analysis reads`. *Base: los 503 y
la `eventual` por la minoría, medidos (RJ-07); los parciales, simulados; lo demás, derivado.*

### P1 — un par de fallos por clase

| Clase | Escrituras de vuelta en los shards sin líder | Resto |
|---|---|---|
| A (2 gateways) | no aplica: 0 shards sin líder, 0 elecciones | < 0,5 s |
| B, D, E, F | 1,0–2,0 s, más cuantos más shards pierdan su líder; con voto dividido, 2,1–3,3 s | < 0,5 s |
| C (2 storage sin liderazgo) | no aplica | < 0,5 s |

0 parciales en todas: a diferencia de una partición, un proceso muerto rechaza la conexión y el
gateway pasa a otra réplica al momento. En las ocho ejecuciones juntas, un voto dividido es normal
(en torno a una de cada cuatro tandas) y dos ya serían raros. **Se refuta si** alguna incumple el criterio de
tiempo de arriba, si el resto de shards pasa de 0,8 s, o si hay un parcial. *Base: medido (RJ-05).*

### P6 — `kill -9` del storage del líder durante la carga masiva

- 0 confirmadas perdidas. Los lotes en vuelo quedan con unos elementos confirmados y otros con 503 o
  504: **un lote no es atómico**.
- Los shards que lideraba vuelven a aceptar en **1,0–3,5 s**. Es más que en P1 porque la carga satura la CPU:
  con 100 000 vectores ya cargados, un shard tardó 3,0 s sin voto dividido (`f2-rj06-proc-kill`, s2; líder
  nuevo a 1,7 s y 1,3 s más hasta confirmar). El SDK agota sus reintentos en ~0,35 s, así
  que **el cargador ve errores** y los reintenta él, con los mismos `request_id`; al hacerlo,
  0 duplicados.
- Miles de `raft.append_rejected` (4 000–8 000; en las dos cargas de RJ-06, antes del fallo, 4 175 y 6 277),
  en ráfagas y sin efecto en lo confirmado.
- **Se refuta si** falta una confirmada o hay un `duplicate_applied`. *Base: derivado, salvo los
  rechazos.*

### P8 — detector bajo retraso, `netem` con `scope=cluster` sobre el nodo que más lidera

**La predicción menos obvia: quien rompe no es el plazo de elección (1–2 s), sino el de cada RPC de
Raft (500 ms).** Un retraso constante no separa los latidos entre sí: solo retrasa el primero. Los
seguidores no sospecharían hasta ~900 ms. Pero el líder necesita oír respuestas: si la ida y vuelta
pasa de 500 ms, todas sus llamadas vencen, cree que perdió la mayoría y renuncia por `check_quorum`.

| Retraso | Elecciones | Escrituras a los shards de ese nodo |
|---|---|---|
| 100 ms | 0 | más lentas: +100 a +200 ms |
| 300 ms | 0 | más lentas: +300 a +600 ms |
| 600 ms | **una ronda por shard que lideraba**; renuncia con motivo `check_quorum`, no `higher_term` | sin líder 2–4 s; después, normales, con el líder en otro nodo |

- El nodo lento no recupera ningún liderazgo mientras dure el retraso y no sube el término.
- Añadir 450 y 550 ms: el umbral debería caer entre los dos.
- **Búsquedas:** con 300 ms o más, 3–15 parciales en 10 s, **todos por el gateway del nodo lento y
  repartidos por toda la ventana**, no solo al principio. Sus llamadas a los otros cuatro nodos no vuelven
  dentro del plazo (300 ms), nada cierra esos canales y la sospecha caduca cada 2 s, así que lo vuelve a
  intentar. Simulado con el coordinador real: 3–9. Con 200 ms ya hubo 5 (RJ-12).
- **Se refuta si** hay elecciones con 300 ms, si no las hay con 600, si a 600 ms el motivo es otro, o si hay
  parciales por otro gateway.
  *Base: derivado; con 200 ms ya se midieron 0 elecciones (RJ-12).*

### Fallo gris con carga de búsquedas (R3-08)

Con clientes de plazo 2 s (hace falta `--client-timeout`, J3-02):
- **`proc-pause` del storage de un nodo:** 0 parciales; las búsquedas que empiezan por el nodo congelado
  tardan ~120 ms más (el *hedge*). p99 durante la pausa, 150–250 ms.
- **`node-pause` de dos nodos consecutivos en la lista de réplicas** (n1 y n2): parciales con cobertura 0
  **durante toda la pausa**, 2–12 en 10 s. Es la diferencia con la partición, donde se acaban en el primer
  medio segundo. **Si no son consecutivos** (n1 y n3), ninguno.
- **Por qué no se acaban.** Un canal ya abierto hacia un proceso congelado no se cierra, y cada llamada
  agota su plazo. Comprobado en local con `SIGSTOP` y las opciones de canal del proyecto: 8 s congelado y ni
  un `UNAVAILABLE`. Solo un canal **nuevo** falla rápido (a los 0,1 s). Así que el gateway vuelve a caer en
  el nodo congelado cada vez que caduca la sospecha (2 s).
- El cliente paga un plazo entero (2 s) cada vez que le toca un gateway congelado. En las escrituras, además,
  uno por cada líder congelado, y pueden tocar seguidos: con plazos de 2,5 s fueron hasta tres (7,8 s,
  `f2-pause-pair`).
- **Se refuta si** hay parciales con un solo nodo congelado o con dos no consecutivos, o si con dos
  consecutivos dejan de aparecer `search.hedge` pasados 3 s (querría decir que los canales sí se cierran).
  *Base: las escrituras, medidas (`f2-pause-pair`); las búsquedas, simuladas con el coordinador real.*

### P9 — reinicio simultáneo, bajo búsquedas

`experiments/cluster_restart.py` con 20 000 vectores: `docker kill` a la vez, `docker start` 2 s después, tres
rondas. No se escribe nada, así que la respuesta correcta no cambia. Es el escenario que destapó que una
réplica podía darse por lista con el estado vacío ([`restart-all`](../../experiments/results/f2/restart-all/README.md)).

| | Los 5 nodos | 2 nodos (`--nodes n1,n2`) |
|---|---|---|
| Respuestas incompletas **sin marcar** | 0 | 0 |
| Réplicas listas antes de aplicar su propio log | 0 de 120 | 0 de 48 |
| Mientras tanto | 503 y parciales marcados | Por los 3 gateways vivos, todo completo; por los otros dos, error hasta que arrancan |
| Todas las réplicas listas, desde que arranca el último storage | 1,0–2,0 s | 0,5–1,5 s |
| Elecciones | Una ronda por shard, salvo voto dividido | Una ronda por shard que lideraban |

- **Se refuta si** hay una sola respuesta incompleta sin marcar o una sola réplica adelantada. *Base: los 5
  nodos, medido (0 y 0; réplicas listas en 1,1–1,4 s); los 2 nodos, derivado.*
- **Lo que no alcanza:** con dos fallos, el error exigía que el líder caído volviera a ganar la elección, y en
  2 s los otros tres ya suelen haber elegido a otro. Ese caso lo cubre un test determinista
  (`test_two_restarted_replicas_wait_even_if_the_old_leader_wins_again`).

### P7 — no se ejecuta

Se cubre con tests deterministas; el porqué está en
[`01_campana_fallos_carga.md`](01_campana_fallos_carga.md).

## Lo que estos escenarios necesitan y hoy no existe

| Escenario | Falta |
|---|---|
| F11/P5 | Un workload que escriba y lea el mismo id leyendo `d` ms después, con cada nivel en su propio shard |
| F6a | Una sonda por cada nodo aislado: `experiments/partition_probe.py` lee por un solo gateway, así que hay que lanzarla dos veces |
| F6b | `--beyond-tolerance` (son 3 nodos fuera del trozo mayor), y que el análisis admita que no hay mayoría: `rj_analysis partition` llama mayoría al trozo más grande |
| P6 | Inyectar durante la carga: el runner solo inyecta cuando empieza el workload (`inject_during_load` en `experiments/runner_native.py`). La sonda de escritura tampoco corre en la carga: el tiempo sale de `write.committed` en los logs |
| F16/F17 | Poder apagar el *hedge* por configuración |
| Fallo gris | `--client-timeout` en el runner (J3-02) |
