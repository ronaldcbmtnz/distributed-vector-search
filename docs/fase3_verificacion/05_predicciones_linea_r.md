# Predicciones de la línea R

> Escritas y versionadas **antes** de ejecutar la campaña de la Fase 3 (tarea R3-01). Pasarán al
> catálogo (`experiments/scenarios_f3.yaml`, acuerdo B1) cuando exista; hasta entonces, el historial
> de git de este fichero prueba cuándo se escribieron. **No se corrigen después de ejecutar:** si una
> falla, el registro del experimento lo dice y explica por qué.

**Con qué se hicieron.** Con el código de `v2-native`, sus plazos
(`deploy/native/config.native.yaml`) y lo medido en la Fase 2. Varias repiten un escenario ya
medido, así que son predicciones informadas; la columna *Base* lo dice:
- **medido:** hay una ejecución parecida de la Fase 2;
- **derivado:** sale de razonar sobre el código, sin ninguna medida.

Las derivadas son las que más enseñan, sobre todo si fallan.

## Tiempos de los que salen casi todas

Un seguidor inicia el pre-voto entre 1 y 2 s después del último latido, así que manda el **primero**
de los seguidores vivos. La escritura del cliente vuelve algo después: el gateway conoce al líder
nuevo en el siguiente sondeo (≤ 0,5 s) y la sonda escribe cada 0,2 s. Con varios shards sin líder
manda el **más lento** de ellos. Simulado con 20 000 repeticiones (percentiles 5 / 50 / 95):

| Seguidores vivos | Shards sin líder | Líder nuevo en todos | Todos aceptan escrituras |
|---|---|---|---|
| 4 (un fallo) | 1 | 0,97 / 1,13 / 1,50 s | 1,17 / 1,51 / 1,92 s |
| 4 | 4 | 1,12 / 1,34 / 1,64 s | 1,49 / 1,75 / 2,08 s |
| 3 (dos fallos) | 1 | 0,98 / 1,18 / 1,60 s | 1,18 / 1,55 / 2,02 s |
| 3 | 4 | 1,16 / 1,43 / 1,74 s | 1,53 / 1,82 / 2,19 s |
| 3 | 7 | 1,27 / 1,52 / 1,78 s | 1,65 / 1,92 / 2,24 s |

El inyector fecha el fallo hasta ~0,2 s tarde, así que lo medido puede salir ese tanto por debajo.

**Criterio común a todos los escenarios:** 0 violaciones del checker, 0 escrituras confirmadas
perdidas y ningún parcial sin marcar. Un solo caso refuta la garantía, no la predicción.

## Campaña mínima

| ID | Escenario | Predicción | Se refuta si | Base |
|---|---|---|---|---|
| **F1** | `node-kill` de un nodo que no lidera nada, 10 s | Ninguna elección. Ninguna ventana en las escrituras (< 0,3 s). Búsquedas completas. Vuelve y está listo en 1,5–2,5 s | hay una elección, o una escritura espera > 0,5 s | medido (clase C) |
| **F15** | `node-kill` del nodo que más lidera, 10 s | Una ronda de elección por shard que lideraba y ninguna en los demás. Escrituras de vuelta en 1,2–2,1 s. Búsquedas completas | > 2,5 s, o alguna elección en otro shard | medido |
| **F2** | `kill -9` y `node-kill` con 100 000 vectores | Lee su log en 0,3–0,4 s. Las 8 réplicas listas en 2,0–3,0 s desde que arranca el proceso. Reaplicar el log cuesta más que leerlo | > 4 s, o no alcanza al líder | medido (RJ-06) |
| **F5, F7, P4** | Partición 2\|3 de 15 s y heal | Los líderes aislados renuncian solos (`check_quorum`) en < 2 s. La minoría: 0 confirmaciones, 0 elecciones, `strong` siempre 503, `eventual` siempre responde. Failover de 1,5–2,2 s. Tras el heal: truncado en < 1 s y **0 elecciones** | la minoría confirma algo, sirve un `strong`, o hay una elección tras el heal | medido (RJ-07) |
| **F16, F17** | 8 clientes en bucle cerrado con 100 000 vectores, con y sin *hedge* | Con *hedge*, > 60 % de parciales, todos dentro del plazo. **Sin *hedge*, más búsquedas completas por segundo** (al menos 1,3×): por encima de la capacidad, el *hedge* duplica trabajo que nadie aprovecha. 0 elecciones en los dos | sin *hedge* da las mismas o menos | derivado; R-16 midió la misma capacidad total sin *hedge*, así que puede fallar |

## Resto del vocabulario y específicos

### F6a — `n1 | n2 | n3,n4,n5`

- Los 8 shards siguen escribiendo en el trío. Para las escrituras, es igual que un 2|3.
- n1 y n2, cada uno solo: 0 confirmaciones, 0 elecciones, solo pre-votos. Su gateway responde
  `eventual` con cobertura completa desde la réplica local, tras 2–3 s de adaptación.
- En esos primeros 2–3 s hay **más parciales que en el 2|3**: 4 de las 5 réplicas no contestan, y el
  gateway solo prueba dos por shard (el intento y un *hedge*).
- **Se refuta si** un nodo solo confirma algo o si sus búsquedas siguen parciales pasados 5 s. *Base:
  derivado.*

### F6b — `n1,n2 | n3 | n4,n5`

- **Ningún shard escribe:** no hay 3 nodos juntos en ningún lado. Los 8 líderes renuncian en < 2 s;
  0 elecciones durante el corte, porque el pre-voto nunca reúne 3. Todas las escrituras y las
  `strong` dan 503 o 504; `eventual` responde en los tres lados.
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
- **Tiene que hacerse también con fallos** (caída del líder y partición), con `get` en los tres
  niveles durante el fallo: es el hueco de la Fase 2 señalado en A5 de
  [`02_analisis_garantias.md`](02_analisis_garantias.md). Predicción: 0 `stale_strong_read` y 0
  `read_your_writes`; durante la ventana, los `strong` de los shards sin líder dan 503.

### P1 — un par de fallos por clase

| Clase | Escrituras de vuelta en los shards sin líder | Resto |
|---|---|---|
| A (2 gateways) | no aplica: 0 shards sin líder, 0 elecciones | < 0,3 s |
| B, D, E, F | 1,2–2,3 s, más cuantos más shards pierdan su líder | < 0,3 s |
| C (2 storage sin liderazgo) | no aplica | < 0,3 s |

0 parciales en todas: a diferencia de una partición, un proceso muerto rechaza la conexión y el
gateway pasa a otra réplica al momento. **Se refuta si** alguna pasa de 3 s o da un parcial. *Base:
medido (RJ-05).*

### P6 — `kill -9` del storage del líder durante la carga masiva

- 0 confirmadas perdidas. Los lotes en vuelo quedan con unos elementos confirmados y otros con 503 o
  504: **un lote no es atómico**.
- Los shards que lideraba vuelven a aceptar en 1,2–2,3 s. El SDK agota sus reintentos en ~0,35 s, así
  que **el cargador ve errores** y los reintenta él, con los mismos `request_id`; al hacerlo,
  0 duplicados.
- Miles de `raft.append_rejected` (6 000–8 000 en una carga completa sin fallo, RJ-06), en ráfagas y
  sin efecto en lo confirmado.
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
- **Se refuta si** hay elecciones con 300 ms, si no las hay con 600, o si a 600 ms el motivo es otro.
  *Base: derivado; con 200 ms ya se midieron 0 elecciones (RJ-12).*

### Fallo gris con carga de búsquedas (R3-08)

Con clientes de plazo 2 s (hace falta `--client-timeout`, J3-02):
- **`proc-pause` del storage de un nodo:** búsquedas completas; las que empiezan por el nodo congelado
  tardan ~120 ms más (el *hedge*). p99 durante la pausa, 150–300 ms.
- **`node-pause` de dos nodos:** si son consecutivos en la lista de réplicas, parciales al principio,
  por la misma causa que en la partición; dejan de aparecer en ~2–3 s, cuando el *keepalive* cierra
  los canales. Si no son consecutivos, ninguno.
- El cliente paga un plazo entero (2 s) cada vez que le toca un gateway congelado.
- **Se refuta si** los parciales siguen pasados 5 s. *Base: derivado, y es la predicción con menos
  confianza: no hay medida de cómo se comporta un canal gRPC hacia un proceso congelado.*

### P7 — no se ejecuta

Se cubre con tests deterministas; el porqué está en
[`01_campana_fallos_carga.md`](01_campana_fallos_carga.md).

## Lo que estos escenarios necesitan y hoy no existe

| Escenario | Falta |
|---|---|
| F11/P5 | Un workload que escriba y lea el mismo id en los tres niveles, con el retraso controlado. La parte con fallos es RJ-14, en la Fase 2 |
| P6 | Inyectar durante la carga: el runner solo inyecta cuando empieza el workload (`inject_during_load` en `experiments/runner_native.py`) |
| F16/F17 | Poder apagar el *hedge* por configuración |
| Fallo gris | `--client-timeout` en el runner (J3-02) |
