# J3-08 — Reparto de réplicas en las búsquedas: registro del experimento

> **Predicción de Josué, escrita el 2026-12-21, revisada el 2026-12-24 con el plan actual y
> commiteada antes de la primera ejecución.** Los campos 8–10 (resultado, conclusión e
> incertidumbre) se rellenan al revisar la evidencia.

## 1. Escenario

**F0/F16, capacidad de búsqueda** de RJ-04 (RNF-2), sin fallos. Las dos versiones se miden en la
misma máquina y el mismo día:
- **antes:** `v2-native`, el código entregado (`0895bf1`);
- **después:** el commit de J3-08, que en `src/` solo añade el reparto y el arreglo de
  `read_one_shard` (§3).

## 2. Workload

100 000 vectores (d = 128) y solo búsquedas `eventual` (k = 10, plazo 300 ms), con 1, 2, 4 y 8
clientes en bucle cerrado, sin reintentos, 60 s por punto. Es el paso `capacity` de
`experiments/rj04_calibration.sh`.

## 3. Afirmación

Hoy los 8 shards de una búsqueda empiezan su turno en el mismo nodo
(`src/dvs/coordinator/routing.py`, `read_order`). El cambio reparte el inicio del turno entre los
shards: `start = (turno + shard) % n`. Con eso se afirma:

1. **Sube la capacidad y baja la latencia de las búsquedas.** El proceso de almacenamiento ejecuta
   las búsquedas de una en una en su bucle de eventos (`Search` en `src/dvs/native/node/server.py`
   → `shard_core.search`). Hoy las 8 llamadas de una búsqueda hacen cola en un mismo proceso; con el
   reparto, como mucho 2 por proceso.
2. **No cambia nada de lo que da la seguridad:** ni las escrituras, ni Raft, ni los niveles de
   consistencia.

**Lo que no se afirma: no arregla los parciales de una partición.** Se pierden las mismas lecturas
de shard, repartidas en más búsquedas (§4, efecto secundario).

El mismo commit corrige `read_one_shard`: si la espera del plazo terminaba un poco antes sin
respuesta, lanzaba un tercer intento. Ocurre con el reloj de Windows (15,6 ms); en Linux
prácticamente nunca, así que no influye en esta medida.

## 4. Predicción

Media de 2 ejecuciones por versión.

| Medida | Antes (≈ RJ-04, ±15 %) | Después |
|---|---|---|
| p50 con 1 cliente | ~56 ms | 30–45 ms |
| Respuestas por segundo con 1 cliente | ~17,5 | ≥ 22 |
| *Hedges* por búsqueda con 4 clientes | ~1,1 | ≤ 0,3 |
| N, el mayor caudal con 0 % de parciales (RNF-2) | ~27/s | ≥ 33/s (estimación central, ~45/s) |
| Con 8 clientes | 74 % de parciales, 7,2 *hedges* por búsqueda | menos parciales y menos *hedges* |
| Respuestas fuera de plazo (G8), elecciones | 0 y 0 | 0 y 0 |

**Base de la predicción** (derivada, no medida):
- En RJ-04h, con S = 4, 8 y 16, cada llamada a un shard cuesta 2–3,5 ms fijos. Con 2 clientes,
  el tiempo por búsqueda que se deduce del caudal (2 / respuestas por segundo) pasa de unos 65 ms
  con S = 4 a 73 ms con S = 8 y 101 ms con S = 16.
- Hoy las 8 llamadas de una búsqueda suman en un solo proceso unos 16–28 ms de cola, además del
  recorrido de los vectores. Con el reparto, cada proceso recibe como mucho 2 llamadas de la
  búsqueda.
- El resto de los ~56 ms (el SDK, HTTP y el gateway) no cambia.
- Con más de un cliente, dos búsquedas a la vez pueden caer hoy en el mismo proceso. Ese atasco
  lanza *hedges*, que cargan el nodo siguiente con otras 8 llamadas. El reparto lo reduce.

**La predicción falla si:**
- el p50 con 1 cliente sigue en 50 ms o más: la cola en un solo proceso no es lo que domina la
  latencia;
- o N no sube al menos un 20 %.

**Criterio para adoptarlo, fijado antes de medir:** N sube más de un 10 % comparando cada ejecución
de "después" con la mejor de "antes" (el margen que RJ-04 usó para S), y con 1 y 2 clientes no
empeoran el p99, las respuestas fuera de plazo ni las elecciones. Puede fallar la predicción y
adoptarse el cambio, si mejora menos de lo previsto.

**El "antes" respecto a RJ-04.** Se predice igual a RJ-04 ±15 %. Desde aquella medida cambiaron
el sondeo (500 ms), el mapa sin caché, las IP fijas, ReadIndex en los latidos y la condición de
réplica lista, y ninguno cambia el coste de una búsqueda `eventual`. Si sale fuera de ese margen,
RNF-2 se revisa en cualquier caso.

### Efecto secundario en una partición (no se mide aquí)

En el primer segundo de una partición 2|3 se esperan **más búsquedas parciales, cada una con más
cobertura**, y las mismas lecturas de shard perdidas. Se comprueba en la campaña, con el escenario
F5. Simulado con el código real del gateway (router, sospecha y *hedge*) sobre el transporte falso
de los tests, `python -m experiments.j3_08_simulate --seeds 10`; "antes" reproduce los 7 parciales por
partición medidos en RJ-07:

| Variante | Partición | Parciales | Con cobertura 0 | Cobertura mínima | Lecturas de shard perdidas |
|---|---|---:|---:|---:|---:|
| antes | n1,n2\|n3,n4,n5 | 5,8 (5–7) | 5,7 (5–6) | 0 | 45,9 (40–51) |
| antes | n4,n5\|n1,n2,n3 | 6,5 (4–9) | 6,4 (4–9) | 0 | 51,6 (32–72) |
| después | n1,n2\|n3,n4,n5 | 23,7 (20–31) | 0 | 0,5 | 51,3 (46–64) |
| después | n4,n5\|n1,n2,n3 | 25,2 (21–33) | 0 | 0,5 | 55,8 (45–70) |

El motivo: cada shard tiene la misma probabilidad de empezar en el primero de los dos nodos cortados,
con reparto o sin él. Antes caían los 8 a la vez, en pocas búsquedas; ahora caen de 1 a 4, en casi
todas las de esa ventana.

## 5. Configuración

- `deploy/native/config.native.yaml`: S = 8, RF = 5, `attempt` 120 ms (luego, el *hedge*),
  plazo de búsqueda por defecto 300 ms y sospecha local de 2 s.
- Imagen `Dockerfile.offline`, con el nodo real y los mismos paquetes de Python en las dos
  versiones (el `.venv` del checkout se copia al árbol de `v2-native`): solo cambia el código.
- Cada ejecución guarda el commit del código medido (`commit.txt`) y su `config.native.yaml`.

## 6. Disparo

Desde un árbol limpio y con un clúster nuevo, con volúmenes vacíos, en cada ejecución:

```
git worktree add ../dvs-v2-native v2-native
experiments/j3_08_read_order.sh before ../dvs-v2-native
experiments/j3_08_read_order.sh after
```

Cada tanda hace, en este orden:
1. Una ejecución de calentamiento: 180 s de búsquedas con 8 clientes. Se guarda su registro del
   anfitrión, pero la ejecución no se archiva.
2. La capacidad, 2 veces.

## 7. Evidencia

- `before/` y `after/`: una carpeta por ejecución, con `result-*.json`, `commit.txt`,
  `config.native.yaml`, `raft-events.jsonl` y el registro del anfitrión:
  - `host-sci.txt`: interrupciones ACPI antes y después;
  - `host-kernel.txt`: `journalctl -k` de la ventana.
- `summary.json` de cada tanda y `comparison.md` (`python -m experiments.j3_08_read_order`).

Una ejecución se investiga, y si fue el anfitrión se repite y se declara, cuando tiene elecciones o
un ritmo de interrupciones anómalo.

## 8. Resultado

Pendiente.

## 9. Conclusión

Pendiente. Si se adopta el cambio:
- RNF-2 se recalibra en la spec y en `docs/fase3_verificacion/02_analisis_garantias.md`;
- se actualiza la nota de `docs/00_introduccion.md` sobre el turno de réplicas;
- se avisa a la línea R, que revisa sus predicciones que dependen del turno;
- la decisión queda en este registro.

El informe entregado no se toca.

## 10. Incertidumbre

Pendiente.
