# J3-08 — Búsquedas con un nodo lento: registro del experimento

> **Predicción de Josué, escrita el 2026-12-25 y commiteada antes de la primera ejecución.**
> Completa a [j3-08-read-order](../j3-08-read-order/record.md), que mide la capacidad sin fallos y
> cuya predicción no cambia. Los campos 8–10 (resultado, conclusión e incertidumbre) se rellenan al
> revisar la evidencia.

## 1. Escenario

**F3, nodo lento.** Todo lo que n2 envía al resto del clúster tarda 200 ms más durante 10 s
(`netem:n2;delay_ms=200;scope=cluster`). Las dos versiones se miden en la misma máquina y el mismo
día:
- **antes:** `v2-native`, el código entregado (`0895bf1`);
- **después:** `1b165fe`, el commit de J3-08.

## 2. Workload

El de `f2-rj12-netem-cluster`: escenario E2, 5 000 vectores (d = 128) y solo búsquedas `eventual`
(k = 10, plazo 300 ms), en bucle cerrado; cada cliente pasa por los 5 gateways por turno. Con
**2 clientes** (1 500 búsquedas) y con **8** (3 000). El fallo empieza a los 2 s y dura 10 s.

## 3. Afirmación

**J3-08 solo empeora las búsquedas mientras un nodo va lento, y más cuanta menos carga hay.**

Cada gateway sospecha durante 2 s de la **réplica** que tardó más de 120 ms (`attempt`), no de su
nodo:
- **Antes**, los 8 shards de una búsqueda empiezan en el mismo nodo. Cuando toca el lento, una sola
  búsqueda paga los 120 ms y deja bajo sospecha sus 8 réplicas a la vez.
- **Con J3-08**, cada búsqueda empieza 1 o 2 shards en cada nodo, así que siempre toca el lento.
  Los shards descubren su réplica lenta en búsquedas distintas, y cada una de ellas paga los 120 ms.
  Cuanto menos tráfico tiene un gateway, más sospechas caducan antes de descubrir las demás.

No afecta a un nodo caído: la conexión se rechaza y el siguiente intento sale al momento.

## 4. Predicción

Media de 3 ejecuciones por versión y carga. Búsquedas que empiezan durante los 10 s del fallo.

| Medida | 2 clientes, antes | 2 clientes, después | 8 clientes, antes | 8 clientes, después |
|---|---|---|---|---|
| **Gateways sanos: búsquedas de 120 ms o más** | 5–12 % | **45–65 %** | 4–11 % | **10–20 %** |
| Gateways sanos: p50 | 40–55 ms | 125–145 ms | 45–60 ms | 45–70 ms |
| Gateways sanos: búsquedas respondidas | 215–270 | 125–145 | 820–1 000 | 740–900 |
| Gateways sanos: p99 | 150–210 ms | 150–210 ms | 150–210 ms | 150–210 ms |
| Gateway de n2: búsquedas de 120 ms o más | 40–55 % | ≥ 95 % | 20–40 % | 45–70 % |

En las dos versiones: 0 parciales por los gateways sanos, 0 respuestas fuera de plazo (G8) y 0
elecciones. Por el gateway de n2 puede haber alguna parcial (5 en la fase 2).

**Base de la predicción** (simulada, no medida): `python -m experiments.j3_08_slow_node_sim`, el
código real del gateway (router, sospecha y *hedge*) en tiempo virtual, con una cola por proceso de
almacenamiento y 3 o 3,5 ms por búsqueda de shard. Media y rango de 8 ejecuciones, por los gateways
sanos:

| Clientes | Variante | Búsquedas | De 120 ms o más (%) | p50 (ms) | p99 (ms) |
|---:|---|---:|---:|---:|---:|
| 2 | antes, 3 ms | 255 (250–261) | 7 (6–8) | 45 (42–46) | 170 (168–174) |
| 2 | antes, 3,5 ms | 233 (225–248) | 7 (6–8) | 49 (46–52) | 178 (171–187) |
| 2 | después, 3 ms | 134 (133–137) | 56 (55–57) | 136 (134–136) | 152 (151–154) |
| 2 | después, 3,5 ms | 134 (133–136) | 55 (54–56) | 137 (135–138) | 154 (153–155) |
| 8 | antes, 3 ms | 948 (918–967) | 5 (3–6) | 51 (50–52) | 180 (172–190) |
| 8 | antes, 3,5 ms | 853 (829–872) | 8 (7–9) | 58 (56–61) | 193 (175–208) |
| 8 | después, 3 ms | 880 (846–899) | 12 (11–13) | 53 (48–58) | 163 (159–169) |
| 8 | después, 3,5 ms | 769 (742–805) | 14 (12–15) | 64 (60–67) | 170 (165–173) |

**Qué está comprobado del modelo:** solo el "antes" con 8 clientes. `f2-rj12-netem-cluster` midió 954
búsquedas por los gateways sanos, un 6,8 % de 120 ms o más, p50 de 47,6 ms y p99 de 189 ms. Por el
gateway de n2 el modelo se queda corto (25 % frente al 34 % medido). Con 2 clientes, y con J3-08, no
hay ninguna medida.

**La predicción falla si**, por los gateways sanos y con 2 clientes:
- "después" queda por debajo del 25 % de búsquedas de 120 ms o más: el efecto no existe o es mucho
  menor;
- o "antes" pasa del 20 %: el modelo no describe el código entregado con poca carga.

**Criterio, fijado antes de medir.** Se suma al de j3-08-read-order; J3-08 se adopta tal cual solo si
cumple los dos. Con 2 y con 8 clientes, por los gateways sanos, la media de búsquedas de 120 ms o más
no sube más de **5 puntos** respecto a "antes". Si sube más, J3-08 no se adopta solo: antes se
corrige la sospecha y se repiten las dos medidas.

## 5. Configuración

- La de j3-08-read-order: `deploy/native/config.native.yaml` (S = 8, RF = 5, `attempt` 120 ms,
  sospecha de 2 s), imagen `Dockerfile.offline` y los mismos paquetes en las dos versiones.
- **El generador de carga es el de `v2-native` en las dos**, para que solo cambie `src/`. El guion
  rechaza un árbol con otro runner. Por eso "después" es `1b165fe` y no un commit posterior.

## 6. Disparo

```
git worktree add ../dvs-v2-native v2-native
git worktree add ../dvs-j3-08 1b165fe
STEP=slow experiments/j3_08_read_order.sh before ../dvs-v2-native
STEP=slow experiments/j3_08_read_order.sh after ../dvs-j3-08
```

Cada tanda: 180 s de calentamiento y 3 ejecuciones con 2 clientes y 3 con 8, alternadas, cada una con
un clúster nuevo y volúmenes vacíos. Unos 16 minutos por tanda.

## 7. Evidencia

- `before/` y `after/`: una carpeta por ejecución, archivada como las de la fase 2 (`run.json`,
  `faults.jsonl`, historiales y logs), con `commit.txt`, `config.native.yaml` y el registro del
  anfitrión.
- `summary.json` de cada tanda y `comparison.md` (`python -m experiments.j3_08_read_order`).

Una ejecución no cuenta si el fallo no se aplicó o no se retiró, o si la carga terminó antes que él;
la tabla lo dice. Si tiene elecciones o un ritmo de interrupciones anómalo, se investiga, y si fue el
anfitrión se repite y se declara.

## 8. Resultado

Pendiente.

## 9. Conclusión

Pendiente.

## 10. Incertidumbre

Pendiente.
