# J3-10 — Ray y nativa con la misma carga: registro del experimento

> **Predicción de Josué, escrita el 2026-12-27, antes de ver ningún resultado de esta herramienta y
> commiteada antes de la primera ejecución oficial.** Los campos 8–10 (resultado, conclusión e
> incertidumbre) se rellenan al revisar la evidencia.

## 1. Escenario

**F0, sin fallos**, en tres sistemas, cada uno solo en la misma máquina y el mismo día:

| Sistema | Shards | Copias | Gateways | Para qué |
|---|---:|---:|---:|---|
| Ray (Fase 1) | 4 | 3 | 1 | Tal como se entregó |
| Nativa (Fase 2) | 8 | 5 | 5 | Tal como se entregó, más la decisión de J3-08 |
| Control: nativa 4×1 | 4 | 5 | 1 | Separar lo que se debe a la configuración de lo que se debe a quitar Ray |

El control conserva 5 copias porque la versión nativa exige una por nodo. Una búsqueda lee una sola
copia de cada shard, así que esto no la cambia. Una escritura sí: la confirman 3 de 5, no 2 de 3.

Los fallos no se miden aquí: son las filas de R3-12.

## 2. Workload

5 000 vectores (d = 128, semilla 20261125, los de la campaña de la Fase 1) y 1 000 búsquedas
`eventual` por carga (k = 10, plazo 300 ms), con el mismo SDK, en bucle cerrado y sin reintentos:
- **solo búsquedas** (E2);
- **80 % búsquedas y 20 % escrituras** (W2, la mezcla de E1).

Cada una con **1 cliente** (lo que cuesta una operación, sin colas) y con **8** (lo que midió la Fase
1). Tres rondas, cada sistema desde cero en cada una y con el orden rotado.

## 3. Afirmación

1. **Sustituir Ray no cuesta rendimiento de forma apreciable**, aunque la versión nativa hace más
   trabajo: confirma cada escritura en 3 discos, y la de Ray en 2 memorias.
2. **Lo que se ahorra al quitar Ray es memoria, dependencias y tiempo de arranque, no CPU.**
3. **La diferencia entre las dos versiones viene sobre todo de la configuración** (cuántos shards y
   cuántos gateways): el control lo separa.

## 4. Predicción

Mediana de las 3 rondas, como cociente **respecto a Ray**. Se predicen cocientes porque la velocidad
de la máquina cambia los valores absolutos de los tres sistemas a la vez.

| Medida | Nativa | Control 4×1 |
|---|---|---|
| Primera búsqueda completa tras arrancar | ≤ 0,4 | ≤ 0,4 |
| Memoria en reposo, todos los contenedores | ≤ 0,5 | ≤ 0,5 |
| CPU en reposo | **≥ 1,5: gasta más** | ≥ 1, y menos que la nativa |
| p50 de búsqueda, 1 cliente | 1,0–1,8 | 0,6–1,0 |
| p50 de búsqueda, 8 clientes | 0,8–1,3 | 0,8–1,3 |
| Búsquedas por segundo, 8 clientes | 0,8–1,3 | 0,7–1,2 |
| CPU por búsqueda, sin el reposo, 1 cliente | 1,2–2,5 | 0,6–1,2 |
| p50 de escritura en la mezcla, 1 cliente | 1,0–2,5 | 1,0–2,5 |
| p50 de escritura en la mezcla, 8 clientes | 0,6–1,3 | 0,6–1,5 |

Y en los tres sistemas: 0 errores, 0 parciales, recall 1 y 0 elecciones.

**Base de la predicción:**
- **Búsqueda con 8 clientes.** Ya medido por separado, con los mismos datos y clientes: p50 de 38 ms y
  181/s en `f1-e2-base`; en la nativa, p50 de 37–44 ms en RJ-05, RJ-07, RJ-14 y la revisión de la Fase
  2, que además escribían y tenían fallos.
- **1 cliente.** Sin colas domina el número de llamadas: la nativa hace 8 por búsqueda y Ray 4. Cada
  llamada nativa cuesta 2–3,5 ms (RJ-04h). Las de Ray pasan por el proxy de *Ray Client*, que está en
  el nodo principal; el control hace 4 sin proxy, y por eso debe ganar.
- **Escritura.** Con 8 clientes, p50 26 ms en `f1-e1-norestart` y 15–33 ms en la nativa. Con 1
  cliente no se comparten los `fsync` y se nota el disco.
- **CPU en reposo.** La nativa gastaba ~22 % de un núcleo por contenedor (RJ-04): 8 grupos de Raft
  por nodo, con un tick cada 50 ms, y el sondeo de estado. El control tiene la mitad de grupos. Esa
  medida incluía las sondas de salud de Docker, que arrancan un Python nuevo en cada nodo cada 5 s
  (cada 20 s en los trabajadores de Ray): aquí se dan aparte.
- **Memoria.** Ray mantiene en cada nodo su gestor, sus agentes, el panel y un proceso por réplica;
  la nativa, dos procesos por nodo y el supervisor.
- **Arranque.** Compose no arranca el gateway de Ray hasta que el nodo principal y los tres
  trabajadores pasan su sonda, que se consulta cada 10–20 s. En la nativa los nodos arrancan a la vez
  y esperan una elección (1–2 s).

**La predicción falla si:**
- el p50 de búsqueda de la nativa con 8 clientes supera 1,5 veces el de Ray: quitar Ray sí costaría
  rendimiento (cae la afirmación 1);
- la nativa no baja de 0,7 en memoria (cae la afirmación 2);
- el control no queda por debajo de la nativa en p50 con 1 cliente: la diferencia no vendría del
  número de shards (cae la afirmación 3).

## 5. Configuración

- `deploy/ray/config.ray.yaml` y `deploy/native/config.native.yaml`, tal como están versionados. El
  control solo cambia `cluster.num_shards` a 4, y sus clientes usan un gateway.
- Plazos iguales en las dos: búsqueda 300 ms, intento 120 ms (luego, el *hedge*), escritura 2 000 ms.
- La herramienta construye las imágenes oficiales (`Dockerfile`, no `Dockerfile.offline`) y comprueba,
  contenedor por contenedor, que el código que ejecutan es el de este commit.

## 6. Disparo

En Linux (o WSL), con el árbol limpio, sin otros contenedores en marcha y con el portátil enchufado:

```
python -m experiments.compare_f1_f2 run
python -m experiments.compare_f1_f2 archive runs/compare-<fecha>
```

## 7. Evidencia

- `compare.json`: todo lo medido, por ronda, sistema y carga, con el commit y el registro del
  anfitrión.
- `report.md`: la tabla, con la mediana y el rango de las rondas, y los avisos.
- `latencies.csv.gz`: la latencia de cada operación.

La CPU se lee de los contadores del núcleo (cgroup) antes y después de cada carga. A la de cada
operación se le descuenta lo que el sistema gasta en reposo; si no, el más lento saldría peor dos
veces, porque cada operación cargaría con más segundos de reposo. La memoria es la que no se puede
descartar (privada y compartida), sin la caché de ficheros. Una ejecución con avisos no se descarta:
se declara. Los ensayos previos (sin valor de evidencia) solo sirvieron para probar la herramienta y
fijar cómo se mide el reposo; la predicción no se cambió con ellos. Si el aviso es que el generador de carga estaba saturado (0,7 núcleos o más), la fila de
respuestas por segundo no se usa.

## 8. Resultado

Pendiente.

## 9. Conclusión

Pendiente. Se copia a `docs/fase3_verificacion/03_comparacion_ray_nativo.md`.

## 10. Incertidumbre

Conocida antes de medir:
- **Todo en una máquina:** los contenedores y el generador de carga se reparten los mismos núcleos, y
  la red entre nodos es la de Docker. Con máquinas separadas, las 8 llamadas de la nativa costarían
  más de lo que aquí se ve.
- **Con 5 000 vectores se mide sobre todo la coordinación:** recorrer los vectores cuesta poco. Con
  más datos pesa más el índice, que es el mismo código en las dos versiones.
- **El arranque de Ray incluye las sondas de Compose**, que son una decisión nuestra y no de Ray. Por
  eso se da aparte cuánto pasa entre el primer contenedor y el último.
- El número de copias del control no es el de Ray (§1).
