# Códigos internos

El informe nombra algunas piezas con un código corto. Esta tabla dice qué es cada uno y dónde se
detalla dentro del repositorio; ninguno remite a material fuera de él.

## Garantías, decisiones y acuerdos

| Código | Qué es | Dónde |
|---|---|---|
| **G1–G10** | Garantías del contrato observable: G1 escritura confirmada no se pierde; G2 reintento seguro; G3 vector y metadatos juntos; G4 una historia por shard; G5 `eventual`; G6 `read_your_writes`; G7 `strong`; G8 plazo y parciales marcados; G9 top-k exacto; G10 sin snapshot global (no garantía) | §1.3 y [`../fase1_ray/01_contrato_api.md`](../fase1_ray/01_contrato_api.md) §5 |
| **D01–D19** | Decisiones de diseño: D01 particionado; D02 scatter-gather; D03 filtros dentro del shard; D04 índice exacto; D05 Raft por shard con RF = 5; D06 orden e identidad sin relojes; D07 idempotencia; D08 niveles de lectura; D09 degradación (plazo, *hedge*, parciales); D10 durabilidad; D11 descubrimiento y membresía; D12 un hilo de aplicación por réplica; D13 *backpressure*; D14 comunicación; D15 puntos de entrada sin estado; D16 seguridad; D17 observabilidad; D18 lenguaje; D19 despliegue | [`../00_introduccion.md`](../00_introduccion.md) §5 |
| **C1** | Ventana de failover acotada: durante una elección las escrituras del shard dan 503 reintentable; `T_FAILOVER` ≤ 10 s | §1.3, §3.4 |
| **C3** | Las colecciones se declaran en la configuración, sin catálogo dinámico | §6 |
| **C3-1**, **C3-2** | Pre-voto (una réplica aislada no sube su término) y *check quorum* (un líder sin mayoría renuncia solo) | §3.4 |
| **C4-1**, **C4-2** | Un error de disco detiene el proceso (salida 70); una réplica lista en la minoría sigue sirviendo `eventual` sin límite | §3.3, §3.5 |
| **A1–A10** | Acuerdos de interfaz entre las piezas: A1 topología, nombres y puertos; A2 configuración; A3 contrato gRPC interno; A4 semántica de las respuestas del nodo; A5 interfaz de persistencia; A6 arranque; A7 estado de administración; A8 logs; A9 ganchos de fallos; A10 propiedad de carpetas | [`../PLAN_FASE2.md`](../PLAN_FASE2.md) §2; versión de referencia en [`../interfaces_internas.md`](../interfaces_internas.md) §10–§15 |

## Tareas y experimentos

Los códigos de tarea remiten a [`../PLAN_FASE2.md`](../PLAN_FASE2.md), donde cada tarea cerrada
lleva su nota con lo decidido y lo medido. La evidencia está en
[`../../experiments/results/f2/`](../../experiments/results/f2/).

| Código | Qué se hizo | Evidencia principal |
|---|---|---|
| **R-15** | Integración con 5 procesos nodo reales en local: elección, `kill -9` del líder, reinicio desde disco, partición 2\|3 | `make test-native` (`tests/integration/native/`) |
| **R-16** | Rendimiento del nodo con 100 000 vectores: escritura, búsqueda, reinicio, memoria | `r16-perf/` (`make perf-native`) |
| **R-17…R-19** | Fichas §3.3–3.5, §5.1–5.2 y registro de decisiones | este informe |
| **J-07** | Snapshot local: descartado con justificación | §6, fila "Compactación del log" |
| **J-12** | SDK con failover entre los 5 gateways | `tests/unit/native/test_gateway_failover.py` |
| **J-15** | Checker de historias (G1–G7) | `experiments/history_checker.py` |
| **J-20** | Fichas §3.1, §3.2, §3.6, §3.7 y §3.9 | este informe |
| **RJ-01** | `kill -9` del storage del líder en el Compose con 4 escritores | `f2-rj01-kill9/` |
| **RJ-04** | Calibración de plazos y capacidad | `rj04-calibration/` |
| **RJ-05…RJ-07** | Un par de fallos por clase de §5.2; recuperación con 100 000 vectores; partición 2\|3 | `rj05-07-summary/` y `f2-rj05-*`, `f2-rj06-*`, `f2-rj07-*` |
| **RJ-08** | Traza real de §4 | `f2-rj08-trace/` |
| **RJ-09** | Par representativo y tres nodos (§5.3–5.5) | `f2-rj09-*` |
| **RJ-14** | Lecturas en los tres niveles con el fallo activo: caída del líder, dos nodos y partición 2\|3 | `rj14-reads/` y `f2-rj14-*` |
| Revisión de la fase | Reconexión de un nodo que vuelve (IP fijas), recuperación como rango, pausa de dos nodos, pérdida del 5 % y E3 contra la Fase 2 | `review-h2-reconnect/`, `review-final/`, `f2-review-e-*`, `f2-pause-pair/`, `f2-f4-loss5/`, `f2-e3/` |
| **E1, E3** | Experimentos de la Fase 1: carga mixta con caídas; lecturas y escrituras concurrentes sobre los mismos ids (G3) | [`../../experiments/results/f1/`](../../experiments/results/f1/) |

## Otros

- **F1** y **F2**, a secas, son la Fase 1 (con Ray) y la Fase 2 (nativa). **F5**, **F7**, **F16**
  y **F17** son escenarios del vocabulario común del curso (partición, heal, sobrecarga,
  amplificación por reintentos).
- **S** = número de shards (8); **RF** = réplicas por shard (5); **mayoría** = 3.
- **`T_FAILOVER`**: tiempo desde el fallo hasta que el shard afectado vuelve a aceptar escrituras.
