# Comparación Ray / nativo

> 🟡 **Parcial.** Está hecho lo que se lee en el código: complejidad, mecanismos, dependencias y
> garantías. Faltan las medidas (arranque, velocidad y recursos), que esperan a la ejecución oficial,
> y las filas de fallos y recuperación, que son de R3-12.
>
> No se exige que la versión nativa supere a Ray.

## Qué se compara

Las dos versiones ofrecen el mismo servicio: la misma API, el mismo SDK, los mismos tests de contrato
y el mismo código para buscar, repartir la consulta y unir los resultados. Cambia lo que hay debajo.

| | Con Ray (Fase 1) | Nativa (Fase 2) |
|---|---|---|
| Contenedores | 5: un nodo principal, 3 trabajadores y un gateway | 5 nodos iguales, cada uno con almacenamiento y gateway |
| Shards y copias | 4 shards, 3 copias | 8 shards, 5 copias |
| Una escritura se confirma con | 2 copias en memoria | 3 copias en disco |
| Quién lidera un shard | Un primario fijo | Un líder elegido con Raft |

Como la configuración es distinta, comparar solo las dos versiones entregadas no diría a qué se debe
cada diferencia. Por eso se mide también un **control**: la nativa con 4 shards y un solo gateway,
como Ray. El método, la carga y la predicción están en el
[registro de J3-10](../../experiments/results/f3/j3-10-ray-native/record.md).

## Dimensiones

| Dimensión | Con Ray | Nativa | Cómo se midió |
|---|---|---|---|
| Complejidad de implementación | 865 líneas propias | 3473 líneas propias | `python -m tools.loc` ([detalle](#complejidad-quién-hace-cada-trabajo)) |
| Mecanismos explícitos | De 9: 3 nuestros, 4 de Ray y 2 que no existen | Los 9 nuestros, sobre gRPC | [Detalle](#mecanismos-explícitos) |
| Dependencias | 178 paquetes de Python en la imagen | 26 | `constraints-image.txt` de cada despliegue |
| Arranque | _(J3-10, ejecución oficial)_ | | `experiments.compare_f1_f2` |
| Respuestas por segundo | _(ídem)_ | | Ídem: E2 y W2, con 1 y 8 clientes |
| p50 / p95 / p99 | _(ídem)_ | | Ídem |
| Recursos (CPU, memoria, disco) | _(ídem)_ | | Ídem, con los contadores del núcleo |
| Tiempo de recuperación | _(R3-12)_ | | |
| Comportamiento ante fallos | _(R3-12)_ | | |
| Complejidad operacional y depuración | Más piezas ajenas que entender | Más piezas propias que mantener | [Detalle](#operar-y-depurar) |
| Garantías | Sin tolerancia a la caída del primario | Tolera 2 nodos caídos | [Detalle](#garantías-que-tiene-una-y-no-la-otra) |

## Complejidad: quién hace cada trabajo

Contar solo las líneas haría parecer que Ray sale gratis. Lo que hace Ray también se ejecuta, se
configura y falla; solo que no está en nuestros ficheros. Por eso se cuenta **por trabajo**: quién lo
hace en cada versión y con cuántas líneas nuestras. Una línea cuenta si tiene código, sin comentarios,
documentación ni líneas en blanco, y va a un solo trabajo. Contado el 2026-12-27, antes de J3-08.

| Trabajo | Con Ray: quién lo hace | Líneas | Nativa: quién lo hace | Líneas |
|---|---|---:|---|---:|
| Colocar las réplicas y arrancar | Ray (grupos de colocación, actores con nombre) y nuestro `Catalog` | 208 | Nosotros: configuración estática, la misma en los 5 nodos | 314 |
| Mantener vivos los procesos y saber si están sanos | Ray (`raylet`, `ray health-check`) y Docker | 35 | Nosotros (supervisor y sonda) y Docker | 226 |
| Detectar que cayó el líder, elegir otro y encontrarlo | **Nadie**: el primario es fijo | 0 | Nosotros: elección de Raft y seguimiento de líderes en el gateway | 252 |
| Ordenar, replicar y confirmar cada escritura | Nosotros: `seq` del primario y reenvío a los backups (Ray no ordena ni reenvía) | 211 | Nosotros: log de Raft con mayoría | 510 |
| Guardar en disco y recuperar tras una caída | **Nadie**: el estado vive en memoria | 0 | Nosotros: log con `fsync` antes de confirmar | 230 |
| Hablar entre procesos: formato, plazos, cancelación y errores | Ray (llamadas a actores, serialización) y nuestro adaptador | 117 | gRPC, y nosotros el formato, los errores y los redireccionamientos | 1038 |
| Servir en la réplica: turno de acceso, deduplicar, aplicar y leer | Ray (bucle del actor) y nosotros | 192 | Nosotros: cola acotada, un hilo de disco y lecturas con tres niveles | 663 |
| Provocar fallos en los experimentos | Nosotros | 102 | Nosotros | 158 |
| Dobles de prueba que viven junto al código | — | 0 | Nosotros: disco y red en memoria para los tests de Raft | 82 |
| **Total propio de la versión** | | **865** | | **3473** |

| Código común a las dos versiones | Líneas |
|---|---:|
| API REST, permisos y límites | 477 |
| Coordinador: reparto, unión de resultados, segunda petición y parciales | 648 |
| Núcleo: índice, filtros, validación y deduplicación | 635 |
| SDK del cliente | 1439 |
| Configuración y logs | 330 |
| **Total común** | **3529** |

Generado por `protoc` para la nativa, que no se escribe ni se mantiene: 486.

Tres lecturas:

1. **La nativa tiene 4 veces más código propio.** No es más pequeña: es el precio de quitar Ray.
2. **Algo más de la mitad de la diferencia está en dos trabajos:** hablar entre procesos y servir en la
   réplica. El primero es el coste directo de quitar Ray. El segundo lo es en parte: también conduce
   Raft (guardar, enviar, aplicar y responder en el orden correcto).
3. **Otra parte no sustituye a nada, porque Ray no lo hacía:** elegir otro líder y guardar en disco
   (482 líneas). Con Ray habría que escribirlo igual para tener las mismas garantías.

En la versión de Ray también es nuestro lo que más importa a la corrección, el orden y la confirmación
de las escrituras: Ray no ordena las llamadas a un actor asíncrono ni reenvía las que se pierden
([sonda de semántica](../fase1_ray/03_mapa_dependencias_middleware.md)).

## Mecanismos explícitos

| Mecanismo | Con Ray | Nativa |
|---|---|---|
| Llamada remota y su formato | Ray: método de actor, pickle | gRPC con un contrato versionado en `internal.proto` |
| Directorio: dónde está cada réplica | Ray: actores con nombre en el nodo principal | Configuración estática, igual en todos los nodos |
| Colocar las copias en nodos distintos | Ray: grupos de colocación | Fijo: cada nodo tiene una copia de cada shard |
| Reiniciar un proceso muerto | Ray, con el estado vacío; por defecto está desactivado | Supervisor propio; el estado vuelve del disco |
| Orden y confirmación de las escrituras | Nuestro: número de secuencia del primario, 2 de 3 copias | Nuestro: log de Raft, 3 de 5 copias |
| Elegir otro líder | No existe | Raft: términos, votos y renuncia sin mayoría |
| Guardar en disco | No existe | Log con `fsync` antes de confirmar |
| Repetir una escritura sin aplicarla dos veces | Nuestro, el mismo código | Nuestro; además, la tabla se recupera del log |
| Plazos, segunda petición y respuestas parciales | Nuestro, el mismo código | Nuestro, el mismo código |

De los 9, los dos últimos son comunes. De los 7 restantes, Ray da 4, uno es nuestro y 2 no existen.

## Dependencias

- **Paquetes de Python en la imagen:** 178 con Ray y 26 en la nativa. La de Ray parte de la imagen
  oficial, que trae paquetes que no usamos, como los de almacenamiento en la nube; no se han recortado.
- **Servicios de los que depende el gateway:** con Ray, el nodo principal (directorio, proxy de *Ray
  Client* y nuestro `Catalog`). En la nativa, ninguno: el gateway habla directamente con los nodos.
- **Versiones que tienen que casar:** con Ray 2.60.1 y gRPC 1.85.4, cerca de 1 de cada 4 conexiones
  cortas de *Ray Client* se quedaba colgada 30 s. Se evita con una variable de entorno en el Compose.

## Garantías que tiene una y no la otra

Las que se definen en el [contrato](../fase1_ray/01_contrato_api.md) como comunes lo son: repetir una
escritura no la aplica dos veces, el vector y sus metadatos se ven juntos, hay un orden por shard, los
tres niveles de lectura prometen lo mismo, la respuesta cumple el plazo y un resultado incompleto va
marcado.

| Situación | Con Ray | Nativa |
|---|---|---|
| Cae el primario de un shard | Sus escrituras se rechazan hasta volver a crear el clúster; `eventual` sigue con las otras copias | Se elige otro líder y las escrituras vuelven |
| Caen 2 de los nodos con datos a la vez | Hay lecturas, y ninguna escritura: queda 1 copia de 3 | Hay lecturas y escrituras: quedan 3 copias de 5 |
| Se apaga todo y se vuelve a encender | Se pierden todos los datos | Se conserva todo lo confirmado |
| Cae el gateway | No hay servicio | Quedan 4, y el SDK cambia solo |
| Cae el nodo principal | El gateway pierde el clúster | No existe ese papel: los 5 nodos son iguales |
| Se añaden nodos para que quepan más datos | Ray sabe colocar 3 copias entre más nodos (no se probó) | **No se puede:** cada nodo guarda todos los shards |

La última fila es a favor de Ray. La nativa simplificó la colocación hasta quitarla: añadir nodos da
más copias, pero no más espacio. Con los datos de este problema no hace falta; con muchos más, sí.

## Operar y depurar

- **Con Ray** hay panel, logs de cada proceso y reinicio sin escribir nada. A cambio, tres costes no se
  veían en el código y aparecieron solo al desplegar en varios nodos y provocar fallos: una consulta al
  directorio que congelaba el gateway, un actor de control que Ray colocó en un trabajador y murió con
  él, y el proxy de *Ray Client*
  ([observaciones](../fase1_ray/03_mapa_dependencias_middleware.md#observaciones-del-experimento)).
- **En la nativa** cada fallo se explica con ficheros nuestros: los logs llevan término, posición e
  identificadores, y hay sondas y un comprobador de historias. A cambio, todo ese código hay que
  probarlo y mantenerlo.

## Conclusión

_(Pendiente de las medidas y de R3-12.)_ Lo que ya se puede afirmar:

- **La nativa no es más pequeña: es más explícita.** Tiene 4 veces más código propio, y a cambio
  todos los mecanismos distribuidos están en ficheros que podemos leer, probar y explicar.
- **Es más pequeña en lo que arrastra**, 26 paquetes en vez de 178, porque omite lo que el problema no
  necesita: un planificador general, un almacén de objetos, autoescalado y colocación dinámica.
- **Es más fuerte en durabilidad y en fallos**, pero eso no se debe a quitar Ray, sino a añadir Raft y
  disco. Con Ray se podría haber hecho lo mismo, y habría sido también código nuestro.
