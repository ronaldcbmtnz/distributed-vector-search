Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.213 |
| Mueren n1, n5, n4 (SIGKILL) | [0.0, 0.034, 0.041] |
| Docker termina de desmontar los contenedores (`die`) | [0.76, 0.992, 1.181] |
| Primera escritura que falla | empezó a 0.234 s: transport_error |
| Pre-voto en s3 | 1.627 |
| Elección en s3 | 19.672 |
| Líder nuevo de s3 | n3 (término 2) a 19.714 s |
| Gateways que aprenden el líder nuevo | n1 21.003 s, n2 19.861 s, n3 19.861 s, n4 19.959 s, n5 20.424 s |
| Primera escritura comprometida en s3 (`write.committed`) | n3, término 2, seq 159, a 19.909 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.068 s / 19.994 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 19.901 s, respondida a 20.009 s |
| Vuelven los contenedores (`start` de Docker) | [16.924, 17.638, 18.466] |
| Proceso storage arrancado (log leído del disco) | n1: 20.176 s, 193 entradas en 48.8 ms; n5: 19.364 s, 193 entradas en 93.2 ms; n4: 18.52 s, 193 entradas en 87.0 ms |
| Todas sus réplicas listas otra vez | 20.713 |

Hueco de escrituras: sonda 20.062 s (fallos {'unavailable': 196}); cliente con los 5 gateways 20.223 s.
Escrituras respondidas tras la primera muerte: 91, confirmadas 84, fallidas {'transport_error': 3, 'unavailable': 4} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 7, respondidas 7, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 7}, motivos de ausencia {}, errores {}.
