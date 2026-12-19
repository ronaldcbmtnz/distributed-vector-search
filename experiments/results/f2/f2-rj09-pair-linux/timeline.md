Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.212 |
| Mueren n3, n5 (SIGKILL) | [0.0, 0.002] |
| Docker termina de desmontar los contenedores (`die`) | [0.186, 0.269] |
| Primera escritura que falla | empezó a 0.027 s: transport_error |
| Pre-voto en s3 | 0.966 |
| Elección en s3 | 1.141 |
| Líder nuevo de s3 | n1 (término 2) a 1.145 s |
| Gateways que aprenden el líder nuevo | n1 1.554 s, n2 1.23 s, n3 16.904 s, n4 1.309 s, n5 16.729 s |
| Primera escritura comprometida en s3 (`write.committed`) | n1, término 2, seq 129, a 1.296 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.088 s / 1.615 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 1.304 s, respondida a 1.315 s |
| Vuelven los contenedores (`start` de Docker) | [15.467, 15.685] |
| Proceso storage arrancado (log leído del disco) | n3: 16.418 s, 163 entradas en 12.1 ms; n5: 16.238 s, 163 entradas en 13.5 ms |
| Todas sus réplicas listas otra vez | 18.072 |

Hueco de escrituras: sonda 1.703 s (fallos {'unavailable': 15}); cliente con los 5 gateways 1.527 s.
Escrituras respondidas tras la primera muerte: 115, confirmadas 110, fallidas {'transport_error': 1, 'unavailable': 4} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 5, respondidas 5, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 5}, motivos de ausencia {}, errores {}.
