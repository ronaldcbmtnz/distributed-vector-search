Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.119 |
| Mueren n3, n5, n4 (SIGKILL) | [0.0, 0.0, 0.0] |
| Docker termina de desmontar los contenedores (`die`) | [0.186, 0.228, 0.28] |
| Primera escritura que falla | empezó a 0.124 s: transport_error |
| Pre-voto en s3 | 0.991 |
| Elección en s3 | 16.882 |
| Líder nuevo de s3 | n2 (término 2) a 16.886 s |
| Gateways que aprenden el líder nuevo | n1 17.143 s, n2 16.898 s, n3 17.001 s, n4 17.194 s, n5 17.318 s |
| Primera escritura comprometida en s3 (`write.committed`) | n2, término 2, seq 127, a 16.922 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.071 s / 17.167 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 16.757 s, respondida a 16.942 s |
| Vuelven los contenedores (`start` de Docker) | [15.404, 15.571, 15.767] |
| Proceso storage arrancado (log leído del disco) | n3: 16.204 s, 161 entradas en 12.2 ms; n5: 16.044 s, 161 entradas en 6.0 ms; n4: 15.904 s, 161 entradas en 38.5 ms |
| Todas sus réplicas listas otra vez | 17.085 |

Hueco de escrituras: sonda 17.238 s (fallos {'unavailable': 171}); cliente con los 5 gateways 17.06 s.
Escrituras respondidas tras la primera muerte: 110, confirmadas 45, fallidas {'transport_error': 2, 'unavailable': 63} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 65, respondidas 65, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 65}, motivos de ausencia {}, errores {}.
