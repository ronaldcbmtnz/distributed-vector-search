# Revisión de J-16: respuestas de un nodo contadas como de otro

| Campo | Contenido |
|---|---|
| Escenario | F1/F2: `docker kill` de dos nodos a la vez (n2 y, 50 ms después, n1) durante 35 s de escrituras con 8 clientes del SDK; los dos vuelven con `docker start` |
| Afirmación | Las dos réplicas reiniciadas se ponen al día solas (REQ-7.4) y nada confirmado se pierde (REQ-7.3) |
| Encontrado por | `experiments/campaign_f2.sh f2-e1-leader-follower`: el inyector esperó 180 s a un nodo sano y falló |
| Observado (sin el arreglo) | En 4 de 8 ejecuciones, alguna réplica de n2 no volvía a estar lista: su líder le mandaba `AppendEntries` en bucle (~1200 por segundo) y ella los rechazaba siempre en el mismo índice |
| Causa | El líder anotaba como `matchIndex` de n2 entradas que n2 nunca tuvo. Copiando los volúmenes con los nodos caídos (`evidence.json`): en los tres shards atascados, n2 tenía 1128/970/948 registros sin cola rota, el líder le atribuía 1129/971/949 y n1 tenía 1129/973/951. Al reiniciar, Docker dio a cada contenedor la IP vieja del otro, y el canal gRPC del líder hacia `n2:7000` llegó a n1, que contestaba. Mismo mecanismo: una copia o un voto contados dos veces (escritura confirmada sin mayoría real, o dos líderes en un término) |
| Arreglo | Toda llamada interna nombra su destino (cabecera gRPC `dvs-to`, A3); el nodo que no es el destino la rechaza (`FAILED_PRECONDITION`) y quien llama rehace el canal, que vuelve a resolver el nombre. REQ-4.8 de la spec 004 |
| Resultado (con el arreglo) | 6 de 6 ejecuciones sin réplicas atascadas y 0 violaciones del checker (~25 000 escrituras confirmadas cada una); en todas aparecen de 2 a 6 `raft.peer_misaddressed`: el cruce de IP pasa siempre, y ya no tiene efecto. `f2-e1-leader-follower`, repetida, termina con 0 violaciones |
| Tests | `tests/unit/native/node/test_node_grpc.py::test_a_reply_from_the_wrong_node_is_never_counted` y `::test_raft_service_checks_its_caller` (fallan sin el arreglo) |
| Incertidumbre | El cruce depende del orden en que Docker reasigna las IP libres; la prueba sintética del test lo provoca siempre |

Reproducir: `sg docker -c "experiments/results/f2/f2-review-misaddressed/repro.sh f2-repro"` (usa
`Dockerfile.offline`; ~70 s por ejecución) y, con un nodo atascado, `inspect_log.py /data/sN`
dentro del contenedor para leer su log sin modificarlo.
