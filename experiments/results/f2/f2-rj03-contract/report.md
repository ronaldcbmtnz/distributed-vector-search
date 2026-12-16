# RJ-03a — Contrato sin cambios contra los 5 gateways del nodo real

- **Afirmación:** la suite de contrato de la Fase 1 (`tests/contract/`, sin tocar) pasa contra
  cada uno de los 5 gateways nativos con el nodo Raft real detrás (hito H4, parte sin fallos).
- **Configuración:** el mismo Compose de RJ-01, justo después de su ejecución (el clúster ya
  contenía sus datos; los tests usan ids propios). Imagen `Dockerfile.offline`, S = 8, RF = 5.
- **Orden:** `DVS_BASE_URL=http://127.0.0.1:808<i> make test-contract`, i = 1..5.
- **Resultado:** en los 5, **8 tests en verde y 2 saltados**. Los saltados son los `-m faults`
  (`DVS_FAULTS_EXPECT_PARTIAL=1`), que necesitan un shard indisponible preparado: quedan para
  RJ-03 completa (inyector de J-14, o `Admin.InjectDelay` directo como en R-15).
- **Evidencia:** `gateway-n1.txt` … `gateway-n5.txt` (salida de pytest).
