# Despliegue Ray de Fase 1

El archivo `docker-compose.yml` levanta un clúster Ray local con un head, tres workers y un
gateway HTTP. La imagen usa `rayproject/ray:2.60.1-py312-cpu`, la misma versión de Ray y Python
que declara `pyproject.toml`; la imagen instala `.[ray]` y un SDK OpenTelemetry compatible con
FastAPI, y ejecuta `pip check` durante el build para rechazar dependencias inconsistentes.
Todas las versiones quedan fijadas por `constraints-image.txt`, capturado de la imagen
verificada: reconstruir da exactamente las mismas versiones (el entorno de desarrollo hace lo
mismo con `constraints/dev.txt` en `make install`).

## Arranque y apagado

Desde la raíz del repositorio, con Docker Engine y Docker Compose disponibles:

```sh
make up-ray
make down-ray
```

`make up-ray` construye la imagen, espera a que head y workers estén saludables, espera la salud
HTTP del gateway y muestra `ray status`. Además, una consulta al estado de Ray comprueba que hay
exactamente cuatro nodos vivos antes de terminar correctamente. El gateway se conecta al servidor
Ray Client del head (`DVS_RAY_ADDRESS=ray://ray-head:10001`); no ejecuta `ray start` ni agrega un
quinto nodo.
Por eso el clúster tiene cuatro nodos Ray (head + tres workers), que es lo que comprueba `make up-ray`.

Los servicios publican el gateway en `http://127.0.0.1:8080` por defecto, y el dashboard del head en
`http://127.0.0.1:8265`, **solo en la interfaz de loopback**. El dashboard acepta envíos de jobs
sin autenticación: publicado en todas las interfaces, cualquiera en la red local podría ejecutar
código en el clúster. Los puertos GCS `6379` y Ray Client `10001` quedan disponibles solo dentro
de la red Docker.

`fault_injection.enabled: true` en `config.ray.yaml` habilita los ganchos `delay` y `clear`, que
usan los experimentos. Solo son accesibles a quien ya tiene acceso al clúster Ray, y ese acceso
ya permite ejecutar código arbitrario, así que no añaden superficie de ataque. Fuera de los
experimentos puede ponerse a `false`.
Los cuatro procesos Ray usan `shm_size: 2gb`; los tres workers reciben `NET_ADMIN` para los
escenarios de red que usan `tc netem`.

## Configuración y evidencia

- El gateway monta `config.ray.yaml` en solo lectura como `DVS_CONFIG`.
- Los servicios comparten el directorio local `runs/` en `/runs`.
- `DVS_RUN_ID` selecciona el subdirectorio de la ejecución; por defecto es `compose`.
- La configuración incluida trae claves de desarrollo. No se deben usar fuera del entorno local.
- No se monta estado de Ray en disco: la configuración F1 es en memoria y no promete failover ni
  persistencia de escrituras.

## Red lenta: imagen alternativa sin descargar la base de Ray

La imagen oficial parte de `rayproject/ray` (~1 GB). Con una conexión lenta se puede construir la
misma imagen (mismo tag, Ray 2.60.1, Python 3.12) a partir de `python:3.12-slim` (~45 MB) y de los
paquetes ya instalados en el `.venv` local (`make install`):

```bash
DVS_DOCKERFILE=deploy/ray/Dockerfile.offline make up-ray
```

`Dockerfile.offline` copia `.venv/lib/python3.12/site-packages`, instala `iproute2` (para `tc`) y
`procps` (para `kill`), y comprueba la versión de Ray al construir. La de referencia para una
máquina limpia sigue siendo `Dockerfile`.

## Variables del Compose

| Variable | Por defecto | Para qué |
|---|---|---|
| `DVS_RUN_ID` | `compose` | Subdirectorio de `runs/` donde escriben los logs JSON de todos los procesos |
| `DVS_GATEWAY_PORT` | `8080` | Puerto del gateway en el anfitrión |
| `DVS_GATEWAY_BIND` | `127.0.0.1` | Interfaz del anfitrión donde se publica el gateway (`0.0.0.0` para exponerlo) |
| `DVS_DOCKERFILE` | `deploy/ray/Dockerfile` | `deploy/ray/Dockerfile.offline` en redes lentas |
| `DVS_ACTORS_MAX_RESTARTS` | (la del YAML, `0`) | E1 con reinicios de actores, p. ej. `3`, sin tocar la configuración |

`GRPC_POLL_STRATEGY=poll` va fijo en todos los servicios. El proxy de Ray Client del head hace
`fork()` de un servidor por cliente con hilos de gRPC activos. Con la imagen offline (gRPC
1.85.4, la del `.venv`) y el poller por defecto (`epoll1`), aproximadamente 1 de cada 4
servidores hijos abortaba (`Check failed: next_worker->state == KICKED`) y ese cliente quedaba
colgado 30 s. Afectaba a cada invocación de la CLI de fallos (`docker compose exec gateway
python -m dvs.ray_impl.faults ...`). Con la imagen oficial (gRPC 1.75.0) no se reprodujo en 16
conexiones; el ajuste se mantiene porque es inocuo y protege las dos imágenes.

## Verificación de las dos imágenes (2026-11-28)

| | `Dockerfile` (oficial) | `Dockerfile.offline` |
|---|---|---|
| Base | `rayproject/ray:2.60.1-py312-cpu` | `python:3.12-slim` + `site-packages` del `.venv` |
| Ray / Python | 2.60.1 / 3.12.16 | 2.60.1 / 3.12.3 (el del anfitrión) |
| gRPC / NumPy / FastAPI | 1.75.0 / 2.5.5 / 0.165.0 | 1.85.4 / 2.5.5 / 0.165.0 |
| `make up-ray` (4 nodos, 12 réplicas listas, 3 nodos por shard) | ✅ | ✅ |
| Tests de contrato (7) y de fallos (2) | ✅ | ✅ |
| Campaña F1 | 9 ejecuciones, commit limpio `050ed9f` (`experiments/results/f1/`, la evidencia del informe) | 9 ejecuciones antes de las correcciones de la revisión externa (no archivadas) |
| Funciona en | Cualquier máquina con Docker | Solo Linux x86-64 con el `.venv` instalado (`make install`) |

La oficial es la de referencia; la offline solo evita descargar la base con una red lenta.

El actor `Catalog` (dueño del mapa de shards) se fija al nodo head (recurso
`node:__internal_head__`), que el gateway ya necesita para GCS y Ray Client. En un worker, matar
ese worker mataba el `Catalog` y el gateway respondía 500. Además, el gateway sigue sirviendo con
el último mapa conocido si el `Catalog` no responde.

## Comandos útiles

Para cambiar el identificador de ejecución en PowerShell:

```powershell
$env:DVS_RUN_ID = "t118-local"
make up-ray
```

Si el puerto local 8080 ya está ocupado, se puede elegir otro puerto anfitrión (el puerto dentro
del contenedor sigue siendo 8080):

```powershell
$env:DVS_GATEWAY_PORT = "8081"
make up-ray
```

En bash basta con anteponer la variable: `DVS_RUN_ID=t118-local make up-ray`.

Comprobaciones manuales útiles:

```sh
docker compose -f deploy/ray/docker-compose.yml ps
docker compose -f deploy/ray/docker-compose.yml exec ray-head ray status --address=127.0.0.1:6379
curl http://127.0.0.1:8080/v1/health
```

Para ejecutar las pruebas HTTP contra el gateway, establece `DVS_BASE_URL` y `DVS_API_KEY` y
ejecuta `make test-contract`. La suite no depende de Ray ni inspecciona nombres o cantidad de
shards.
