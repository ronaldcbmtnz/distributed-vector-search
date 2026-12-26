# Contrato de comportamiento y API

> ✅ **Congelado: versión 1.3, 2026-12-26** (v1 el 2026-11-28, v1.1 el 2026-11-29, v1.2 el 2026-12-19; cambios justificados en §6). Es el contrato observable que debe
> sobrevivir al rediseño: la Fase 2 lo implementa **sin cambios** y los tests de contrato
> (`tests/contract/`) se ejecutan igual contra las dos versiones. Un cambio posterior solo entra
> con justificación escrita en este historial y en el registro de decisiones. Es **idéntico**
> en la versión con Ray y en la nativa. No menciona actores, ObjectRefs ni nada del runtime: el
> cliente depende de *"almacenar vector"* y *"buscar"*, no de *"llamar al actor X"*.
>
> Las colecciones se definen por configuración de despliegue: la API no las crea ni las borra,
> pero todas las rutas ya llevan `/collections/{c}`.
>
> Cada colección usa una métrica fija:
> - **L2:** `distance` es la distancia euclídea.
> - **Coseno:** `distance` = 1 − cos. En las colecciones coseno se rechaza el vector nulo.
>
> La deduplicación por `request_id` no expira. Su ámbito es un vector: `(colección, id, request_id)`.

## 1. Conceptos

| Concepto | Definición observable |
|---|---|
| Colección | Conjunto de vectores con dimensión `dim` y métrica fijas. Es la unidad de permisos. |
| Vector | `id` (string elegido por el cliente, ≤ 128 bytes) + `vector` (`dim` floats finitos) + `metadata` (objeto JSON plano). |
| Metadatos | Claves string → valor `string \| number \| bool` o lista de esos tipos. Límites en §1.1. |
| Shard | Subconjunto fijo de la colección, determinado solo por el `id`. El cliente lo ve en tokens y en la información de cobertura. |
| Token de escritura | `{shard, seq}`: posición de la escritura en la historia de su shard. Se usa para `read_your_writes`. |
| `request_id` | Identificador de una escritura lógica **sobre un vector**, generado por el cliente: string no vacío de hasta 128 bytes (se recomienda un UUID). Obligatorio. Reintentar la misma escritura = mismo `id` y mismo `request_id`. Sobre otro `id` es otra escritura. |

### 1.1 Límites

Son parámetros de despliegue (`limits` en la configuración); estos son los valores por defecto.
Superarlos da `invalid_argument`.

| Límite | Valor |
|---|---|
| `k` | 1..100 (`K_MAX`) |
| `id` y `request_id` | ≤ 128 bytes UTF-8 |
| Metadatos | ≤ 4096 bytes en JSON, ≤ 32 claves, clave ≤ 64 caracteres, listas ≤ 32 elementos |
| Lote | ≤ 1000 elementos |
| Filtro | ≤ 16 cláusulas, `$in` ≤ 256 valores |
| `deadline_ms` | 50..5000, por defecto 300 |

## 2. Autenticación

Toda petición lleva la cabecera `Authorization: Bearer <api_key>`, salvo `/v1/health`. Cada
API key tiene permisos `read` y/o `write` por colección; las claves de administración, además,
pueden leer `/v1/admin/status`.

Orden de las comprobaciones, que determina qué error ve el cliente cuando hay varios problemas:

1. Credencial ausente o inválida → 401. Se mira antes de leer el cuerpo: sin clave no se puede hacer
   trabajar al gateway.
2. Cuerpo que no es JSON válido o no tiene la forma de la operación (campo obligatorio ausente,
   tipo incorrecto) → 400. Se detecta al leer la petición, antes de mirar la colección y el permiso.
3. Colección inexistente → 404.
4. Sin permiso sobre la colección → 403.
5. Rate limit por clave → 429.
6. Validación de los valores (dimensión, NaN/Inf, `k`, filtro, límites) → 400.
7. Admisión (capacidad del gateway) → 429.

## 3. Operaciones

### 3.1 Upsert — crear o reemplazar

```
PUT /v1/collections/{c}/vectors/{id}
{ "vector": [..], "metadata": {..}, "request_id": "uuid" }
→ 200 { "id": "..", "token": {"shard": 3, "seq": 1042}, "created": true|false }
```

### 3.2 Insert condicional — falla si existe

```
POST /v1/collections/{c}/vectors
{ "id": "..", "vector": [..], "metadata": {..}, "request_id": "uuid" }
→ 201 { "id": "..", "token": {..} }   |  409 already_exists
```

### 3.3 Update condicional — falla si no existe

```
PATCH /v1/collections/{c}/vectors/{id}
{ "vector"?: [..], "metadata"?: {..}, "request_id": "uuid" }
→ 200 { "id": "..", "token": {..} }   |  404 not_found
```

Si se envía `metadata`, reemplaza el objeto **completo** (no se fusiona por claves). Si no se
envía, se conservan los metadatos actuales. Lo mismo vale para `vector`.

### 3.4 Delete

```
DELETE /v1/collections/{c}/vectors/{id}?request_id=uuid
→ 200 { "id": "..", "token": {..}, "existed": true|false }
```

### 3.5 Get

```
GET /v1/collections/{c}/vectors/{id}?consistency=eventual|read_your_writes|strong&min_seq=1042
→ 200 { "id": "..", "vector": [..], "metadata": {..}, "seq": 1042, "applied_seq": 1050 }  |  404 not_found
```

`min_seq` solo aplica con `read_your_writes`: es el `seq` del token que devolvió la escritura
de ese id.

### 3.6 Lote de upserts

```
POST /v1/collections/{c}/vectors:batch
{ "items": [ {"id":"..","vector":[..],"metadata":{..},"request_id":"uuid"}, ... ] }
→ 200 { "results": [ {"id":"..","ok":true,"token":{..}} | {"id":"..","ok":false,"error":{..}} ] }
```

No es atómico entre elementos.

### 3.7 Búsqueda

```
POST /v1/collections/{c}/search
{
  "vector": [..],
  "k": 10,                                   // 1..K_MAX (100)
  "filter": { "lang": "es", "price": {"$gte": 10, "$lte": 100}, "tag": {"$in": ["a","b"]} },
  "consistency": "eventual" | "read_your_writes" | "strong",   // por defecto eventual
  "tokens": [ {"shard": 3, "seq": 1042} ],   // solo para read_your_writes; por shard cuenta el mayor seq; shard inexistente → 400
  "allow_partial": true,                     // por defecto true
  "deadline_ms": 300                         // 50..5000, por defecto 300
}
→ 200
{
  "query_id": "q-7f3a",
  "results": [ {"id": "..", "distance": 0.12, "metadata": {..}} ],
  "partial": false,
  "coverage": 1.0,
  "missing_shards": [],                      // [{ "shard": 3, "reason": "unreachable|unserved|stale" }]
  "consistency": "eventual",
  "shards": {
    "0": {"replica": "s0/r1", "status": "ok", "latency_ms": 18, "applied_seq": 1042},
    "3": {"replica": null, "status": "unreachable", "latency_ms": null, "applied_seq": null}
  }
}
```

`distance` sigue la métrica de la colección: euclídea en L2, `1 − cos` en coseno. Los
resultados van ordenados por `(distance, id)` ascendente.

**Lenguaje de filtros:**

- `{campo: valor}` → igualdad.
- `{campo: {"$in": [..]}}` → pertenencia.
- `{campo: {"$gte"|"$gt"|"$lte"|"$lt": n}}` → rango numérico.
- Varias claves se combinan con AND.
- Un campo-lista cumple la igualdad si **contiene** el valor.

### 3.8 Operación

```
GET /v1/health        → 200 { "status": "ok", "shards": S, "map_version": v }  |  503 mientras el servicio no está listo  (sin autenticación)
GET /v1/metrics       → 200 { latencias p50/p95/p99 por operación y por shard, contadores, lag de replicación }  (requiere una API key válida)
GET /v1/admin/status  → 200 { estado de cada réplica: rol, ready, applied_seq, commit_seq, nodo }  (requiere clave admin)
```

## 4. Errores

| Código HTTP | `error.code` | Cuándo | ¿Reintentar? |
|---|---|---|---|
| 400 | `invalid_argument` | Dimensión, NaN/Inf, `k`, filtro o límites | **No** |
| 401 | `unauthenticated` | Falta la API key o no es válida | No |
| 403 | `permission_denied` | Sin permiso sobre la colección | No |
| 404 | `not_found` | Colección o id inexistente (update/get) | No |
| 409 | `already_exists` | Insert sobre un id existente | No |
| 409 | `idempotency_conflict` | `request_id` reutilizado **sobre el mismo `id`** con otro contenido | No |
| 429 | `overloaded` | Admisión llena o rate limit | Sí, con backoff |
| 503 | `unavailable` | Shard sin responsable o sin mayoría; búsqueda con `allow_partial=false` y shards faltantes. En una **escritura**, si el responsable cayó después de recibirla, el **resultado es desconocido**, como con 504 (v1.2) | Sí, con backoff y el **mismo** `request_id` |
| 504 | `deadline_exceeded` | Escritura no confirmada a tiempo: **resultado desconocido** | Sí, con el **mismo** `request_id` |

Formato: `{ "error": { "code": "..", "message": "..", "details": {..} } }`.

## 5. Garantías

| # | Garantía | Aplica en |
|---|---|---|
| G1 | Una escritura confirmada (2xx) no se pierde. En la versión nativa, ni ante dos fallos simultáneos. | F2 (F1 sin tolerancia a fallos) |
| G2 | Reintentar una escritura (mismo `id` y mismo `request_id`) devuelve el resultado original y nunca reaplica. | F1 y F2 |
| G3 | Vector y metadatos de una escritura se ven siempre juntos. | F1 y F2 |
| G4 | Las escrituras de un mismo shard tienen un orden total. Para un id gana la última en ese orden. | F1 y F2 |
| G5 | `eventual`: cada shard responde desde un prefijo de su historia confirmada. | F1 y F2 |
| G6 | `read_your_writes`: cada shard con token responde desde un estado que incluye ese token, o figura como faltante (`stale`). | F1 y F2 |
| G7 | `strong`: cada shard incluye todo lo confirmado antes del inicio de la búsqueda. | F1 y F2 |
| G8 | La respuesta llega dentro de `deadline_ms` + **100 ms** (medido en el cliente, en el mismo anfitrión); si falta algún shard, va marcada. | F1 y F2 |
| G9 | Con cobertura completa, el top-k es exacto y determinista (desempate por id). | F1 y F2 |
| G10 | **No** hay snapshot global entre shards. | (no garantía, declarada) |

Una búsqueda en la que no responde **ningún** shard a tiempo devuelve, con `allow_partial = true`,
`results = []`, `partial = true` y `coverage = 0`, nunca un resultado vacío sin marcar. Con
`allow_partial = false` devuelve 503.

## 6. Historial de cambios del contrato

| Fecha | Cambio | Justificación |
|---|---|---|
| 2026-11-23 | Borrador inicial | — |
| 2026-11-23 | `GET` admite `read_your_writes` con `min_seq`; `PATCH` reemplaza los metadatos completos; `distance` definida por métrica; detalle por shard en la búsqueda; `/v1/metrics` y `/v1/admin/status` | Aprobados con el plan técnico de F1, antes de implementar |
| 2026-11-27 | La colección inexistente da 404 antes de comprobar permisos | Error más útil para el cliente; no revela nada que la configuración no publique ya |
| 2026-11-28 | Límites (§1.1), orden de comprobaciones, campos de `/v1/health` y autenticación de `/v1/metrics` documentados tal como están implementados | Congelado de la versión 1 tras verificarla en el Compose |
| 2026-11-29 | **v1.1.** (a) El ámbito de la deduplicación es `(colección, id, request_id)`: reutilizar un `request_id` sobre otro id es otra escritura, no un conflicto. (b) G8 fija el margen: 100 ms. (c) Varios tokens del mismo shard: cuenta el mayor; un token de un shard inexistente da 400. (d) `request_id`: cualquier string de hasta 128 bytes, UUID recomendado | (a) v1 prometía 409 para cualquier reutilización, pero la tabla vive en cada shard: el resultado dependía del shard del id (409 en uno, 200 en otro) y el stub, de un solo shard, respondía distinto. Una tabla global exigiría coordinar shards en cada escritura. (b) Sin número, G8 no se podía refutar; ahora la comprueba cada experimento (`deadline_check`). (c) Antes ganaba el último token y se ignoraba el shard inexistente. (d) El texto pedía UUID, pero el sistema acepta cualquier string. Detectado en una revisión externa; cubierto por tests |
| 2026-12-19 | **v1.2.** Aclaración, sin cambio de API: un 503 en una escritura también puede dejar el resultado desconocido (pudo aplicarse), igual que un 504; el remedio es el mismo, reintentar con el mismo `request_id` | Revisión de la Fase 2: si el proceso del responsable muere con la escritura ya recibida, el gateway ve la conexión cortada y responde 503, y la escritura pudo quedar confirmada en la mayoría (se vio en las ejecuciones de dos fallos). En la Fase 1 pasaba lo mismo si moría el actor primario. El SDK ya la trataba como desconocida; el texto solo nombraba al 504. Tests de contrato sin cambios |
| 2026-12-26 | **v1.3.** La credencial se comprueba antes de leer el cuerpo: sin una clave válida, un cuerpo mal formado da 401 y no 400. Con una clave válida no cambia nada | El gateway leía y convertía el cuerpo entero en su bucle de eventos antes de mirar la clave: medido, 40 MB enviados sin clave lo dejaban 6 s sin atender a nadie, y 4 MB, 0,6 s. Sigue sin haber un tamaño máximo de cuerpo para quien tiene clave. Detectado al preparar F20; cubierto por tests |
