# DQX Studio — cómo trata las reglas de calidad de datos

Análisis del código de `app/` (DQX Studio) más una ejecución real de la aplicación
en local, con capturas en [`img/`](img/).

Todas las afirmaciones de este documento están contrastadas contra el código del
repositorio (rutas de fichero indicadas) y, donde se indica, verificadas
ejecutando la aplicación (ver [§10 Pruebas realizadas](#10-pruebas-realizadas)).

---

## 1. Respuestas rápidas

| Pregunta | Respuesta corta |
|---|---|
| ¿Dónde se guardan las reglas creadas en la UI? | En una tabla propia del Studio, `dq_quality_rules`, **una fila por check**, con el check serializado como JSON/VARIANT. Lakebase Postgres por defecto; Delta si Lakebase está desactivado. No son ficheros YAML. |
| ¿Se pueden exportar a texto plano? | Sí: **Export YAML** en *Active Rules* descarga un `.yml` en formato de checks de DQX, listo para `apply_checks_by_metadata`. La exportación se genera **en el navegador** (`js-yaml`), no hay endpoint de export. |
| ¿Se generan YAML que luego se ejecutan? | No. La ejecución **no pasa por YAML**: el backend lee las reglas aprobadas de la tabla y las manda como JSON en el payload del job. El YAML es solo para intercambio con humanos/git. |
| ¿La llamada se hace vía API REST? | Sí. FastAPI en `/api/v1/*` (64 rutas, 81 operaciones). La UI React consume hooks generados con orval desde el OpenAPI. |
| ¿Dónde se ejecutan las reglas? | En un **Databricks Job serverless** que ejecuta el wheel `dqx_task_runner`, el cual llama a `DQEngine.apply_checks_by_metadata_and_split` con Spark. El backend FastAPI no ejecuta reglas. |
| ¿Qué devuelven? | Filas en tablas Delta del Studio: `dq_validation_runs` (resumen del run), `dq_quarantine_records` (filas inválidas), `dq_metrics` (métricas formato largo, esquema público de DQX). La API expone resumen + muestra de filas inválidas. |
| ¿Qué pasa si conviven reglas en código y en la UI? | **Conviven sin sincronizarse.** Son dos almacenes distintos con esquemas distintos. El puente es manual: exportar YAML de la UI → repo, o pegar YAML del repo → *Import rules*. No hay reconciliación ni detección de divergencias automática. |

---

## 2. Arquitectura

```
Navegador (React 19 + TanStack Router + React Query)
        │  fetch /api/v1/*   (hooks generados por orval desde el OpenAPI)
        ▼
FastAPI  (app/src/databricks_labs_dqx_app/backend)  ── Databricks App
        │
        ├── OLTP  → Lakebase Postgres  (reglas, historial, roles, schedules, settings)
        ├── Delta → SQL Warehouse      (runs, cuarentena, métricas, profiling)
        └── Jobs API → Job serverless ── wheel dqx_task_runner ── DQEngine (Spark)
                                                    │
                                                    └── escribe Delta: dq_validation_runs,
                                                        dq_quarantine_records, dq_metrics
```

Autenticación híbrida (`app/README.md`, `backend/dependencies.py`):

- **OBO** (token del usuario, cabecera `X-Forwarded-Access-Token`): navegar Unity
  Catalog, crear la vista temporal del dry-run, listar catálogos. Así se respetan
  los permisos UC del usuario.
- **Service principal** de la app: CRUD de reglas, migraciones, envío del job,
  scheduler. Evita exigir permisos de workspace a cada usuario final.

RBAC real (`backend/common/authorization.py`): `ADMIN`, `RULE_APPROVER`,
`RULE_AUTHOR`, `VIEWER` + rol ortogonal `RUNNER`. Se resuelve por pertenencia a
grupos del workspace mapeados en `dq_role_mappings`.

![Portada de DQX Studio](img/01-home.png)

---

## 3. Cómo se modela una regla

### 3.1 Una fila por check

`app/src/databricks_labs_dqx_app/backend/services/rules_catalog_service.py`

```sql
dq_quality_rules (
  rule_id    TEXT PRIMARY KEY,   -- uuid4().hex[:16]
  table_fqn  TEXT NOT NULL,      -- catalog.schema.table  |  __sql_check__/<nombre>
  "check"    JSONB NOT NULL,     -- el check DQX "desnudo" (sin envoltorio de array)
  version    INTEGER NOT NULL,
  status     TEXT NOT NULL,      -- draft | pending_approval | approved | rejected
  source     TEXT NOT NULL,      -- ui | sql | profiler | import | ai
  created_by, created_at, updated_by, updated_at
)
```

El contenido de la columna `check` es **exactamente el formato de metadatos de
DQX** que consume `apply_checks_by_metadata`. Verificado en la base de datos tras
crear dos reglas desde la UI:

```json
{ "check": { "function": "is_not_null",  "arguments": { "column": "order_id" } },
  "criticality": "error" }

{ "check": { "function": "is_in_range",
             "arguments": { "column": "amount", "min_limit": 0, "max_limit": 100000 } },
  "criticality": "warn" }
```

Notas de diseño:

- `RuleCatalogEntry.checks` es una lista de **un** elemento: envoltorio en memoria
  para no romper DTOs antiguos. En la tabla no hay array.
- `weight` de nivel superior se pliega a `user_metadata.weight` al guardar
  (`_normalize_weight`), para que etiquetas y peso viajen juntos.
- Las reglas **cross-table** (SQL) no tienen tabla propia: usan el FQN sintético
  `__sql_check__/<nombre>` y el cuerpo va en `arguments.sql_query`.
  Los checks de referencia (`has_valid_schema`, `foreign_key`) **sí** llevan
  `table_fqn` real y siguen el camino normal.
- Cada operación deja rastro en `dq_quality_rules_history`
  (`action`, `prev_status`, `new_status`, `version`, `changed_by`, payload del check).

### 3.2 Ciclo de vida

```
          save            submit            approve
   (—) ─────────> draft ──────────> pending_approval ──────────> approved
                    ▲                     │  reject                 │
                    └─────────────────────┴─────────────────────────┘
                              revoke / edición de la regla
```

Transiciones permitidas (`RulesCatalogService.VALID_TRANSITIONS`):

| desde | hacia |
|---|---|
| `draft` | `pending_approval` |
| `pending_approval` | `approved`, `rejected`, `draft` |
| `approved` | `draft` |
| `rejected` | `draft` |

![Reglas pendientes de aprobación](img/08-pending-approval.png)

**Lo importante para producción:** editar el contenido de una regla aprobada
(`update_rule`) hace `version = version + 1` **y** `status = 'draft'`. Es decir,
la regla **deja de ejecutarse** (los runs solo leen `status = 'approved'`) hasta
que alguien la vuelva a someter y aprobar. Verificado en la práctica:

```
 rule_id          | version | status | args
 4bbd588105814b20 |       2 | draft  | {"column":"amount","max_limit":50000,"min_limit":0}

 historial: save(→draft) → status:pending_approval → status:approved → update(approved→draft, v2)
```

![Edición de una regla aprobada, cambiando max_limit](img/11a-edit-existing-rule.png)

![Tras guardar, las dos reglas vuelven a Draft](img/11b-edit-back-to-draft.png)

Otras salvaguardas:

- **Bloqueo optimista**: `submit/approve/reject/revoke` aceptan `expected_version`;
  si no coincide → HTTP 409 ("Another user may have modified the rule").
- **Deduplicación**: `_check_signature` normaliza función + argumentos
  *semánticos* (ignora `name`, `criticality`, `weight`, `trim_strings`…), de modo
  que una regla del profiler y una manual equivalentes se consideran duplicadas.
  Guardar solo duplicados devuelve error; en un lote se saltan silenciosamente.
- **Propiedad**: un `RULE_AUTHOR` solo puede editar/borrar/someter sus propias
  reglas; admin y approver pueden con todas (`_ensure_owner_or_privileged`).
- **Seguridad SQL**: los checks `sql_query` pasan por `is_sql_query_safe()` de la
  librería DQX antes de guardarse; si no, `UnsafeSqlQueryError`.

---

## 4. Vías de creación de reglas

| Vía | Página | `source` | Qué hace |
|---|---|---|---|
| Editor manual | *Single table rules* | `ui` | Formulario generado dinámicamente desde el registro de checks de DQX |
| Asistente IA | *Single table rules* / *AI Rules Assistant* | `ai` | `POST /ai/generate-checks` → ChatDatabricks (con tope de tokens) → checks + YAML + validación |
| Profiler | *Profile & generate* | `profiler` | Job serverless con `DQProfiler` + `DQGenerator`; las reglas propuestas se revisan y se guardan |
| Import YAML | *Import rules* | `import` | Pega/sube YAML DQX, previsualiza y guarda como borradores |
| Data contract | *Import rules → From data contract* | `import` | `ContractRulesService` traduce expectativas del contrato a checks |
| SQL cross-table | *Cross-table rules* | `sql` | Query SQL cuyas filas devueltas son violaciones; FQN sintético |

El **catálogo de funciones de check no está duplicado en el frontend**:
`backend/routes/v1/check_functions.py` introspecciona
`databricks.labs.dqx.rule.CHECK_FUNC_REGISTRY` + `inspect.signature` y sirve
nombre, tipo (`row`/`dataset`), categoría, docstring y parámetros. La UI dibuja el
formulario a partir de eso, así que un check nuevo de la librería aparece en la UI
con solo redeployar el backend.

![Registro de funciones de check servido por el backend](img/02-check-function-registry.png)

![Editor de una regla is_not_null](img/03-check1-is-not-null.png)

![Argumentos derivados de la firma de is_in_range](img/04-check2-is-in-range.png)

Las reglas cross-table se escriben como SQL cuyas filas devueltas son las
violaciones, y se guardan bajo el FQN sintético `__sql_check__/<nombre>`:

![Editor de reglas cross-table (SQL)](img/13-cross-table-sql.png)

---

## 5. API REST

Prefijo `/api/v1`, 64 rutas / 81 operaciones. Las más relevantes para reglas:

```
GET    /api/v1/rules                        listRules            (filtrado por catálogos visibles del usuario)
GET    /api/v1/rules/{table_fqn}            getRules
POST   /api/v1/rules                        saveRules            (crea, o actualiza si mandas rule_id)
POST   /api/v1/rules/batch                  batchSaveRules       (mismos checks a N tablas)
POST   /api/v1/rules/check-duplicates       checkDuplicates
POST   /api/v1/rules/validate-checks        validateChecks       (DQEngine.validate_checks, sin guardar)
DELETE /api/v1/rules/{rule_id}              deleteRule
POST   /api/v1/rules/{rule_id}/submit       submitRuleForApproval
POST   /api/v1/rules/{rule_id}/approve      approveRule
POST   /api/v1/rules/{rule_id}/reject       rejectRule
POST   /api/v1/rules/{rule_id}/revoke       revokeSubmission
GET    /api/v1/check-functions              listCheckFunctions
POST   /api/v1/dryrun                       submitDryRun
POST   /api/v1/dryrun/batch-from-catalog    batchRunFromCatalog
GET    /api/v1/dryrun/runs/{run_id}/status  getDryRunStatus
GET    /api/v1/dryrun/runs/{run_id}/results getDryRunResults
GET    /api/v1/schedules · POST /api/v1/schedules · GET /api/v1/schedules/{name}/history
GET    /api/v1/quarantine/runs/{run_id} · .../export
GET    /api/v1/metrics · /api/v1/metrics/{table_fqn}
```

Crear reglas por API es equivalente a hacerlo por UI — mismo servicio, misma
tabla, mismas validaciones (ejemplo real ejecutado contra la app):

```bash
curl -X POST localhost:9002/api/v1/rules -H 'Content-Type: application/json' -d '{
  "table_fqn": "demo.finance.invoices",
  "source": "import",
  "checks": [
    {"criticality":"error",
     "check":{"function":"is_not_null","arguments":{"column":"invoice_id"}},
     "user_metadata":{"owner":"finance-platform"}},
    {"criticality":"warn","name":"vat_rate_range",
     "check":{"function":"is_in_range",
              "arguments":{"column":"vat_rate","min_limit":0,"max_limit":0.27}}}
  ]}'
```

Respuesta: una entrada por check, cada una con su `rule_id`, `version: 1`,
`status: "draft"`. Repetir la llamada devuelve:

```json
{"detail":"Failed to save rules: All submitted checks already exist for this table. Duplicate rules cannot be created."}
```

Y la validación sin guardar detecta funciones inexistentes:

```json
{"valid":false,
 "errors":["function 'is_not_nul' is not defined: {...}"]}
```

Las reglas creadas por API aparecen inmediatamente en la UI:

![Reglas creadas por REST visibles en Drafts & Review](img/18-rules-created-via-rest-api.png)

---

## 6. Exportación e importación (texto plano)

### 6.1 Export

Botón **Export YAML** en *Active Rules* (global o por tabla). Se genera en el
cliente (`ui/routes/_sidebar/rules.active.tsx`, `exportRulesAsYaml`): proyecta
cada check a una forma determinista (`name`, `criticality`, `check.function`,
`check.arguments`, `user_metadata`), agrupa por tabla con un comentario de
cabecera y descarga un blob `text/yaml`. **No hay endpoint de export en el
backend.**

Fichero realmente descargado en la prueba → [`exported-rules.yml`](exported-rules.yml):

```yaml
# demo.sales.orders
- criticality: warn
  check:
    function: is_in_range
    arguments:
      column: amount
      max_limit: 100000
      min_limit: 0
- criticality: error
  check:
    function: is_not_null
    arguments:
      column: order_id
```

Ese YAML es directamente consumible desde código:

```python
checks = yaml.safe_load(open("dqx-rules.yml"))
valid_df, invalid_df = DQEngine(ws).apply_checks_by_metadata_and_split(df, checks)
```

Ojo: el YAML exportado **pierde** metadatos de gobierno del Studio (`rule_id`,
`version`, `status`, `source`, autor). Es un artefacto de ejecución, no un backup
del catálogo.

### 6.2 Import

*Import rules* (`ui/routes/_sidebar/rules.import.tsx`) parsea el YAML en el
navegador, muestra una previsualización con función/argumentos/criticidad/labels,
permite validar (`POST /rules/validate-checks`) y hacer dry-run, y guarda con
`source = "import"` en estado `draft`.

![Import de YAML con previsualización](img/12-import-yaml.png)

---

## 7. Ejecución: dónde y qué devuelve

### 7.1 Tres disparadores

| Tipo | Origen de los checks | `task_type` | Muestra |
|---|---|---|---|
| **Dry run** (editor) | los checks del formulario, sin guardar | `dryrun` | `sample_size` (por defecto 1000, máx 10 000) |
| **Run manual** (*Run Rules*) | `status = 'approved'` de `dq_quality_rules` | `dryrun` | `sample_size` elegido |
| **Programado** (*Schedules*) | `status = 'approved'` de `dq_quality_rules` | `scheduled` | normalmente todas las filas (`sample_size = 0`) |

Con `skip_history: true` el run es un *preview*: no escribe historial, cuarentena
ni métricas.

### 7.2 Recorrido de un run

1. `POST /api/v1/dryrun` valida los checks con `DQEngine.validate_checks`
   (400 si hay errores).
2. Con el token **del usuario** se crea una vista temporal en
   `dqx_studio_tmp` (`ViewService.create_view`) — así el job solo ve lo que el
   usuario puede ver. Para checks cross-table, la vista se crea *desde la query*.
3. Con el **service principal** se lanza el job serverless
   (`JobService.submit_run`) pasando por parámetros: `task_type`, `view_fqn`,
   `result_catalog/schema`, `run_id`, `requesting_user` y un `config_json` con
   **los checks embebidos**, `sample_size`, `source_table_fqn`, `is_sql_check` y
   las métricas personalizadas.
4. `app/tasks/src/dqx_task_runner/runner.py` (el wheel del job) lee la vista,
   construye `DQEngine(..., observer=DQMetricsObserver(...))` y ejecuta
   `apply_checks_by_metadata_and_split(df, checks)`.
5. Escribe resultados en Delta y, al terminar, la vista temporal se borra
   (en el `finally` del runner y en el polling de estado).

> El job **no lee la tabla de reglas**: recibe los checks en el payload. Por eso
> el `rule_set_fingerprint` (SHA-256 calculado con
> `compute_rule_set_fingerprint_by_metadata` de DQX) se guarda con cada run: es lo
> que permite saber, a posteriori, con qué versión del conjunto de reglas se
> ejecutó.

### 7.3 Qué se persiste

| Tabla (Delta) | Contenido |
|---|---|
| `dq_validation_runs` | Una fila por run: `run_id`, tabla, `checks_json`, totales (`total_rows`, `valid_rows`, `invalid_rows`, `error_rows`, `warning_rows`), `error_summary_json` (top-20 checks fallidos), `sample_invalid_json` (10 filas), `status`, `run_type`, `rule_set_fingerprint` |
| `dq_quarantine_records` | Todas las filas inválidas: `row_data`, `errors`, `warnings` como VARIANT (SQL checks: tope de 100 000 filas) |
| `dq_metrics` | Formato largo con el `OBSERVATION_TABLE_SCHEMA` público de DQX: `metric_name` / `metric_value`, `input_location`, `quarantine_location`, `checks_location` (= `…dq_quality_rules`), `rule_set_fingerprint`, `user_metadata` |

La API devuelve el resumen (`getDryRunResults`), la lista de runs
(`listValidationRuns`, filtrada a catálogos visibles) y la cuarentena paginada o
exportable a CSV (máx. 50 000 filas, solo `RULE_APPROVER`+).

![Dry run con resultados](img/05-dry-run-results.png)

![Ejecución manual desde el catálogo de reglas aprobadas](img/14-run-rules.png)

![Historial de runs](img/17-runs-history.png)

![Programación de runs](img/16-schedules.png)

El scheduler corre **dentro del proceso FastAPI** como tarea asyncio, con un
`flock` para que solo un worker lo conduzca; el estado (`last_run_at`,
`next_run_at`) vive en `dq_schedule_runs`, así que sobrevive a reinicios.
La propia UI lo dice: *"Rules are read from the `dq_quality_rules` table"*.

---

## 8. Convivencia de reglas en código y en la UI

Esta es la parte que más impacta a una adopción real. **Hay dos mundos separados.**

### 8.1 Mundo "código" (librería DQX)

`DQEngine.load_checks(config)` / `save_checks(config)` con estos backends
(`src/databricks/labs/dqx/checks_storage.py`):

- fichero local (`FileChecksStorageConfig`)
- fichero en el workspace (`WorkspaceFileChecksStorageConfig`)
- fichero en un volumen UC (`VolumeFileChecksStorageConfig`)
- carpeta de instalación (`InstallationChecksStorageConfig`)
- **tabla Delta** (`TableChecksStorageConfig`)
- **tabla Lakebase** (`LakebaseChecksStorageConfig`)

Su esquema de tabla es:

```
name, criticality, check (JSONB), filter, run_config_name, user_metadata,
message_expr, created_at, rule_fingerprint, rule_set_fingerprint
```

Se selecciona con `RunConfig.checks_location` y lo usan las pipelines y el
workflow de quality-checker.

### 8.2 Mundo "Studio"

Tabla `dq_quality_rules` con el esquema de §3.1:

```
rule_id, table_fqn, check (JSONB), version, status, source, created_by/at, updated_by/at
```

### 8.3 Consecuencias

1. **No hay sincronización, en ninguna dirección.** He verificado por búsqueda en
   todo `app/` que el Studio no importa ningún `ChecksStorageHandler`, ni
   `DQEngine.save_checks`, ni escribe en una tabla de checks de DQX. Su único uso
   de la librería es: registro de funciones, `validate_checks`,
   `is_sql_query_safe`, el fingerprint y (en el job) el motor de ejecución.
2. **Los esquemas no son compatibles**: no basta con apuntar
   `checks_location` a `dq_quality_rules`; faltan `name`, `criticality`, `filter`,
   `run_config_name` como columnas y sobran `status`/`version`/`table_fqn`. Un
   `DQEngine.load_checks` sobre esa tabla no funciona tal cual.
3. **El campo común es el JSON del check**, que es idéntico en ambos mundos. Por
   eso el YAML es el formato de intercambio natural.
4. Si el mismo check existe en las dos partes, **se aplicará dos veces** (una en
   tu pipeline de producción, otra en el run del Studio) y no habrá aviso de
   divergencia. Los dos runs escriben en sitios distintos (tu `quarantine_config`
   vs. `dq_quality_rules`/`dq_metrics` del Studio).
5. Los `run_configs` que guarda la página de Configuración del Studio son
   `WorkspaceConfig`/`RunConfig` de DQX (incluido `checks_location`), pero el
   Studio **no los usa para escribir checks**: el scheduler solo mira ahí como
   *fallback* heredado para leer configuración de horarios.

### 8.4 Cómo se conectan hoy (y qué haría falta)

```
    Studio                              Código / pipelines
 dq_quality_rules ──Export YAML──▶  .yml en git ──▶ load_checks / apply_checks_by_metadata
        ▲                                 │
        └────────── Import rules ─────────┘   (pegar/subir YAML, queda como draft)
```

- **Del Studio al código**: exportar YAML y commitearlo, o leer
  `dq_quality_rules` con SQL (`WHERE status='approved'`) y pasar los JSON a
  `apply_checks_by_metadata`. Esto último es el "puente" más corto y no requiere
  cambios en el producto:

  ```python
  rows = spark.sql("""
      SELECT to_json(`check`) AS c
      FROM demo.dqx_studio.dq_quality_rules
      WHERE table_fqn = 'demo.sales.orders' AND status = 'approved'
  """).collect()
  checks = [json.loads(r.c) for r in rows]
  valid_df, invalid_df = DQEngine(ws).apply_checks_by_metadata_and_split(df, checks)
  ```

- **Del código al Studio**: *Import rules* (YAML) o `POST /api/v1/rules`. Entran
  como `draft` + `source: import`, con deduplicación por firma semántica, así que
  reimportar es idempotente en la práctica.
- **Lo que no existe** y habría que construir si se quiere una única fuente de
  verdad: exportador servidor→`checks_location` al aprobar, o un job de
  reconciliación que compare `rule_fingerprint` entre ambos almacenes.

La comparación de fingerprints es viable sin escribir nada nuevo: el Studio
guarda `rule_set_fingerprint` en `dq_validation_runs`/`dq_metrics` y DQX lo
calcula igual (`compute_rule_set_fingerprint_by_metadata`), así que un mismo
conjunto de checks da el mismo hash en los dos mundos.

---

## 9. Otros detalles que conviene saber

- **Retención**: barrido diario configurable; `retention_days` (90) para runs,
  perfiles, métricas e historiales; `quarantine_retention_days` (30) para
  cuarentena, con suelo de 7 días.
- **Etiquetas** (`user_metadata`): definibles por admin; se usan para filtrar en
  el catálogo, en las ejecuciones y en el alcance de los schedules. El runner
  agrega al nivel de run solo las etiquetas **comunes a todas las reglas** con el
  mismo valor (intersección), para que `dq_metrics.user_metadata` describa
  honestamente la cohorte.
- **Comentarios y revisión de runs**: `dq_comments` (hilos sobre reglas y runs) y
  estados de revisión configurables por run (`Pending review`, `Acknowledged`…).
- **Ámbito declarado**: según `app/CLAUDE.md`, el Studio **no** está pensado para
  ejecutar reglas dentro de pipelines productivos de cliente; sus runs apuntan a
  dev/UAT y escriben en su propio catálogo. La promoción a producción es
  exportar/desplegar aparte.

---

## 10. Pruebas realizadas

La aplicación se levantó y se manejó de verdad (Vite + FastAPI reales); las
capturas de [`img/`](img/) son de esa sesión. No hay workspace Databricks en este
entorno, así que:

**Real:** rutas FastAPI, RBAC, servicios, migraciones, `RulesCatalogService`
completo contra un PostgreSQL local (haciendo de Lakebase), el `PgExecutor` de
producción, el registro de checks de DQX, `DQEngine.validate_checks`,
`is_sql_query_safe`, la UI React completa y su capa de API generada.

**Simulado** (no hay Unity Catalog, SQL warehouse ni Spark): navegación de
catálogo (3 tablas de ejemplo), el ejecutor Delta (devuelve vacío) y el
task-runner — los resultados numéricos de los dry-run/runs de las capturas son
sintéticos y deterministas, generados a partir de los checks enviados.

Flujo ejercitado de punta a punta:

1. Crear dos checks en el editor (`is_not_null(order_id)` error,
   `is_in_range(amount, 0..100000)` warn) sobre `demo.sales.orders` → **dry run**
   → **Save as drafts**.
2. **Submit** de los dos borradores → **Approve** → aparecen en *Active Rules*.
3. **Export YAML** → fichero descargado y conservado en
   [`exported-rules.yml`](exported-rules.yml).
4. Editar la regla aprobada (max_limit 100000 → 50000) → confirmado en base de
   datos: `version 2`, `status draft`, historial `update (approved → draft)`.
5. Reaprobar vía **API REST** (`/submit` + `/approve`, HTTP 200).
6. **Run Rules** → run manual → visible en *Runs History* con totales, errores y
   avisos.
7. Crear un **schedule** diario (06:00 UTC, alcance "todas las reglas aprobadas")
   → persistido en `dq_schedule_configs`.
8. **Import rules**: YAML con `is_not_null` + `is_in_list` y `user_metadata` →
   previsualización correcta con etiquetas.
9. Crear reglas **solo por API** en `demo.finance.invoices` → aparecen en la UI;
   reintento rechazado por duplicado; `validate-checks` detecta función
   inexistente.

Estado final de la tabla de reglas tras el recorrido:

```
     rule_id      |       table_fqn        | v | status   | source
 2cf2dc6f3a7744b0 | demo.sales.orders      | 2 | approved | ui
 4bbd588105814b20 | demo.sales.orders      | 2 | approved | ui
 41f9a0bea55b43b4 | demo.finance.invoices  | 1 | draft    | import
 …                | demo.finance.invoices  | 1 | draft    | import
```

### Cómo reproducirlo

Con un workspace Databricks de verdad no hace falta nada especial:
`make app-start-dev` (ver [`app/DEVELOPMENT.md`](../../app/DEVELOPMENT.md)) levanta
uvicorn en :9002 y Vite en :9001.

Sin workspace, el arnés que se usó aquí consiste en:

1. **PostgreSQL local haciendo de Lakebase** — `initdb`, certificado autofirmado
   y `ssl = on` (el `PgExecutor` conecta con `sslmode=require`), puerto 5433, base
   `databricks_postgres`, usuario `dqx`.
2. **Backend real, fronteras simuladas** — un módulo que:
   - parchea `backend.pg_executor._generate_token` para devolver una contraseña
     fija en vez de pedir un token OAuth de Lakebase;
   - construye `PgExecutor(...)` apuntando a `localhost:5433` y lo registra con
     `dependencies.set_oltp_executor(...)`;
   - ejecuta `PgMigrationRunner(pg).run_all()` (crea el esquema real);
   - monta `FastAPI()` + `routes.api_router` **sin** el `lifespan` de producción;
   - usa `app.dependency_overrides` para sustituir `get_sp_ws`, `get_obo_ws`
     (un `WorkspaceClient` falso con `catalogs/schemas/tables/current_user`),
     `get_sp_sql_executor` / `get_obo_sql_executor` (ejecutor Delta que devuelve
     vacío), `get_view_service`, `get_job_service` (task runner simulado),
     `get_discovery_service`, `get_user_role` → `ADMIN`, `get_user_runner_flag`,
     `get_user_catalog_names` y `get_user_email`.
3. **UI sin cambios** — `./node_modules/.bin/vite --port 9001`, que ya proxya
   `/api` al 9002.

Las capturas se tomaron conduciendo el navegador con Playwright sobre esa
instancia.

---

## 11. Mapa de ficheros

| Tema | Fichero |
|---|---|
| CRUD y ciclo de vida de reglas | `app/src/databricks_labs_dqx_app/backend/services/rules_catalog_service.py` |
| Rutas de reglas + RBAC | `backend/routes/v1/rules.py` |
| Registro de checks para la UI | `backend/routes/v1/check_functions.py` |
| Dry run / run manual | `backend/routes/v1/dryrun.py` |
| Ejecución programada | `backend/services/scheduler_service.py` |
| Envío del job | `backend/services/job_service.py` |
| Vistas temporales OBO | `backend/services/view_service.py` |
| Motor de ejecución (job) | `app/tasks/src/dqx_task_runner/runner.py` |
| Esquema Postgres/Lakebase | `backend/migrations/postgres.py` |
| Esquema Delta | `backend/migrations/__init__.py` |
| Export YAML (cliente) | `ui/routes/_sidebar/rules.active.tsx` |
| Import YAML (cliente) | `ui/routes/_sidebar/rules.import.tsx` |
| Editor de reglas | `ui/routes/_sidebar/rules.single-table.tsx` |
| Almacenes de checks de la librería | `src/databricks/labs/dqx/checks_storage.py` |
