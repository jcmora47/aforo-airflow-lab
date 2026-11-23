# Laboratorio Apache Airflow — orquestación del pipeline del proyecto de grado

Laboratorio del curso **Gestión de Proyectos de IA** (MIACD-UAO). Apache Airflow 3.3.2 orquesta, de punta a punta, el pipeline MLOps del proyecto de grado [**aforo-dtc-rilsa**](https://github.com/jcmora47/aforo-dtc-rilsa): aforo vehicular clasificado y direccional (Detection–Tracking–Counting + RILSA) en intersecciones de Santiago de Cali.

Autor: Juan Carlos Mora Segura

## La idea en una línea

> El mismo código del proyecto de grado, versionado y probado, ahora se ejecuta como un flujo automático, reproducible y observable, **sin tocar una sola línea del proyecto**.

## Arquitectura

```
Windows                                         Docker (Airflow 3.3.2, CeleryExecutor)
───────────────────────────────                 ─────────────────────────────────────────────────────────
GitHub/aforo-dtc-rilsa   ──(solo lectura)──►    /opt/airflow/pg        git archive v0.1.0 ─┐
D:/…/1. Fuente original  ──(solo lectura)──►    /opt/airflow/fuente    zip de Roboflow     │
                                                                                            ▼
                                                /opt/airflow/workspace (volumen Docker)
                                                  ├── pg/        copia de la versión etiquetada
                                                  ├── cache/     dataset YOLO procesado
                                                  └── mlflow/    historial de experimentos ──► MLflow UI :5000
aforo-airflow-lab/salidas ◄─────────────────    /opt/airflow/salidas   reporte .md por ejecución
```

**Tres decisiones de diseño**

1. **El proyecto de grado se monta en solo lectura** y el DAG ejecuta una *copia* de la etiqueta elegida (`v0.1.0` por defecto). Aunque tengas cambios sin commit en tu carpeta, Airflow corre exactamente la versión publicada.
2. **Dependencias aisladas.** Ultralytics, PyTorch y MLflow viven en un entorno virtual propio (`/opt/pg-venv`) dentro de la imagen, no en el Python de Airflow. Así se evitan los choques de versiones (SQLAlchemy, FastAPI, pandas).
3. **Trabajo pesado fuera de OneDrive.** El dataset procesado y MLflow viven en un volumen Docker. A Windows solo llega el reporte liviano de cada ejecución.

## El DAG `pg_aforo_pipeline`

```
preparar_workspace → pruebas_unitarias → verificar_metadatos → aplicar_perfil_local
   → construir_dataset → teselar_sahi (opcional) → entrenar_humo → evaluar_compuerta → decidir
   → registrar_campeon  (GO)    ┐
   → registrar_no_go    (NO-GO) ┴→ publicar_reporte
```

| Tarea | Qué hace | Práctica Ops que demuestra |
|---|---|---|
| `preparar_workspace` | Copia la etiqueta git del PG y aplica el perfil local (CPU) | Reproducibilidad, versionado |
| `pruebas_unitarias` | Corre los 34 tests del proyecto | Compuerta de calidad antes de gastar cómputo |
| `verificar_metadatos` | SHA-256 del maestro/manifiesto y partición sin fuga | Contratos de datos (DataOps) |
| `aplicar_perfil_local` | Ajusta la **copia** a CPU y lotes pequeños, después de las pruebas | Configuración por entorno |
| `construir_dataset` | Zip crudo → dataset YOLO (reanudable, en caché) | Pipeline de datos como código |
| `teselar_sahi` | Dataset teselado; se **omite** si `incluir_sahi = false` | Ramas condicionales por parámetro |
| `entrenar_humo` | YOLO11n, 3 épocas, 10 % del train, registrado en MLflow | Trazabilidad de experimentos (MLOps) |
| `evaluar_compuerta` / `decidir` | Umbral mAP@0.5 por clase → GO / NO-GO | Branching, decisión go/no-go |
| `registrar_campeon` | Alias `champion` en el Model Registry | Registro de modelos |
| `publicar_reporte` | Markdown en `salidas/` con dataset, runs y decisión | Observabilidad |

**Parámetros** (botón *Trigger* en la interfaz):

| Parámetro | Por defecto | Uso |
|---|---|---|
| `version_pg` | `v0.1.0` | Etiqueta del proyecto de grado a ejecutar |
| `incluir_sahi` | `false` | Generar el dataset teselado (lento en CPU) |
| `compuerta_demo` | `false` | Pone los umbrales en 0 para mostrar la rama GO con la corrida de humo. **Solo para demostración.** |

Con los valores por defecto, la corrida de humo **no** pasa la compuerta (NO-GO). Es el comportamiento correcto: 3 épocas no alcanzan mAP ≥ 0.75.

## Puesta en marcha (Windows + WSL2 + Docker Desktop)

Requisitos: WSL2 y Docker Desktop con el motor WSL2, al menos 8 GB de RAM asignados a Docker y unos 15 GB libres en disco.

1. **Ubica los dos repositorios uno al lado del otro**, preferiblemente fuera de OneDrive:

   ```
   C:\dev\aforo-dtc-rilsa        ← proyecto de grado, con la etiqueta v0.1.0
   C:\dev\aforo-airflow-lab      ← este repositorio
   ```

   Si el proyecto de grado está en otra ruta, indícala en `PG_REPO_DIR` (paso 2).

2. **Configura el `.env`:**

   ```powershell
   cd C:\dev\aforo-airflow-lab
   copy .env.example .env
   notepad .env        # revisa PG_REPO_DIR y PG_FUENTE_DIR
   ```

3. **Construye e inicializa** (la primera vez tarda entre 10 y 20 minutos por PyTorch):

   ```powershell
   docker compose build
   docker compose up airflow-init
   docker compose up -d
   ```

4. **Abre las interfaces:**
   - Airflow → http://localhost:8080 (usuario `airflow`, contraseña `airflow`)
   - MLflow → http://localhost:5000

5. **Activa y ejecuta** el DAG `pg_aforo_pipeline` con el botón ▶ (*Trigger*). El reporte queda en `salidas\`.

Apagar: `docker compose down`. Borrar también el espacio de trabajo y la base de datos: `docker compose down -v`.

## Estructura

```
dags/pg_aforo_pipeline.py   el DAG
Dockerfile                  Airflow 3.3.2 + entorno aislado /opt/pg-venv
requirements-pg.txt         dependencias del proyecto de grado (versiones validadas)
docker-compose.yaml         compose oficial de Airflow 3.3.2; los cambios están marcados con [LAB]
.env.example                rutas locales (copiar a .env)
salidas/                    reportes de cada ejecución
docs/pitch.md               guion del pitch
```

## Validación

El DAG se ejecutó completo con `airflow dags test` en Airflow 3.3.2. Para esa prueba se usó el repositorio del proyecto de grado en la etiqueta `v0.1.0` y un zip sintético con los nombres reales de las 2.545 imágenes del manifiesto:

- `compuerta_demo = true` → rama **GO**: 34 tests OK, metadatos OK, 2.545 imágenes extraídas, humo registrado en MLflow y modelo `champion` registrado (≈ 10 min en 2 CPU).
- Valores por defecto → rama **NO-GO**: la caché evitó reextraer el zip (`ya_estaban: 2545`) y el reporte lista las clases que no alcanzan el umbral.
- Después de ambas ejecuciones, el repositorio del proyecto de grado seguía sin cambios (`git status` limpio).

Durante el desarrollo, la tarea `pruebas_unitarias` detuvo una ejecución en la que los umbrales de demostración se habían aplicado *antes* de las pruebas. Por eso existe la tarea `aplicar_perfil_local`, que corre después de los tests.
