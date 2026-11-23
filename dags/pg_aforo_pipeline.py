"""
Orquestación del pipeline MLOps del proyecto de grado (aforo vehicular DTC + RILSA).

El DAG ejecuta el código REAL del repositorio `aforo-dtc-rilsa`, pero:
  * lo lee en SOLO LECTURA (/opt/airflow/pg) y copia la versión etiquetada (p. ej. v0.1.0)
    a un espacio de trabajo propio: el repositorio de la tesis nunca se modifica;
  * corre sus comandos en un entorno virtual aislado (/opt/pg-venv), no en el Python de Airflow;
  * deja la trazabilidad de entrenamiento en MLflow (http://localhost:5000).

Flujo:
    preparar_workspace -> pruebas_unitarias -> verificar_metadatos -> aplicar_perfil_local -> construir_dataset
      -> teselar_sahi (opcional) -> entrenar_humo -> evaluar_compuerta
      -> decidir -> [registrar_campeon | registrar_no_go] -> publicar_reporte
"""

from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, Param, task

# Rutas dentro del contenedor (montadas en docker-compose.yaml). Se pueden sobreescribir por entorno.
PG_RO = os.environ.get("LAB_PG_RO", "/opt/airflow/pg")            # repositorio de la tesis (solo lectura)
FUENTE = os.environ.get("LAB_FUENTE", "/opt/airflow/fuente")      # zip de Roboflow (solo lectura)
WS = os.environ.get("LAB_WS", "/opt/airflow/workspace")           # volumen de trabajo
PG_WS = f"{WS}/pg"                                                # copia de la versión etiquetada
PY = os.environ.get("PG_PYTHON", "/opt/pg-venv/bin/python")       # entorno aislado del proyecto
SALIDAS = Path(os.environ.get("LAB_SALIDAS", "/opt/airflow/salidas"))
ZIP = "Aforos automaticos.v9-conjunto-tg.coco.zip"

# Variables de entorno comunes para los comandos del proyecto
ENV_PG = (
    "set -o pipefail; "
    f'export PYTHONPATH="{PG_WS}/src:{PG_WS}"; '
    f'export MLFLOW_TRACKING_URI="sqlite:///{WS}/mlflow/mlflow.db"; '
    f'export MLFLOW_ARTIFACT_ROOT="file://{WS}/mlflow/artefactos"; '
    f'export MLFLOW_DISABLE_AGENT_HINT=1; export YOLO_CONFIG_DIR="{WS}/.ultralytics"; '
    f'cd "{PG_WS}"; '
)

default_args = {
    "owner": "Juan Carlos Mora Segura",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="pg_aforo_pipeline",
    description="Pipeline MLOps del proyecto de grado: datos -> entrenamiento -> compuerta -> registro",
    start_date=datetime(2026, 11, 1),
    schedule=None,                 # manual; en producción: semanal o al llegar una versión nueva del dataset
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["proyecto-de-grado", "mlops", "yolo", "rilsa"],
    params={
        "version_pg": Param("v0.1.0", type="string",
                            description="Etiqueta git del proyecto de grado que se ejecuta"),
        "incluir_sahi": Param(False, type="boolean",
                              description="Generar también el dataset teselado SAHI (lento en CPU)"),
        "compuerta_demo": Param(False, type="boolean",
                                description="Relaja los umbrales de la compuerta para demostrar la rama GO "
                                            "con la corrida de humo. NO usar para resultados reales."),
    },
    doc_md=__doc__,
) as dag:

    @task.bash(retries=0)
    def preparar_workspace() -> str:
        """Copia la versión etiquetada del PG al espacio de trabajo (sin modificarla)."""
        return f"""
        set -euo pipefail
        VERSION="{{{{ params.version_pg }}}}"
        GIT="git -c safe.directory=* -C {PG_RO}"
        $GIT rev-parse --verify "$VERSION^{{commit}}" >/dev/null \\
          || {{ echo "La etiqueta $VERSION no existe en el repositorio del PG"; exit 1; }}
        rm -rf "{PG_WS}" && mkdir -p "{PG_WS}" "{WS}/mlflow/artefactos" "{WS}/cache/processed"
        $GIT archive "$VERSION" | tar -x -C "{PG_WS}"
        # El dataset procesado vive en una caché persistente (no se reextrae el zip en cada ejecución)
        rm -rf "{PG_WS}/data/processed" && ln -s "{WS}/cache/processed" "{PG_WS}/data/processed"
        COMMIT=$($GIT rev-parse --short "$VERSION^{{commit}}")
        echo "$VERSION $COMMIT" > "{PG_WS}/VERSION_EJECUTADA"
        echo "$VERSION@$COMMIT"
        """

    @task.bash
    def pruebas_unitarias() -> str:
        """Compuerta de calidad de código: si los tests fallan no se gasta cómputo."""
        return ENV_PG + f"{PY} -m pytest -q -p no:cacheprovider 2>&1 | tail -n 3"

    @task.bash
    def verificar_metadatos() -> str:
        """Huellas SHA-256 del maestro/manifiesto y partición sin fuga entre videos."""
        return ENV_PG + f"{PY} -m aforo.data.build_dataset --solo-informe > /dev/null && echo metadatos-ok"

    @task.bash(retries=0)
    def aplicar_perfil_local() -> str:
        """Ajusta la COPIA a esta máquina (CPU, lotes pequeños) DESPUÉS de las pruebas.

        Las pruebas corren sobre la versión publicada tal cual; el perfil solo afecta la ejecución.
        """
        return f"""
        set -euo pipefail
        {PY} - <<'PYEOF'
import yaml
p = "{PG_WS}/configs/params.yaml"
c = yaml.safe_load(open(p, encoding="utf-8"))
c["entrenamiento"].update(device="cpu", workers=2, batch=8)
yaml.safe_dump(c, open(p, "w", encoding="utf-8"), allow_unicode=True, sort_keys=False)
PYEOF
        if [ "{{{{ params.compuerta_demo }}}}" = "True" ]; then
          {PY} - <<'PYEOF'
import yaml
p = "{PG_WS}/configs/params.yaml"
c = yaml.safe_load(open(p, encoding="utf-8"))
c["aceptacion"] = {{"metrica": "map50", "por_defecto": 0.0, "por_clase": {{}}}}
yaml.safe_dump(c, open(p, "w", encoding="utf-8"), allow_unicode=True, sort_keys=False)
PYEOF
          echo "AVISO: compuerta en modo demostración (umbrales en 0)"
        fi
        echo "perfil: cpu, batch 8, compuerta_demo={{{{ params.compuerta_demo }}}}"
        """

    @task.bash(execution_timeout=timedelta(minutes=30))
    def construir_dataset() -> str:
        """Materializa el dataset YOLO desde el zip crudo (reanudable)."""
        return ENV_PG + f"""
        test -f "{FUENTE}/{ZIP}" || {{ echo "No encuentro {FUENTE}/{ZIP}. Revisa PG_FUENTE_DIR en .env"; exit 1; }}
        {PY} -m aforo.data.build_dataset --zip "{FUENTE}/{ZIP}" | tail -n 1
        """

    @task.bash(execution_timeout=timedelta(hours=2))
    def teselar_sahi() -> str:
        """Teselado SAHI. Si el parámetro incluir_sahi es falso, la tarea queda en 'skipped' (código 99)."""
        return ENV_PG + f"""
        if [ "{{{{ params.incluir_sahi }}}}" != "True" ]; then echo "SAHI omitido por parámetro"; exit 99; fi
        {PY} -m aforo.data.sahi_tiles | tail -n 1
        """

    @task.bash(execution_timeout=timedelta(hours=1), trigger_rule="none_failed")
    def entrenar_humo() -> str:
        """Corrida de humo (yolo11n, 3 épocas, 10 % del train) registrada en MLflow."""
        return ENV_PG + f"""
        {PY} -m aforo.models.train --humo 2>&1 | grep -E "Run .* terminado" | tail -n 1
        """

    @task.bash(retries=0)
    def evaluar_compuerta() -> str:
        """Compuerta go/no-go. Devuelve el código: 0 = GO, 2 = NO-GO, 1 = sin runs."""
        return ENV_PG + f"""
        set +e
        {PY} -m aforo.models.register --dry-run > "{WS}/compuerta.log" 2>&1
        RC=$?
        tail -n 2 "{WS}/compuerta.log"
        echo "$RC"
        """

    @task.branch
    def decidir(codigo: str) -> str:
        codigo = str(codigo).strip().splitlines()[-1]
        if codigo == "0":
            return "registrar_campeon"
        if codigo == "2":
            return "registrar_no_go"
        raise RuntimeError(f"La compuerta terminó con un código inesperado: {codigo}")

    @task.bash
    def registrar_campeon() -> str:
        """GO: registra el modelo en el Model Registry con alias champion."""
        return ENV_PG + f"{PY} -m aforo.models.register 2>&1 | tail -n 1"

    @task
    def registrar_no_go() -> str:
        """NO-GO: el modelo no se promueve; queda el detalle por clase en f2_runs.csv."""
        return "NO-GO: ningún run cumple el umbral de aceptación; no se promueve ningún modelo."

    @task(trigger_rule="none_failed_min_one_success")
    def publicar_reporte(version: str, **context) -> str:
        """Reporte Markdown de la ejecución en salidas/ (visible en Windows)."""
        ws = Path(PG_WS)
        comp = json.loads((ws / "reports/datos/composicion.json").read_text(encoding="utf-8"))
        runs_csv = ws / "reports/f2_runs.csv"
        runs = list(csv.DictReader(runs_csv.open(encoding="utf-8"))) if runs_csv.exists() else []
        compuerta = Path(WS, "compuerta.log").read_text(encoding="utf-8").strip().splitlines()
        run_id = context["run_id"]

        L = [f"# Ejecución `{run_id}`", "",
             f"- Versión del proyecto de grado: **{version.strip().splitlines()[-1]}**",
             f"- Parámetros: `{json.dumps(dict(context['params']), ensure_ascii=False)}`",
             f"- Compuerta: **{compuerta[-1] if compuerta else 'sin datos'}**", "",
             "## Dataset", "", "| | train | valid | test |", "|---|---|---|---|",
             "| Imágenes | " + " | ".join(str(comp["imagenes"].get(s, 0)) for s in ("train", "valid", "test")) + " |",
             "| Videos | " + " | ".join(str(comp["videos"].get(s, 0)) for s in ("train", "valid", "test")) + " |",
             "", "## Runs en MLflow", "", "| Run | mAP@0.5 test | Moto | Pasa | Falla en |", "|---|---|---|---|---|"]
        for r in runs:
            def f(k):
                return f"{float(r[k]):.3f}" if r.get(k) not in (None, "") else "—"
            L.append(f"| {r['run']} | {f('test_map50')} | {f('test_map50_Moto')} | {r['pasa']} | {r.get('fallan', '')} |")
        SALIDAS.mkdir(parents=True, exist_ok=True)
        nombre = "reporte_" + run_id.replace(":", "-").replace("+", "_") + ".md"
        (SALIDAS / nombre).write_text("\n".join(L) + "\n", encoding="utf-8")
        return nombre

    # ------------------------------------------------------------- dependencias
    version = preparar_workspace()
    tests = pruebas_unitarias()
    meta = verificar_metadatos()
    perfil = aplicar_perfil_local()
    datos = construir_dataset()
    sahi = teselar_sahi()
    humo = entrenar_humo()
    codigo = evaluar_compuerta()
    rama = decidir(codigo)
    go, nogo = registrar_campeon(), registrar_no_go()
    reporte = publicar_reporte(version)

    version >> tests >> meta >> perfil >> datos >> sahi >> humo >> codigo
    rama >> [go, nogo] >> reporte
