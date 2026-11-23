# =====================================================================
# Imagen del laboratorio: Apache Airflow 3.3.2 + entorno virtual aislado
#
# El stack del proyecto de grado (Ultralytics, PyTorch, MLflow, SAHI) NO se instala
# en el Python de Airflow: tiene dependencias que chocan con las de Airflow
# (SQLAlchemy, FastAPI, pandas...). Va en un entorno virtual propio, /opt/pg-venv,
# y las tareas del DAG lo invocan explícitamente. Así Airflow y el proyecto
# evolucionan sin romperse mutuamente.
# =====================================================================
FROM apache/airflow:3.3.2

USER root
# git: copiar la versión etiquetada del PG | libgl1/libglib: OpenCV (Ultralytics)
RUN apt-get update \
 && apt-get install -y --no-install-recommends git libgl1 libglib2.0-0 \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && python -m venv /opt/pg-venv \
 && mkdir -p /opt/airflow/workspace/mlflow /opt/airflow/salidas \
 && chown -R airflow:0 /opt/pg-venv /opt/airflow/workspace /opt/airflow/salidas

USER airflow
COPY requirements-pg.txt /tmp/requirements-pg.txt
# PyTorch en su versión CPU (imagen ~2 GB más liviana que la de CUDA)
RUN /opt/pg-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/pg-venv/bin/pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch torchvision \
 && /opt/pg-venv/bin/pip install --no-cache-dir -r /tmp/requirements-pg.txt

ENV PG_PYTHON=/opt/pg-venv/bin/python
