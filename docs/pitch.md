# Pitch — Laboratorio Apache Airflow (≈ 3 minutos)

## 1. El problema (30 s)

En Cali, los aforos vehiculares se siguen haciendo a mano, con la codificación RILSA. Mi proyecto de grado los automatiza con visión por computador: un detector YOLO, un tracker y una capa de conteo direccional.

Pero un modelo que solo corre en mi notebook no le sirve a nadie. Cada vez que llega una versión nueva del dataset hay que repetir ocho pasos a mano, en orden, y verificar cada uno: probar, validar, construir, entrenar, evaluar, decidir, registrar y reportar.

## 2. La solución (45 s)

Apache Airflow convierte esos ocho pasos en **un solo flujo automático**: el DAG `pg_aforo_pipeline`.

*Mostrar el grafo en la interfaz de Airflow.*

- Cada caja es una tarea con dependencias, reintentos y logs propios.
- Si los tests fallan, **no se gasta ni un minuto de cómputo**. Esto ocurrió de verdad durante el desarrollo: la compuerta de calidad detectó una configuración mal aplicada y detuvo el flujo.
- La compuerta go/no-go decide sola si el modelo merece producción.

## 3. Lo que lo hace confiable (45 s)

| Riesgo típico | Cómo lo resuelve |
|---|---|
| "En mi máquina sí funcionaba" | Airflow ejecuta la **etiqueta git** `v0.1.0`, no la carpeta del día |
| Romper el proyecto al automatizarlo | El proyecto se monta en **solo lectura**: cero líneas modificadas |
| Choque de librerías (PyTorch vs Airflow) | **Entorno virtual aislado** dentro de la imagen |
| No saber qué modelo se entrenó con qué | Cada corrida queda en **MLflow** con commit y huella del dataset |

## 4. Demostración (45 s)

1. *Trigger* con los parámetros por defecto → el humo termina en **NO-GO**. Es lo correcto: 3 épocas no alcanzan el umbral.
2. *Trigger* con `compuerta_demo = true` → rama **GO**: el modelo se registra como `champion`.
3. Abrir MLflow (http://localhost:5000): las dos corridas, con sus métricas por clase.
4. Abrir `salidas/reporte_….md`.

## 5. Cierre (15 s)

El mismo DAG, con la GPU y el diseño factorial completo, es la Fase 2 de mi proyecto de grado. Airflow no cambió mi proyecto: lo volvió **repetible**.
