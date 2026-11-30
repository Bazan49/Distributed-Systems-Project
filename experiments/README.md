# Experimentos

Experimentos reproducibles sobre un clúster de Ray real: nodos de servicio y
dispositivos, cada uno en su propio proceso.

## Experimentos de concurrencia (clientes)

| Script | Escenario | Qué cambia respecto a la línea base | Pregunta |
|---|---|---|---|
| `e0_baseline.py` | F0 Línea base · W1 | Nada | ¿Cuánto tarda un envío por la vía directa y por los buzones? |
| `e1_fan_in.py` | W3 Punto caliente | Número de emisores hacia un mismo receptor | ¿Cuánta contención hay en un receptor? |

## Experimentos de fallos (nodos de servicio)

| Script | Escenario | Qué cambia respecto a la línea base | Pregunta |
|---|---|---|---|
| `e2_node_crash.py` | F1 Caída de nodos · W1 por los buzones | Los nodos de servicio fallan: uno que Ray reinicia, uno caído y dos caídos | ¿Se pierde algo? ¿Cuánto tarda en recuperarse? |

## Cómo ejecutarlos

Desde la raíz del proyecto, con el entorno virtual activado. Cada script
arranca y detiene su propio clúster:

```bash
python -m experiments.e0_baseline
python -m experiments.e1_fan_in
RAY_memory_usage_threshold=0.99 python -m experiments.e2_node_crash
python -m experiments.e2_report   # las cifras de E2 para el reporte (sections/e2_datos.tex)
```

Opciones comunes: `--nodes` (nodos de servicio), `--seed`, `--tick-ms`
(período del bucle de cada dispositivo) y `--out` (carpeta de resultados).
`--help` muestra las de cada experimento.

Cada dispositivo es un proceso. Con poca memoria libre, Ray puede detener
procesos (`OutOfMemoryError`): conviene cerrar otros programas, o ejecutar con
`RAY_memory_usage_threshold=0.99`.

## Qué produce cada ejecución

En `results/<experimento>/`:

| Archivo | Contenido |
|---|---|
| `observed.md` | La parte medida del registro experimental: escenario, carga, configuración, disparador, evidencia y resultado observado |
| `run.json` | Parámetros, semilla, commit de git, versiones de Ray y Python, máquina. `dirty` indica si había cambios sin confirmar en el código del que depende el resultado: `source/`, `experiments/*.py` y `pyproject.toml` |
| `messages.csv` | Una fila por mensaje enviado: cuándo, cuánto tardó y con qué estado volvió |
| `summary.json` | Las métricas agregadas: latencias (p50, p95, máximo, media), estados con que volvieron los envíos, y la comprobación de la entrega (recibidos, duplicados, orden). En E1, una entrada por ronda con los mensajes por segundo |
| `trace/` | El registro JSON de cada proceso de la ejecución, para seguir un mensaje con `python -m tools.logview trace/*.jsonl --msg <id>` |

Ejecutar un experimento de nuevo reemplaza sus resultados.

## Registro de cada experimento

El registro experimental tiene dos partes:

- **`records/<experimento>.md`**, escrito a mano y que ninguna ejecución toca:
  la predicción (antes de ejecutar), la conclusión (después de analizar los
  resultados) y la incertidumbre restante.
- **`results/<experimento>/observed.md`**, generado en cada ejecución: lo que
  se configuró y lo que se midió.
