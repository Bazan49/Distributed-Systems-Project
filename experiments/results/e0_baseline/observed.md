# Ejecución: e0_baseline

Predicción y conclusión: `experiments/records/e0_baseline.md`.

## Escenario

F0 Línea base: sin fallos.

## Carga de trabajo

W1 Sanity secuencial: un emisor, un receptor, 50 mensajes por cada camino, uno tras otro.

## Configuración

3 nodos, 2 dispositivos, ciclo de 200 ms, semilla 7. Ver run.json.

## Disparador del fallo

Ninguno. El receptor cierra sesión para la segunda fase.

## Evidencia

messages.csv (una fila por mensaje), summary.json, trace/ (logs de cada proceso).

## Resultado observado

Vía directa: p50 19.6 ms, p95 22.6 ms; estados {'delivered': 50}. Buzones: p50 16.8 ms, p95 19.0 ms; estados {'accepted': 50}. Recibidos 100 de 100, duplicados 0, en orden: True. Todos confirmados al emisor en 0.01 s.
