# Ejecución: e1_fan_in

Predicción y conclusión: `experiments/records/e1_fan_in.md`.

## Escenario

Sin fallos: contención en un receptor.

## Carga de trabajo

W3 Punto caliente: [1, 2, 4] emisores hacia un mismo receptor, 30 mensajes por emisor, todos a la vez.

## Configuración

3 nodos, ciclo de 200 ms, semilla 7. Ver run.json.

## Disparador del fallo

Ninguno. Lo que cambia entre rondas es solo el número de emisores simultáneos.

## Evidencia

summary.json (una entrada por ronda), messages.csv (una fila por mensaje), trace/.

## Resultado observado

1 emisor(es): 50.9 msg/s, p50 20.4 ms, p95 21.6 ms, estados {'delivered': 30}, recibidos 30/30, duplicados 0, en orden True. 2 emisor(es): 90.8 msg/s, p50 22.1 ms, p95 26.8 ms, estados {'delivered': 60}, recibidos 60/60, duplicados 0, en orden True. 4 emisor(es): 144.5 msg/s, p50 27.1 ms, p95 33.0 ms, estados {'delivered': 120}, recibidos 120/120, duplicados 0, en orden True.
