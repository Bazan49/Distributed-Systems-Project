# Ejecución: e2_node_crash

Predicción y conclusión: `experiments/records/e2_node_crash.md`.

## Escenario

F1 Caída de nodos de servicio: un nodo que Ray reinicia, un nodo caído y dos nodos caídos.

## Carga de trabajo

W1 Sanity secuencial por los buzones (receptor desconectado): un emisor, un receptor, 50 mensajes por fase, uno tras otro.

## Configuración

3 nodos, 2 dispositivos, ciclo de 200 ms, semilla 7; dos nodos caídos durante 10.0 s. Ver run.json.

## Disparador del fallo

crash_node(node-1) tras 10 envíos de la primera fase; kill_node(node-2) antes de la segunda; kill_node(node-3) antes de la tercera; restart_node(node-3) tras 10.0 s y después restart_node(node-2). Horas exactas en summary.json (faults).

## Evidencia

messages.csv (una fila por mensaje, con la fase y, en la tercera, cuándo se aceptó), summary.json, trace/ (logs de cada proceso).

## Resultado observado

Reinicio por Ray: el nodo volvió en 1.231 s; envíos p50 23.6 ms, p95 160.3 ms, máximo 1157.8 ms; estados {'accepted': 50}. Un nodo caído: p50 18.8 ms, p95 20.7 ms; estados {'accepted': 50}. Dos nodos caídos: p50 10.4 ms; estados {'queued': 50}; 50 seguían en cola al volver el nodo; aceptados entre 0.713 y 0.713 s después. Recibidos 150 de 150, duplicados 0, en orden: True. Estados finales {'delivered': 150}; todos confirmados al emisor en 0.02 s.
