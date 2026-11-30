# Registro experimental: e2_node_crash

Los datos medidos de la última ejecución están en
[`results/e2_node_crash/observed.md`](../results/e2_node_crash/observed.md).

## Predicción

Escrita antes de ejecutar. Es la misma configuración que E0 (3 nodos, semilla
7, ciclo de 200 ms) y el receptor está desconectado, así que todo va por los
buzones. Lo único que cambia es que fallan los nodos de servicio, en tres
fases:

1. **Un nodo muere y Ray lo reinicia** (en medio de una ráfaga de envíos). Ray
   levanta un proceso nuevo en uno o dos segundos. Ningún envío lo nota: los
   otros dos nodos bastan para el quórum, así que los 50 vuelven como
   aceptados. Como mucho, los que estaban en curso al morir el nodo tardan
   algo más.
2. **Un nodo caído y sin reiniciar.** Los 50 envíos vuelven como aceptados,
   con una latencia parecida a la de E0 por los buzones (p50 ≈ 17 ms). Puede
   que el p95 suba un poco, porque ahora hacen falta los dos nodos que quedan y
   no sobra ninguno.
3. **Dos nodos caídos.** No hay quórum. Los 50 envíos vuelven al momento como
   en cola, y no se pierde ninguno: el primero se reintenta con espera
   exponencial y los demás esperan detrás. Cuando vuelve uno de los nodos, la
   cola se vacía en el siguiente reintento del primero, como mucho unos 8 s
   después (la espera tras el cuarto intento fallido). Los 50 se aceptan en
   una sola vuelta.

Al final vuelven los nodos y el receptor se conecta. Recibe los 150 mensajes,
sin duplicados y en orden, y el emisor acaba viéndolos todos como entregados.
Ray solo aporta el reinicio de la fase 1; las fases 2 y 3 las resuelven el
quórum y la cola de reintentos del cliente.

## Conclusión

Las cifras exactas de esta ejecución están en
[`results/e2_node_crash/observed.md`](../results/e2_node_crash/observed.md) y
en la subsección E2 del reporte, que las toma de la evidencia con
`python -m experiments.e2_report`.

La predicción se cumple en cuanto a la corrección: **no se pierde ningún
mensaje en ninguna fase**. El receptor recibe los 150, sin duplicados y en
orden, y el emisor los ve todos como entregados. En las dos fases con un nodo
caído, los 100 envíos vuelven como aceptados. Con dos nodos caídos, los 50
vuelven como en cola y se aceptan todos cuando vuelve un nodo.

Por fases:

1. **Reinicio por Ray.** El proceso nuevo del nodo responde poco más de un
   segundo después de morir el anterior, y los envíos vuelven como aceptados.
   La predicción falla en un punto: el envío que sale justo después de la
   caída tarda más de un segundo. No es Ray: en una prueba aislada, `ray.wait`
   devuelve las dos respuestas de los nodos vivos en milisegundos aunque el
   tercero se esté reiniciando. Lo retiene el propio cliente. Una operación de
   su bucle periódico que espera a **todos** los nodos (el *ping* de membresía
   o la recogida) se queda esperando al nodo que se reinicia, y el envío
   espera detrás de ella porque el cliente atiende todo con un único candado.
   En la traza, el mensaje se acepta en su primer intento, justo después de
   que el cliente registra el fallo del nodo.
2. **Un nodo caído.** Se cumple: la latencia apenas cambia respecto a E0 por
   los buzones. El nodo caído no cuesta tiempo, porque su llamada falla al
   momento, sin esperar el plazo.
3. **Dos nodos caídos.** Se cumple. Los envíos vuelven en cola en unos
   milisegundos, porque solo se guardan en la cola local: el primero ocupa el
   turno y los demás esperan detrás. El primero falla varias veces, con
   esperas crecientes. Cuando vuelve el nodo, el siguiente reintento lo
   acepta, y los demás salen en la misma vuelta. El retraso tras la vuelta del
   nodo no depende de este, sino de la espera en curso del primer mensaje,
   que crece con cada intento fallido.

Dos observaciones que no estaban en la predicción:

- **La renovación de la presencia no tiene espera exponencial.** Con dos
  nodos caídos, el emisor intenta renovar su presencia en cada vuelta del
  bucle, sin quórum. No rompe nada, pero es tráfico inútil contra el nodo que
  queda. Si la caída hubiera durado más de unos 20 s, el emisor habría
  aparecido como desconectado.
- **La recogida va por rondas de 100.** Al conectarse, el receptor recoge 100
  mensajes y los 50 restantes en la siguiente ronda, 10 s después.

Ray aporta una sola cosa: el reinicio del proceso del nodo, con su nombre y sus
datos. Que no se pierda nada, ni con uno ni con dos nodos caídos, se debe a
mecanismos propios: el quórum, la cola duradera con reintentos, el orden por
conversación y la deduplicación.

## Incertidumbre restante

- **Una sola ejecución en una sola máquina**, sin latencia de red.
- **El retraso tras la vuelta de un nodo depende del momento** en que vuelve
  respecto a la espera exponencial. Para acotarlo habría que repetir la fase 3
  con distintas duraciones de la caída.
- **Solo se probaron caídas de procesos**, no particiones de red, en las que
  un nodo sigue vivo pero no responde. En ese caso las llamadas agotarían el
  plazo de 2 s en lugar de fallar al momento.
- **Con los registros a nivel INFO** no se distingue qué operación del bucle
  (*ping* o recogida) retuvo el envío más lento.
