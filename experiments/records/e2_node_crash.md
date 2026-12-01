# Registro experimental: e2_node_crash

Los datos medidos de la última ejecución están en
[`results/e2_node_crash/observed.md`](../results/e2_node_crash/observed.md).

## Predicción

1. **Un nodo muere y Ray lo reinicia**, en medio de una ráfaga de envíos. Ray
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

Al conectarse, el receptor recibe los 150 mensajes, sin duplicados y en orden,
y el emisor acaba viéndolos todos como entregados. Ray solo aporta el reinicio
de la fase 1; las fases 2 y 3 las resuelven el quórum y la cola de reintentos
del cliente.

## Conclusión

La predicción se cumple en cuanto a la corrección: no se pierde ningún mensaje
en ninguna fase. El receptor recibe los 150, sin duplicados y en orden, y el
emisor los ve todos como entregados.

| Fase | p50 | p95 | Máximo | Estado al volver |
|---|---|---|---|---|
| E0, por los buzones | 16,8 ms | 19,0 ms | 21,1 ms | 50 aceptados |
| Reinicio por Ray | 16,4 ms | 23,1 ms | 1049,9 ms | 50 aceptados |
| Un nodo caído | 15,5 ms | 18,5 ms | 20,1 ms | 50 aceptados |
| Dos nodos caídos | 6,5 ms | 10,2 ms | 20,1 ms | 50 en cola |

1. **Reinicio por Ray.** Ray arranca el proceso nuevo 0,12 s después de la
   caída (`actor.restarted` a las 15.199 en `trace/node-1.jsonl`), antes de lo
   previsto. El `ray_recovery_s` de 1,22 s de `summary.json` no mide el
   reinicio: es lo que tardó `crash_node` en recibir respuesta del proceso
   nuevo. La predicción falla en un punto: el envío que sale justo después de
   la caída tarda 1,05 s. Lo retiene el propio envío. Antes de depositar el
   mensaje, el cliente consulta a los nodos si el receptor está conectado, y
   esa consulta espera la respuesta de los tres. Los nodos 2 y 3 responden en
   milisegundos, pero la llamada al nodo 1 iba al proceso que acababa de
   morir, y Ray no la da por fallida hasta un segundo después, aunque el
   proceso nuevo ya esté arrancado: antes de fallar una llamada cuya conexión
   se cortó, Ray espera hasta 1 s a saber por qué murió el actor (parámetro
   `timeout_ms_task_wait_for_death_info`). En la traza, el mensaje entra en la
   cola 3 ms después de la caída, el proceso nuevo arranca a las 15.199, el
   cliente marca el nodo 1 como sospechoso a las 16.110 y el mensaje se acepta
   16 ms después, en su primer intento. El depósito no tiene este problema
   porque se conforma con dos respuestas. La consulta podría seguir en cuanto
   llega un registro vigente o en cuanto dos nodos responden que no lo tienen:
   si se equivoca, el mensaje solo cambia de vía.
2. **Un nodo caído.** Se cumple, y el p95 tampoco sube: la latencia no empeora
   respecto a E0, porque el nodo 2 ya está muerto del todo cuando empiezan los
   envíos, y la llamada a un nodo que ya se sabe muerto falla al momento, sin
   agotar el plazo.
3. **Dos nodos caídos.** Se cumple. El primer mensaje falla 4 veces, con
   esperas de 0,9, 1,2, 3,2 y 6,8 s. Se acepta 2,2 s después de que vuelva el
   nodo, y los 50 salen en la misma vuelta. Ese retraso no depende del nodo,
   sino de la espera en curso del primer mensaje.

Dos efectos que no estaban en la predicción:

- **La presencia se renueva sin espera exponencial.** Sin quórum, el emisor lo
  intenta en cada vuelta de su bucle: 15 veces en 3,1 s, una por vuelta de
  200 ms (el experimento usa 200 ms; el valor por defecto es 500 ms). No rompe
  nada, pero es tráfico inútil contra el nodo que queda. Con una caída de más
  de unos 20 s, el emisor aparecería como desconectado.
- **La recogida va por rondas de 100.** Al conectarse, el receptor recoge 100
  mensajes y los 50 restantes en la ronda siguiente, 10 s después.

Como se predijo, Ray aporta solo el reinicio del proceso del nodo, con su
nombre y sus datos, y lo hace en 0,12 s. Lo que tarda un segundo es que falle
una llamada que iba al proceso muerto. Que no se pierda nada se debe a
mecanismos propios: el quórum, la cola duradera con reintentos, el orden por
conversación y la deduplicación.

## Incertidumbre restante

- **Una sola ejecución en una sola máquina**, sin latencia de red.
- **El retraso tras la vuelta de un nodo depende del momento** en que vuelve
  respecto a la espera exponencial. Para acotarlo habría que repetir la fase 3
  con distintas duraciones de la caída.
- **El segundo que tarda en fallar una llamada en curso** se atribuye al
  parámetro `timeout_ms_task_wait_for_death_info` de Ray (1 s por defecto). No
  se repitió E2 con un valor menor para confirmarlo: con
  `RAY_timeout_ms_task_wait_for_death_info=100`, el envío lento debería bajar
  a unas décimas de segundo.
- **Solo se probaron caídas de procesos**, no particiones de red, en las que un
  nodo sigue vivo pero no responde. En ese caso las llamadas agotarían el plazo
  de 2 s en lugar de fallar.
