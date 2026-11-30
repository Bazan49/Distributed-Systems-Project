# Registro experimental: e1_fan_in

Los datos medidos de la última ejecución están en
[`results/e1_fan_in/observed.md`](../results/e1_fan_in/observed.md).

## Predicción

El receptor guarda los mensajes de uno en uno, así que la latencia crece con el
número de emisores mientras el rendimiento total se estabiliza. Si la cola de
espera supera el plazo de 1,5 s, algunos envíos caen a los buzones; aun así
todo llega, sin duplicados y en el orden de cada emisor.

## Conclusión

La predicción se cumple en parte.

**La contención existe, pero con esta carga es pequeña.** La latencia crece con
el número de emisores, como se predijo:

| Emisores | p50 | p95 | Total | Por emisor |
|---|---|---|---|---|
| 1 | 20,4 ms | 21,6 ms | 50,9 msg/s | 50,9 msg/s |
| 2 | 22,1 ms | 26,8 ms | 90,8 msg/s | 45,4 msg/s |
| 4 | 27,1 ms | 33,0 ms | 144,5 msg/s | 36,1 msg/s |

Con cuatro emisores, el rendimiento total es 2,8 veces el de uno. Cada emisor
envía más despacio, porque el receptor atiende los mensajes de uno en uno.

**El rendimiento total no se estabiliza.** Sigue creciendo con cuatro emisores,
así que el receptor no llega a saturarse con esta carga. Ningún envío se acerca
al plazo de 1,5 s (el máximo es 46,7 ms), y los 210 mensajes van por la vía
directa.

**La entrega es correcta en todas las rondas.** Llegan los 210 mensajes, sin
duplicados y en el orden de cada emisor.

## Incertidumbre restante

- **Punto de saturación:** no se alcanzó. Para encontrarlo hacen falta más
  emisores, con más carga de la que permite una sola máquina.
- **Una sola máquina:** los procesos (3 nodos, el receptor y hasta 4 emisores)
  comparten la CPU, así que parte de la contención medida es de CPU, no del
  receptor.
- **Una sola ejecución:** en ejecuciones de prueba anteriores, el aumento con
  cuatro emisores varió entre 2,5 y 3,2 veces, así que las cifras son
  indicativas.
