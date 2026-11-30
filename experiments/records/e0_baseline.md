# Registro experimental: e0_baseline

Los datos medidos de la última ejecución están en
[`results/e0_baseline/observed.md`](../results/e0_baseline/observed.md).

## Predicción

Por la vía directa, cada envío vuelve como entregado en pocos milisegundos. Por
los buzones tarda más, porque espera la confirmación de dos de los tres nodos,
y vuelve como aceptado. Al conectarse el receptor llegan todos, sin duplicados
y en orden, y el emisor recibe los acuses.

## Conclusión

La predicción se cumple en cuanto a la corrección. Los 50 envíos por la vía
directa vuelven como entregados, y los 50 envíos por los buzones vuelven como
aceptados. Al conectarse el receptor, recibe los 100 mensajes, sin duplicados y
en orden. El receptor confirma los 50 mensajes que fueron por los buzones con
un solo acuse de recibo, que lleva la lista de sus identificadores, porque los
recogió en una sola recogida. Según la traza, el emisor los ve como entregados
unos 80 ms después de que el receptor guarde el último.

La predicción falla en cuanto a la latencia. La vía de los buzones (p50
16,8 ms) no es más lenta que la directa (p50 19,6 ms). Las dos escriben en
disco una vez. La vía directa pasa por dos procesos, el buzón de entrada y el
dispositivo del receptor, y espera la respuesta de este. La vía de los buzones
escribe en los nodos en paralelo y espera a dos de ellos. En una sola máquina,
sin latencia de red, esperar a dos nodos no cuesta más que el salto adicional
de la vía directa. La diferencia prevista depende de la red, que este montaje
no tiene.

Estas cifras son la referencia con la que se compara E1.

## Incertidumbre restante

- **Una sola máquina:** no hay latencia de red real entre procesos, así que la
  comparación entre las dos vías no se puede extrapolar a una red.
- **Una sola ejecución:** las latencias varían algunos milisegundos de una
  ejecución a otra, así que las cifras son indicativas.
