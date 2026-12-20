# Inyección de fallos en el RPC

Este documento explica cómo romper a propósito las llamadas de un dispositivo
para probar particiones, retrasos y pérdidas. Lo usan los scripts de
despliegue y las pruebas de integración.

El código está en `source/adapters/system/net/fault_hooks.py`.

## Idea

Las particiones se hacen con **reglas en nuestro propio RPC** que
bloquean ciertos destinos en cada proceso. No necesitan privilegios (a
diferencia de iptables), son deterministas y se deshacen borrándolas.

Las reglas actúan en **quien llama**: antes de cada llamada, `RpcClient`
pregunta si hay una regla para esa dirección. Basta con eso porque todas las
llamadas salen de un dispositivo: los nodos nunca llaman a nadie. Por eso
las reglas solo existen en los dispositivos.

```mermaid
flowchart LR
    subgraph izquierda["Lado izquierdo"]
        A["alice<br/>bloquea 3, 4, 5"]
        N1[node-1]
        N2[node-2]
    end
    subgraph derecha["Lado derecho"]
        B["bob<br/>bloquea 1, 2"]
        N3[node-3]
        N4[node-4]
        N5[node-5]
    end
    A --> N1
    A --> N2
    B --> N3
    B --> N4
    B --> N5
    A -. bloqueado .-x N3
    B -. bloqueado .-x N1
```

Con una partición 2|3, cada lado solo alcanza a los suyos. Solo el lado con
3 nodos puede aceptar escrituras (W = 3); en el otro, los mensajes esperan
en la cola del emisor.

## Cómo se activa

Las reglas solo se obedecen si el dispositivo arranca con la opción:

```bash
python -m source.composition.device_main --device alice --fault-injection
```

Entonces el dispositivo lee sus reglas de `<data_dir>/devices/<dispositivo>.faults`,
junto a su archivo `.control`. Sin la opción, ese archivo no se lee nunca,
diga lo que diga.

El dispositivo vuelve a leer el archivo cada vez que cambia, así que las
reglas se cambian **mientras funciona**. Sin archivo, o con un archivo sin
reglas, no hay ningún fallo: borrarlo lo devuelve todo a la normalidad.

## El archivo de reglas

JSON estricto. `seed` es opcional.

```json
{"seed": 7,
 "rules": [
   {"to": ["127.0.0.1:7103", "node-4"], "action": "block"},
   {"to": ["node-1"], "action": "delay", "ms": 300},
   {"to": ["node-2"], "action": "drop", "what": "answer", "probability": 0.5}
 ]}
```

| Campo | Significado |
|---|---|
| `to` | Destinos: `host:port` (esa dirección) o `host` (cualquier puerto de ese host, por ejemplo el nombre de un contenedor) |
| `action` | `block`, `delay` o `drop` |
| `ms` | Solo en `delay`: cuánto esperar antes de la llamada, de 1 a 60 000 |
| `what` | Solo en `drop`: qué mitad se pierde, `request` (por defecto) o `answer` |
| `probability` | En `delay` y `drop`, con qué frecuencia se aplica, de 0 a 1 (por defecto 1). `block` se aplica siempre |
| `seed` | Hace repetibles las decisiones al azar de `probability` |

Se aplica la **primera** regla cuyo `to` contiene el destino. Si ninguna lo
contiene, no hay fallo.

## Qué hace cada acción

| Acción | Resultado de la llamada | ¿El nodo la ve? |
|---|---|---|
| `block` | `unreachable` al momento, como si no escuchara nadie | No |
| `delay` | La llamada normal, después de esperar `ms`. Tiene que terminar dentro de su propio plazo; si no, `timeout` | Sí, más tarde |
| `drop` con `what: request` | `timeout` al acabar el plazo: la petición se perdió | No |
| `drop` con `what: answer` | `timeout` al acabar el plazo: la respuesta se perdió | Sí, y la ejecuta |

Para la membresía, `block` cuenta como nodo caído y `drop` como plazo
agotado, igual que un fallo real. Si la llamada de un `drop` con
`what: answer` no recibe respuesta de todas formas (el nodo está caído), se
devuelve lo que pasó realmente.

## Cómo escribir las reglas desde Python

```python
from source.adapters.system.net.fault_hooks import (
    Action,
    FaultRule,
    destinations,
    faults_file,
    write_rules,
)

path = faults_file(config.devices_dir(), "alice")
right = [config.cluster.address_of(node) for node in right_side]
write_rules(path, [FaultRule(destinations(right), Action.BLOCK)])  # partir
path.unlink()  # volver
```

`write_rules` reemplaza el archivo de una vez (`os.replace`), así que el
dispositivo nunca lee un archivo a medias.

## Si el archivo está mal

Un archivo que no se puede leer como reglas (escrito a mano con una errata,
o con un campo que no corresponde) **no cambia nada**: se siguen usando las
reglas que había y se registra `fault.rules_invalid` una sola vez. Los
eventos están en [docs/logging.md](../logging.md).

## Límites

- Las reglas solo cubren las llamadas que salen del dispositivo. Una
  partición entre dispositivos y nodos es completa porque los nodos no
  llaman a nadie.
- La vía directa entre dos dispositivos también pasa por las reglas. Su
  puerto es libre y cambia en cada inicio de sesión, así que se bloquea por
  host: en Docker, el nombre del contenedor; con procesos locales lanzados
  con `fault_injection=True`, la dirección de loopback propia de cada
  dispositivo (`127.0.1.1`, `127.0.1.2`…).
- Un aislamiento completo de un contenedor se hace con
  `docker network disconnect`. Con procesos locales no hay red que dejar, y
  se hace con estas reglas ([fallos-locales.md](fallos-locales.md)).
