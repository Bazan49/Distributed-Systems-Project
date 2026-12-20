# Los mismos fallos con procesos locales

Las pruebas automáticas y los experimentos sin Docker usan los mismos
fallos que `deploy/cluster.py`: matar, parar, aislar y partir. Las órdenes
tienen los mismos nombres y hacen lo mismo, así que un escenario se escribe
una vez y funciona en los dos modos.

El código está en `source/composition/local_faults.py`.

```python
from source.composition.launcher import launch, load_launch_config
from source.composition.local_faults import LocalFaults

config = load_launch_config("config/cluster.json", ["alice", "bob"])
with launch(config, fault_injection=True) as cluster:
    faults = LocalFaults(cluster)
    faults.kill(["node-2"])
    faults.partition(
        [["node-1", "node-2", "alice"], ["node-3", "node-4", "node-5", "bob"]]
    )
    faults.rejoin()
```

En las pruebas: `local_cluster(fault_injection=True)` y
`LocalFaults(cluster)`.

## Las órdenes en los dos modos

| Orden | En Docker (`deploy/cluster.py`) | Con procesos locales (`LocalFaults`) |
|---|---|---|
| `kill` | SIGKILL al programa; Docker lo vuelve a arrancar (`on-failure`) | SIGKILL al proceso; la orden lo vuelve a arrancar al momento |
| `stop` | `docker stop`: SIGTERM y sigue caído | SIGTERM y sigue caído |
| `start` | `docker start` y espera READY | Lo arranca igual que la primera vez y espera READY |
| `isolate` | `docker network disconnect` | Reglas en todos los dispositivos (ver abajo) |
| `rejoin` | `docker network connect` y quita las reglas | Lo saca del aislamiento y de la partición |
| `partition` | Reglas en los dispositivos listados | Las mismas reglas |
| `logs` | `docker cp` de `/data/logs` de cada contenedor | Copia los `.jsonl` de cada proceso |

- **En los dos modos, `kill` termina cuando el proceso nuevo dice READY**,
  sobre los mismos datos: un nodo reabre sus bases de datos y un dispositivo
  su almacén. El log muestra los dos arranques (`node-2#1`, `node-2#2`).
- **Qué bloquea cada dispositivo se decide igual en los dos modos.**
  `source/composition/partitions.py` lo calcula a partir de los lados, y lo
  usan las dos implementaciones. También rechaza igual una partición sin
  sentido: un solo lado, un lado vacío, un nombre repetido o ningún
  dispositivo.
- Una prueba comprueba que las dos clases tienen las mismas órdenes con los
  mismos parámetros (`ClusterFaults`).

## Por qué cada dispositivo tiene su propia dirección

En Docker, una regla bloquea un dispositivo por el nombre de su contenedor,
sea cual sea el puerto de su vía directa. En local todos estarían en
`127.0.0.1`, y bloquear ese host lo bloquearía todo. Por eso, con
`fault_injection=True`, el lanzador da a cada dispositivo **su propia
dirección de loopback** (`127.0.1.1` para el primero, `127.0.1.2` para el
segundo…). En Linux toda la red `127.0.0.0/8` es local, sin configurar nada.

Los nodos se bloquean por su dirección (`127.0.0.1:<puerto>`), que no cambia.

## Aislar sin red

Con procesos locales no hay una red de la que desconectarse. Como los nodos
nunca llaman a nadie, basta con las reglas de los dispositivos:

```mermaid
flowchart LR
    subgraph nodo["isolate node-3"]
        A1[alice] -. bloquea .-x N3[node-3]
        B1[bob] -. bloquea .-x N3
    end
    subgraph disp["isolate bob"]
        B2["bob<br/>bloquea todo"]
        A2[alice] -. bloquea .-x B2
    end
```

- **Un nodo aislado** queda bloqueado por todos los dispositivos.
- **Un dispositivo aislado** bloquea todos los nodos y dispositivos, y todos
  los demás dispositivos lo bloquean a él.

Las reglas de cada dispositivo se vuelven a escribir tras cada orden a partir
del estado (quién está aislado y la partición). Así, un aislamiento y una
partición se suman, y un dispositivo parado encuentra sus reglas al volver.

## Lo que comprueban las pruebas

`tests/composition/test_local_faults.py`:

- **Las reglas escritas**, sin arrancar procesos: nodo aislado, dispositivo
  aislado, partición más aislamiento, `rejoin` de un nombre y de todo, y
  órdenes sin sentido que no cambian nada.
- **Con procesos reales:**
  - `kill` de un nodo y de un dispositivo: proceso nuevo, mismo almacén y
    dos arranques en el log;
  - `stop` deja el nodo sin responder hasta `start`;
  - **la partición 2|3**: alice (lado de 2 nodos) se queda en `queued`,
    bob (lado de 3) en `accepted`, y tras `rejoin` llegan los dos mensajes;
  - un dispositivo aislado no recibe nada hasta `rejoin`.

El mismo escenario de la partición se probó a mano en Docker con
`deploy/cluster.py`, con el mismo resultado: `queued`, `accepted` y los dos
mensajes entregados tras `rejoin`.
