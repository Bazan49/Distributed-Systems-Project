# El clúster en Docker

`deploy/cluster.py` levanta el clúster entero en Docker con una orden y lo
rompe a propósito: matar, parar, aislar y partir. Usa solo la CLI de Docker,
sin compose. La imagen está explicada en [imagen-docker.md](imagen-docker.md).
Las mismas órdenes existen para procesos locales
([fallos-locales.md](fallos-locales.md)).

```bash
python -m deploy.cluster up --devices alice bob
python -m deploy.cluster status
python -m deploy.cluster down
```

## Cómo queda el clúster

```mermaid
flowchart TB
    subgraph red["Red de Docker p08"]
        N1["node-1"]
        N2["node-2"]
        N3["node-3"]
        N4["node-4"]
        N5["node-5"]
        A["alice<br/>--fault-injection"]
        B["bob<br/>--fault-injection"]
    end
    N1 --- V1[("p08-node-1")]
    N2 --- V2[("p08-node-2")]
    N3 --- V3[("p08-node-3")]
    N4 --- V4[("p08-node-4")]
    N5 --- V5[("p08-node-5")]
    A --- VA[("p08-alice")]
    B --- VB[("p08-bob")]
```

Cada contenedor:

- **se llama como su nodo o dispositivo**, también como nombre de host. Así
  los demás lo alcanzan por ese nombre (`node-1:7000`, `alice`);
- **tiene su propio volumen** `p08-<nombre>` en `/data`, con sus bases de
  datos, sus logs y su número de arranque;
- **se reinicia solo si su proceso muere** (`--restart on-failure`), pero no
  si alguien lo para;
- **lleva `--init`**: un proceso mínimo (tini) es el PID 1 y el programa es
  su hijo. Por eso `kill` puede matar el programa como en un fallo real, y el
  SIGTERM de `docker stop` llega al programa.

Los dispositivos arrancan con `--fault-injection`, para que `partition`
pueda darles reglas.

## Las órdenes

| Orden | Qué hace | Cómo vuelve |
|---|---|---|
| `up [--devices …] [--no-build] [--fast-kdf]` | Construye la imagen, crea la red y arranca los 5 nodos y luego los dispositivos. Espera el READY de cada uno | `down` |
| `status` | Estado de cada contenedor y si está en la red | — |
| `kill NOMBRE…` | Mata el programa con SIGKILL, como un fallo. Docker lo vuelve a arrancar y la orden espera su nuevo READY | Solo |
| `stop NOMBRE…` | `docker stop`: se cierra limpio y sigue caído | `start` |
| `start NOMBRE…` | Arranca un contenedor parado y espera su READY | — |
| `isolate NOMBRE…` | Lo saca de la red: ni lo alcanzan ni alcanza a nadie | `rejoin NOMBRE` |
| `partition LADO LADO…` | Parte el clúster con reglas en el RPC de cada dispositivo | `rejoin` |
| `rejoin [NOMBRE…]` | Lo devuelve a la red y quita sus reglas. Sin nombres, todo vuelve | — |
| `logs [--to CARPETA]` | Copia los logs de todos los contenedores a una carpeta (por defecto `logs/docker/`) | — |
| `down [--keep-data]` | Borra los contenedores, sus volúmenes y la red | — |

Códigos de salida: 0 hecho; 1 Docker falló o un contenedor no arrancó;
2 la orden está mal escrita (no se tocó nada).

### Cómo funciona una partición

Cada lado es una lista separada por comas. Cada **dispositivo** de un lado
bloquea, en su propio RPC, todos los nombres de los otros lados:

```bash
python -m deploy.cluster partition node-1,node-2,alice node-3,node-4,node-5,bob
```

```mermaid
flowchart LR
    subgraph izq["Lado 1"]
        A["alice<br/>bloquea node-3, node-4,<br/>node-5 y bob"]
        N1[node-1]
        N2[node-2]
    end
    subgraph der["Lado 2"]
        B["bob<br/>bloquea node-1,<br/>node-2 y alice"]
        N3[node-3]
        N4[node-4]
        N5[node-5]
    end
    A --> N1
    A --> N2
    B --> N3
    B --> N4
    B --> N5
```

- Los nodos nunca llaman a nadie, así que las reglas de los dispositivos son
  la partición entera. Por eso una partición sin ningún dispositivo se
  rechaza: no cambiaría nada.
- Lo que no aparece en ningún lado no se toca.
- Las reglas se escriben en `/data/devices/<dispositivo>.faults` de una vez,
  y el dispositivo las aplica en la siguiente llamada (ver
  [inyeccion-de-fallos.md](inyeccion-de-fallos.md)).
- Solo el lado con 3 nodos puede aceptar mensajes. En el otro, los mensajes
  esperan en la cola del emisor hasta que la partición se cura.

Para un **aislamiento completo** (un nodo que nadie alcanza), `isolate` usa
`docker network disconnect`.

## Probar cada orden a mano

Desde la raíz del proyecto. Si tu usuario no está en el grupo `docker`, mira
el paso 0 de [imagen-docker.md](imagen-docker.md).

### 1. Levantar

```bash
python -m deploy.cluster up --devices alice bob --fast-kdf
python -m deploy.cluster status
```

`up` dice `node-1 ready` … `bob ready` y termina con `the cluster is up:
5 nodes, 2 devices`. `status` muestra los 7 contenedores `running` y `on the
network`.

### 2. Usar un dispositivo

```bash
docker exec -it alice python -m source.composition.cli --device alice
```

Crea la cuenta de alice. En otra terminal, haz lo mismo con bob, hazlos
contactos y envía un mensaje. Así tienes datos para ver los fallos.

### 3. `kill`: el proceso muere y vuelve solo

```bash
python -m deploy.cluster kill node-2
docker logs node-2                   # READY aparece dos veces
docker inspect -f '{{.RestartCount}}' node-2     # 1
```

Dice `node-2 killed; waiting for Docker to start it again...` y luego
`node-2 ready again`.

### 4. `stop` y `start`: el nodo se apaga y sigue caído

```bash
python -m deploy.cluster stop node-4 node-5
python -m deploy.cluster status      # node-4 y node-5: exited
```

Con dos nodos caídos, un mensaje de alice a bob se sigue aceptando (quedan
3). Después:

```bash
python -m deploy.cluster start node-4 node-5
```

### 5. `isolate` y `rejoin`

```bash
python -m deploy.cluster isolate node-3
python -m deploy.cluster status      # node-3: ISOLATED
python -m deploy.cluster rejoin node-3
```

### 6. `partition`: 2|3

```bash
python -m deploy.cluster partition node-1,node-2,alice node-3,node-4,node-5,bob
docker exec alice cat /data/devices/alice.faults
```

Los mensajes que envía alice quedan en cola (su lado tiene 2 nodos). Los de
bob se aceptan. Después:

```bash
python -m deploy.cluster rejoin
docker exec alice ls /data/devices   # ya no hay alice.faults
```

Los mensajes de alice que estaban en cola salen solos.

### 7. `logs`: las trazas de todos los contenedores

```bash
python -m deploy.cluster logs
ls logs/docker/                      # node-1.jsonl … device-alice.jsonl, *.out
python tools/logview.py logs/docker/*.jsonl --who node-2
```

En los logs de node-2 se ven sus dos arranques, `node-2#1` y `node-2#2`, por
el `kill` del paso 3. En los de alice aparece `fault.rules_loaded` cuando
llegan las reglas de la partición, y otra vez (con `rules: 0`) cuando se
quitan.

### 8. Bajar

```bash
python -m deploy.cluster down
docker ps -a --filter label=p08.role     # vacío
docker volume ls | grep p08-             # vacío
```

## Cómo se prueba sin Docker

`tests/deploy/test_cluster.py` cambia el programa `docker` por uno falso que
guarda el estado en memoria (contenedores, redes, volúmenes, archivos de
reglas). Cada orden se comprueba por lo que deja:

- `up` arranca los 5 nodos antes que ningún dispositivo, cada uno con su
  volumen, `--restart on-failure`, `--init` y su nombre de host;
- un nodo que no arranca detiene `up` y muestra sus logs;
- `kill` espera el nuevo READY, y `stop` deja el contenedor caído hasta
  `start`;
- `partition` escribe en cada dispositivo exactamente las reglas de su
  lado, y `rejoin` sin nombres lo deshace todo;
- `logs` junta los logs de todos los contenedores, también los parados;
- una orden mal escrita no toca nada.

El Docker real se prueba a mano, con los pasos de arriba.
