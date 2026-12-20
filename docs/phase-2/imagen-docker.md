# La imagen de Docker

Una sola imagen sirve para los 5 nodos y para todos los dispositivos. Cada
contenedor decide qué es con la primera palabra de su orden.

Para levantar el clúster entero con una orden, y romperlo a propósito, está
`deploy/cluster.py` ([cluster-docker.md](cluster-docker.md)). Aquí se
explica la imagen y cómo arrancar un contenedor a mano.

| Archivo | Qué es |
|---|---|
| `deploy/Dockerfile` | Cómo se construye la imagen |
| `deploy/entrypoint.sh` | El punto de entrada: `node`, `device` o cualquier otra orden |
| `config/docker.json` | La configuración del clúster dentro de Docker |
| `.dockerignore` | Lo único que se envía a Docker al construir |

## Construir y arrancar

```bash
docker build -f deploy/Dockerfile -t p08 .
docker network create p08
docker run -d --name node-1 --hostname node-1 --network p08 \
  -v node-1:/data p08 node --node node-1
docker logs node-1          # READY node-1 0.0.0.0:7000
```

Un dispositivo se arranca igual, con `device`:

```bash
docker run -d --name alice --hostname alice --network p08 \
  -v alice:/data p08 device --device alice
docker exec -it alice python -m source.composition.cli --device alice
```

La interfaz se abre con `docker exec` dentro del contenedor del dispositivo,
porque su puerto de control solo escucha en `127.0.0.1`.

## Qué hay dentro

```mermaid
flowchart TB
    subgraph imagen["Imagen p08 (python:3.12-slim)"]
        E["/usr/local/bin/p08<br/>(entrypoint.sh)"]
        S["/app/source<br/>el código"]
        C["/app/config/cluster.json<br/>= config/docker.json"]
        D[("/data<br/>volumen del contenedor")]
    end
    E -->|node| N["node_main --bind 0.0.0.0"]
    E -->|device| V["device_main --bind 0.0.0.0<br/>--advertise &lt;host name&gt;"]
    E -->|otra orden| O["se ejecuta tal cual"]
    N --> D
    V --> D
```

- **Las dependencias salen de `pyproject.toml`**, con sus versiones exactas,
  pero sin Ray: ningún nodo ni dispositivo lo usa, y ocupa cientos de MB.
- **`config/cluster.json` es `config/docker.json`.** Así todos los programas
  usan la configuración de Docker sin pasar `--config`. En ella, cada nodo se
  alcanza por el nombre de su contenedor en el puerto 7000
  (`node-1:7000`...), y los datos y los logs están en `/data` y
  `/data/logs`.
- **`/data` es un volumen.** Cada contenedor tiene el suyo, así que un nodo
  que se reinicia encuentra sus bases de datos, sus logs y su número de
  arranque.
- **Los programas corren con el usuario `p08`, sin privilegios.** Puede
  escribir en `/data`, pero no tocar el código.

## El punto de entrada

| Orden | Qué ejecuta |
|---|---|
| `node --node node-1` | `node_main --bind 0.0.0.0 --node node-1` |
| `device --device alice` | `device_main --bind 0.0.0.0 --advertise <host name> --device alice` |
| `python -m ...` u otra | Esa orden, tal cual |
| nada, `-h` o `--help` | Cómo se usa |

- **Las opciones que se escriben después del papel ganan** a las que pone el
  punto de entrada, porque la última `--bind` o `--advertise` es la que vale.
- **Un dispositivo se anuncia con el nombre de host del contenedor.** Por eso
  hay que arrancarlo con `--hostname` igual a su nombre (`--hostname alice`):
  los demás dispositivos lo alcanzan por ese nombre en la red de Docker.
- **El programa sustituye al punto de entrada (`exec`).** Recibe él mismo el
  SIGTERM de `docker stop` y se cierra limpiamente.

## Lo que entra en la imagen

`.dockerignore` deja fuera **todo** menos lo que se copia: `pyproject.toml`,
`source/`, `config/docker.json` y `deploy/entrypoint.sh`. Así ningún dato,
log, entorno virtual ni secreto (`.env`) puede acabar en una imagen.

## Cómo se prueba sin Docker

Las pruebas automáticas no necesitan Docker. `tests/deploy/test_image.py`
comprueba lo que podría romper la imagen:

- el punto de entrada arranca un nodo y un dispositivo como procesos locales,
  **con Ray oculto** como en la imagen, y los dos se cierran con SIGTERM;
- las opciones escritas después del papel ganan, y cualquier otra orden se
  ejecuta tal cual;
- cada archivo que copia el Dockerfile llega a Docker, y nada más (ni `.env`,
  ni los datos, ni los logs);
- la orden del Dockerfile que elige las dependencias da las de
  `pyproject.toml` sin Ray;
- `config/docker.json` tiene los mismos nodos y semillas que
  `config/cluster.json`, cada uno con el nombre de su contenedor.
