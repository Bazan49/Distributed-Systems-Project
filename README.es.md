# P08 · Mensajería segura descentralizada

[English](README.md) · **Español**

Un servicio de mensajería en el que los usuarios pueden estar desconectados,
ninguna base de datos central guarda las conversaciones y solo las dos personas
de una conversación pueden leerla.

Proyecto final de *Sistemas Distribuidos* (2026), Facultad de Matemática y
Computación, Universidad de La Habana.

## Estado del proyecto

- **Fase 1, terminada.** Un prototipo distribuido sobre
  [Ray](https://www.ray.io/). Su código, sus experimentos y sus resultados
  están en la etiqueta
  [`phase1-completed`](https://github.com/Bazan49/Distributed-Systems-Project/tree/phase1-completed).
  Para ejecutarlo, `git checkout phase1-completed` y sigue el README de esa
  versión. El diseño, el contrato y los experimentos se explican en el
  [reporte de la Fase 1](docs/phase-1-report/main.pdf).
- **Fase 2, terminada.** El mismo sistema sin Ray: RPC propio sobre TCP, cinco
  réplicas de cada buzón y servicio ante dos fallos simultáneos. Se ejecuta
  como procesos locales o en contenedores Docker. La arquitectura se explica
  en el [reporte de la Fase 2](docs/phase-2-report/main.pdf).
- **Fase 3, en curso.** La campaña de fallos sobre el sistema de la Fase 2 y su
  comparación con la versión sobre Ray de la Fase 1.

## Requisitos

- **Python 3.10, 3.11 o 3.12**
- **Linux o macOS**
- **Docker**, solo para ejecutar el sistema en contenedores. Tu usuario debe
  poder usarlo sin `sudo`, es decir, estar en el grupo `docker`.

## Instalación

```bash
git clone https://github.com/Bazan49/Distributed-Systems-Project.git
cd Distributed-Systems-Project

python3 -m venv .venv
source .venv/bin/activate          # hay que ejecutarlo en cada terminal nueva

pip install -e ".[dev]"            # la aplicación y las herramientas de desarrollo
```

## Ejecución en una máquina

Arranca los cinco nodos y dos dispositivos, `client1` y `client2`:

```bash
python -m source.composition.launcher --device client1 --device client2
```

Cada proceso escribe `READY` cuando está listo. Ctrl+C los detiene todos,
primero los dispositivos.

En otra terminal, abre la interfaz de un dispositivo, en la terminal o en el
navegador:

```bash
python -m source.composition.cli --device client1
python -m source.composition.web --device client2 --port 8001   # http://127.0.0.1:8001
```

La página web escucha en `127.0.0.1`, por defecto en el puerto 8000; cada
dispositivo necesita su propio puerto. Cerrar una interfaz no cierra la
sesión: el dispositivo sigue enviando y recibiendo.

Para probarlo, crea una cuenta en cada dispositivo, copia el enlace de *My
profile and link* de uno en *Add a contact* del otro, acepta la solicitud y
envía un mensaje.

Para empezar de cero, detén el clúster y borra `data/cluster/`.

## Ejecución en Docker

```bash
python -m deploy.cluster up --devices client1 client2   # construye la imagen y arranca 5 nodos y 2 dispositivos
python -m deploy.cluster status
docker exec -it client1 python -m source.composition.cli --device client1
python -m deploy.cluster down                           # borra los contenedores, sus datos y la red
```

Cada nodo y cada dispositivo es un contenedor en la red `p08`, con su propio
volumen `p08-<nombre>`. En Docker la interfaz es la de terminal: la página web
no se publica fuera del contenedor. `down --keep-data` conserva los volúmenes,
así que las cuentas y los mensajes siguen ahí en el siguiente `up`.

## Agregar dispositivos

Un dispositivo es una cuenta. Vale cualquier nombre de letras minúsculas,
dígitos y guiones, y no tiene que estar en la configuración.

- **En una máquina**, con el clúster en marcha, arráncalo en otra terminal:

  ```bash
  python -m source.composition.device_main --device client3
  ```

  También puede arrancar con los demás: un `--device` más para el lanzador,
  o una entrada en `clients` de `config/cluster.json`.
- **En Docker**, con el clúster en marcha, arranca su contenedor con las
  mismas opciones que usa el script:

  ```bash
  docker run --detach --name client3 --hostname client3 --network p08 \
    --label p08.role=device --restart on-failure --init \
    --volume p08-client3:/data p08 device --device client3
  ```

  Con la etiqueta `p08.role=device`, `status` y `down` lo tratan como a los
  demás. También puede arrancar con los demás: un nombre más tras `--devices`.

## Configuración

Los dos modos leen un archivo con el mismo formato: `config/cluster.json` en
una máquina y `config/docker.json` en Docker. Solo cambian las direcciones
(`127.0.0.1` con un puerto por nodo, o el nombre del contenedor) y las
carpetas.

| Clave | Significado |
|---|---|
| `version` | Versión de la lista de nodos |
| `nodes` | El id y la dirección (`host:puerto`) de cada nodo |
| `seeds` | Los nodos a los que un dispositivo pide la lista al arrancar |
| `data_dir` | Carpeta de los datos, relativa al archivo: `nodes/<id>/` para cada nodo y `devices/` para los dispositivos |
| `log_dir` | Carpeta de los logs (por defecto `logs/`) |
| `clients` | Dispositivos que arranca el lanzador; solo en una máquina |

La lista de nodos es estática: para añadir o quitar un nodo, edita el archivo
y vuelve a arrancar el clúster.

## Pruebas y controles de calidad

```bash
pytest                       # todas las pruebas
ruff check . && ruff format --check .
mypy .
lint-imports                 # reglas de la arquitectura
pre-commit install           # una vez: pasa los controles antes de cada commit
```

Las pruebas de integración arrancan procesos locales reales y no necesitan
Docker. GitHub Actions ejecuta los mismos controles en cada *push*.

## Logs

Cada proceso escribe un evento JSON por línea en `logs/<proceso>.jsonl`. Para
seguirlos en vivo o seguir un mensaje por todos los procesos:

```bash
tail -f logs/*.jsonl | python -m tools.logview
python -m tools.logview logs/*.jsonl --msg <id del mensaje o un prefijo>
```

En Docker, primero copia los logs de los contenedores:

```bash
python -m deploy.cluster logs                # a logs/docker/
python -m tools.logview logs/docker/*.jsonl --msg <id del mensaje o un prefijo>
```

## Uso de IA

El uso de herramientas de IA en este proyecto está declarado en
[ai_use.yml](ai_use.yml).
