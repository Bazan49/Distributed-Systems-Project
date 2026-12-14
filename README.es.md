# P08 · Mensajería segura descentralizada

[English](README.md) · **Español**

Un servicio de mensajería en el que los usuarios pueden estar desconectados,
ninguna base de datos central guarda las conversaciones y solo las dos personas
de una conversación pueden leerla.

Proyecto final de *Sistemas Distribuidos* (2026), Facultad de Matemática y
Computación, Universidad de La Habana.

**Estado: Fase 1**, un prototipo que funciona distribuido sobre actores de
[Ray](https://www.ray.io/), con cada nodo de servicio y cada dispositivo en su
propio proceso. El diseño, el contrato y los experimentos se explican en el
[reporte de la Fase 1](docs/phase-1-report/main.pdf), y el flujo de cada
operación, paso a paso y con las piezas de Ray de las que depende, está en
[`docs/phase-1-report/workflows/`](docs/phase-1-report/workflows/README.md).

## Requisitos

- **Python 3.10, 3.11 o 3.12**
- **Linux o macOS** (en Windows, Ray funciona mejor a través de WSL)
- Unos 2 GB de RAM libres: Ray arranca varios procesos

## Instalación

```bash
git clone https://github.com/Bazan49/Distributed-Systems-Project.git
cd Distributed-Systems-Project

python3 -m venv .venv
source .venv/bin/activate          # hay que ejecutarlo en cada terminal nueva

pip install -e ".[dev]"            # la aplicación y las herramientas de desarrollo
```

## Cómo ponerlo en marcha

Usa una terminal para los nodos de servicio y otra por cada usuario, todas en
la carpeta del proyecto y con el entorno virtual activado.

**1. Arrancar los nodos de servicio** (terminal 1):

```bash
python -m source.composition.ray_launcher
```

Espera a que aparezca `READY` y déjalo funcionando. Arranca Ray en esta máquina
y los 5 nodos descritos en [config/cluster.json](config/cluster.json).

**2. Abrir una interfaz por usuario** (terminales 2, 3…):

```bash
python -m source.composition.ray_cli --device alice
python -m source.composition.ray_cli --device bob      # en otra terminal
```

Sirve cualquier nombre (minúsculas, dígitos, `-` y `_`), y no hace falta
declarar a nadie antes. Cada nombre es un dispositivo con su cuenta, guardada
en `data/cluster/devices/<nombre>.db`. Cerrar la interfaz desconecta al
usuario, y abrirla con el mismo nombre vuelve a la misma cuenta.

**3. Pararlo todo:** cierra las interfaces (`0. Salir`) y pulsa `Ctrl+C` en el
lanzador. Los datos se quedan en `data/`, así que al lanzarlo otra vez todo
está como lo dejaste.

### Configuración

El lanzador y la interfaz leen el mismo archivo,
[config/cluster.json](config/cluster.json):

| Clave | Significado |
|---|---|
| `version` | Versión de la lista de nodos (un entero desde 1) |
| `nodes` | Nodos de servicio que se arrancan, cada uno con su identificador y su dirección `host:puerto`. La dirección es para la Fase 2: Ray todavía no la usa |
| `seeds` | Nodos a los que un cliente pide la lista completa de nodos. Tienen que ser nodos de la lista |
| `namespace` | Espacio de nombres de Ray donde se buscan los actores |
| `data_dir` | Carpeta de los datos, relativa al archivo de configuración |
| `clients` | Dispositivos que se arrancan junto con los nodos, para pruebas automatizadas. Para el uso normal se deja vacío |
| `ray_address` | Opcional: la dirección de un clúster de Ray en otra máquina |

Para probar otros valores, cópialo a `config/cluster.local.json` (git lo
ignora) y pásaselo a los dos: al lanzador como argumento y a la interfaz con
`--config`.

### Fase 2: sin Ray

La Fase 2 sustituye Ray por un RPC propio sobre TCP. Un nodo de servicio ya
puede ejecutarse como un proceso independiente:

```bash
python -m source.composition.node_main --node node-1
```

Escucha en el puerto de su dirección en `config/cluster.json`, guarda sus
bases de datos en `data/cluster/nodes/node-1/`, escribe `READY node-1
<dirección>` y se detiene limpiamente con `Ctrl+C`. Opciones: `--config`
(otra configuración) y `--bind` (la interfaz en la que escucha, por ejemplo
`0.0.0.0` en Docker).

Para arrancar todos los nodos de la configuración, y algunos dispositivos,
como procesos locales:

```bash
python -m source.composition.launcher --device alice --device bob
```

Escribe la línea `READY` de cada proceso y después `READY nodes=5 devices=2`.
`Ctrl+C` detiene primero los dispositivos y después los nodos. La interfaz de
un dispositivo arrancado así se abre con
`python -m source.composition.cli --device alice`.

## Interfaz web (Let'sTalk)

Además de la interfaz de consola, cada dispositivo se puede usar desde el
navegador. La interfaz web se llama **Let'sTalk**.

**1. Arranca los nodos de servicio** como antes (terminal 1):

```bash
python -m source.composition.ray_launcher
```

**2. Arranca la interfaz web de cada dispositivo**, una terminal y un puerto
por dispositivo:

```bash
python -m source.composition.ray_web --device alice --port 8001
python -m source.composition.ray_web --device bob --port 8002     # en otra terminal
```

**3. Ábrela en el navegador:** `http://127.0.0.1:8001` para Alice y
`http://127.0.0.1:8002` para Bob. Cada página es el dispositivo de un usuario,
así que para probar una conversación abre las dos, por ejemplo en dos
ventanas.

Admite las mismas opciones que la interfaz de consola (`--config`,
`--fast-kdf`) y además `--port` (8000 por defecto). Solo escucha en
`127.0.0.1`: la página es para quien usa esa máquina. Un dispositivo se puede
usar a la vez desde la consola y desde el navegador: los dos llegan a la misma
cuenta. Se detiene con `Ctrl+C`.

**Funciona sin conexión.** Las páginas no cargan nada de internet: los estilos
(`letstalk.css`) y las fuentes son parte del proyecto. Solo si cambian los
estilos o los iconos de una página hay que generarlos de nuevo, una vez y con
internet: `python -m tools.build_web_assets`.

### Qué hace cada pantalla

| Pantalla | Dirección | Para qué sirve |
|---|---|---|
| Crear cuenta | `/crear-cuenta` | Primera vez en un dispositivo: elegir un alias y una contraseña. El par de claves se genera en el propio dispositivo; no hace falta teléfono ni correo. Una cuenta por dispositivo |
| Iniciar sesión | `/iniciar-sesion` | Desbloquear la cuenta con su contraseña. Hasta entonces el dispositivo está desconectado y los mensajes esperan en sus buzones |
| Conversaciones | `/conversaciones` | La pantalla principal: los contactos, con la conversación más reciente primero, y el chat con el que elijas. Cada mensaje enviado muestra su estado (en cola, ✓ en los buzones, ✓✓ entregado, no se pudo entregar). Se actualiza sola cuando llega algo |
| Añadir contacto | `/anadir-contacto` | Pegar el enlace de contacto que te compartió alguien para enviarle una solicitud. Muestra su alias y su huella |
| Solicitudes | `/solicitudes` | Aceptar o rechazar las solicitudes que recibiste, y ver las que enviaste y siguen pendientes. Avisa si el alias coincide con el de otro contacto |
| Perfil | `/perfil` | Tu alias, tu identificador y tu huella; tu enlace de contacto con un botón para copiarlo; cerrar sesión |
| Contactos | `/contactos` | Todos los contactos, filtrados por estado (activos, recibidas, enviadas), y eliminarlos, diciendo antes qué supone hacerlo |
| Detalle de contacto | `/contactos/<id>` | La huella de un contacto en grande, para compararla en persona con la de su perfil |

La dirección siempre acaba donde el estado del dispositivo lo permite: sin
cuenta, cualquier dirección lleva a *Crear cuenta*, y sin sesión abierta, a
*Iniciar sesión*.

## Pruebas y controles de calidad

```bash
pytest                       # todo, incluidas las pruebas sobre Ray (~2,5 min)
pytest -m "not integration"  # sin Ray: unos segundos
ruff check . && ruff format --check .
mypy .
lint-imports                 # reglas de la arquitectura
pre-commit install           # una vez: pasa los controles antes de cada commit
```

GitHub Actions ejecuta los mismos controles en cada *push*.

## Logs

Cada proceso escribe un evento JSON por línea en `logs/<proceso>.jsonl`. Para
seguirlos en vivo o seguir un mensaje por todos los procesos:

```bash
tail -f logs/*.jsonl | python -m tools.logview
python -m tools.logview logs/*.jsonl --msg <id del mensaje o un prefijo>
```

## Uso de IA

El uso de herramientas de IA en este proyecto está declarado en
[ai_use.yml](ai_use.yml).
