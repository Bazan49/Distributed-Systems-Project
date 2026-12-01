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
python -m source.composition.launcher
```

Espera a que aparezca `READY` y déjalo funcionando. Arranca Ray en esta máquina
y los 3 nodos descritos en [config/cluster.json](config/cluster.json).

**2. Abrir una interfaz por usuario** (terminales 2, 3…):

```bash
python -m source.composition.cli --device alice
python -m source.composition.cli --device bob      # en otra terminal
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
| `nodes` | Nodos de servicio que se arrancan (al menos 3, para el quórum de 2 de 3) |
| `seeds` | Nodos a los que un cliente pide la lista completa de nodos |
| `namespace` | Espacio de nombres de Ray donde se buscan los actores |
| `data_dir` | Carpeta de los datos, relativa al archivo de configuración |
| `clients` | Dispositivos que se arrancan junto con los nodos, para pruebas automatizadas. Para el uso normal se deja vacío |
| `ray_address` | Opcional: la dirección de un clúster de Ray en otra máquina |

Para probar otros valores, cópialo a `config/cluster.local.json` (git lo
ignora) y pásaselo a los dos: al lanzador como argumento y a la interfaz con
`--config`.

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
