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
- **Fase 2, en construcción.** El mismo sistema sin Ray. Esta guía explicará
  cómo ponerlo en marcha cuando esté terminada.

## Requisitos

- **Python 3.10, 3.11 o 3.12**
- **Linux o macOS**

## Instalación

```bash
git clone https://github.com/Bazan49/Distributed-Systems-Project.git
cd Distributed-Systems-Project

python3 -m venv .venv
source .venv/bin/activate          # hay que ejecutarlo en cada terminal nueva

pip install -e ".[dev]"            # la aplicación y las herramientas de desarrollo
```

## Pruebas y controles de calidad

```bash
pytest                       # todas las pruebas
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
