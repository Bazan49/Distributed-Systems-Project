# P08 · Decentralized Secure Messaging

**English** · [Español](README.es.md)

A messaging service where users can be offline, where no central database keeps
the conversations, and where only the two people in a conversation can read it.

Final project for *Distributed Systems* (2026), Faculty of Mathematics and
Computer Science, University of Havana.

**Status: Phase 1**, a prototype that runs distributed on
[Ray](https://www.ray.io/) actors, with each service node and each device in
its own process. The design, the contract and the experiments are explained in
the [Phase 1 report](docs/phase-1-report/main.pdf) (in Spanish), and the
step-by-step flow of each operation, with the Ray components it relies on, is
in [`docs/phase-1-report/workflows/`](docs/phase-1-report/workflows/README.md).

## Requirements

- **Python 3.10, 3.11 or 3.12**
- **Linux or macOS** (on Windows, Ray works best through WSL)
- About 2 GB of free RAM: Ray starts several processes

## Installation

```bash
git clone https://github.com/Bazan49/Distributed-Systems-Project.git
cd Distributed-Systems-Project

python3 -m venv .venv
source .venv/bin/activate          # run it in every new terminal

pip install -e ".[dev]"            # the application and the development tools
```

## Running it

Use one terminal for the service nodes and one per user, all in the project
folder and with the virtual environment active.

**1. Start the service nodes** (terminal 1):

```bash
python -m source.composition.launcher
```

Wait for `READY` and leave it running. It starts Ray on this machine and the 3
nodes listed in [config/cluster.json](config/cluster.json).

**2. Open one interface per user** (terminals 2, 3…):

```bash
python -m source.composition.cli --device alice
python -m source.composition.cli --device bob      # in another terminal
```

Any name works (lowercase letters, digits, `-` and `_`), and nobody has to be
declared first. Each name is a device with its own account, stored in
`data/cluster/devices/<name>.db`. Closing the interface takes the user offline,
and opening it again with the same name returns to the same account.

**3. Stop everything:** close the interfaces (`0. Salir`, the interface is in Spanish) and press `Ctrl+C` in
the launcher. The data stays in `data/`, so the next launch starts where you
left off.

### Configuration

The launcher and the interface read the same file,
[config/cluster.json](config/cluster.json):

| Key | Meaning |
|---|---|
| `nodes` | Service nodes to start (at least 3, for the 2-of-3 quorum) |
| `seeds` | Nodes a client asks for the full list of nodes |
| `namespace` | Ray namespace where actors are looked up |
| `data_dir` | Data folder, relative to the configuration file |
| `clients` | Devices started together with the nodes, for scripted tests. Leave it empty for normal use |
| `ray_address` | Optional: the address of a Ray cluster on another machine |

To try other values, copy it to `config/cluster.local.json` (ignored by git)
and pass it to both: to the launcher as an argument and to the interface with
`--config`.

## Tests and quality checks

```bash
pytest                       # everything, including the tests on Ray (~2.5 min)
pytest -m "not integration"  # without Ray: a few seconds
ruff check . && ruff format --check .
mypy .
lint-imports                 # architecture rules
pre-commit install           # once: run the checks before every commit
```

GitHub Actions runs the same checks on every push.

## Logs

Each process writes one JSON event per line to `logs/<process>.jsonl`. To
follow them live, or to follow one message across every process:

```bash
tail -f logs/*.jsonl | python -m tools.logview
python -m tools.logview logs/*.jsonl --msg <message id or a prefix>
```

## AI use

The use of AI tools in this project is declared in [ai_use.yml](ai_use.yml).
