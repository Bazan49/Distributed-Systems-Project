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
python -m source.composition.ray_launcher
```

Wait for `READY` and leave it running. It starts Ray on this machine and the 5
nodes listed in [config/cluster.json](config/cluster.json).

**2. Open one interface per user** (terminals 2, 3…):

```bash
python -m source.composition.ray_cli --device alice
python -m source.composition.ray_cli --device bob      # in another terminal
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
| `version` | Version of the list of nodes (an integer from 1) |
| `nodes` | Service nodes to start, each with its id and its `host:port` address. The address is for Phase 2: Ray does not use it yet |
| `seeds` | Nodes a client asks for the full list of nodes. They must be nodes of the list |
| `namespace` | Ray namespace where actors are looked up |
| `data_dir` | Data folder, relative to the configuration file |
| `clients` | Devices started together with the nodes, for scripted tests. Leave it empty for normal use |
| `ray_address` | Optional: the address of a Ray cluster on another machine |

To try other values, copy it to `config/cluster.local.json` (ignored by git)
and pass it to both: to the launcher as an argument and to the interface with
`--config`.

### Phase 2: without Ray

Phase 2 replaces Ray with our own RPC over TCP. A single service node can
already run as its own process:

```bash
python -m source.composition.node_main --node node-1
```

It listens on the port of its address in `config/cluster.json`, keeps its
databases in `data/cluster/nodes/node-1/`, prints `READY node-1 <address>`
and stops cleanly with `Ctrl+C`. Options: `--config` (another configuration)
and `--bind` (the interface to listen on, e.g. `0.0.0.0` in Docker).

To start every node of the configuration, and some devices, as local
processes:

```bash
python -m source.composition.launcher --device alice --device bob
```

It prints the `READY` line of each process, then `READY nodes=5 devices=2`.
`Ctrl+C` stops the devices first, then the nodes. The interface of a device
it started opens with `python -m source.composition.cli --device alice`.

## Web interface (Let'sTalk)

Besides the terminal interface, each device can be used from the browser. The
web interface is called **Let'sTalk** and is in Spanish.

**1. Start the service nodes** as above (terminal 1):

```bash
python -m source.composition.ray_launcher
```

**2. Start the web interface of each device**, one terminal and one port per
device:

```bash
python -m source.composition.ray_web --device alice --port 8001
python -m source.composition.ray_web --device bob --port 8002     # in another terminal
```

**3. Open it in the browser:** `http://127.0.0.1:8001` for Alice,
`http://127.0.0.1:8002` for Bob. Each page is the device of one user, so to
try a conversation open both, for example in two windows.

It accepts the same options as the terminal interface (`--config`,
`--fast-kdf`) plus `--port` (8000 by default). It only listens on
`127.0.0.1`: the page is for the user of that machine. A device can be used
from the terminal and from the browser at the same time: both reach the same
account. Stop it with `Ctrl+C`.

**It works offline.** The pages load nothing from the internet: the styles
(`letstalk.css`) and the fonts are part of the project. Only if a page's
styles or icons change do they have to be built again, once and with internet:
`python -m tools.build_web_assets`.

### What each screen does

| Screen | Address | What it is for |
|---|---|---|
| Create account | `/crear-cuenta` | First visit of a device: choose an alias and a password. The key pair is generated on the device; no phone number or email. One account per device |
| Log in | `/iniciar-sesion` | Unlock the account with its password. Until then the device is offline and messages wait in its mailboxes |
| Conversations | `/conversaciones` | The main screen: the contacts, most recent conversation first, and the chat with the one selected. Each sent message shows its state (queued, ✓ in the mailboxes, ✓✓ delivered, could not be delivered). It updates by itself when something arrives |
| Add contact | `/anadir-contacto` | Paste the contact link someone shared with you to send them a request. It shows their alias and fingerprint |
| Requests | `/solicitudes` | Accept or reject the requests you received, and see the ones you sent that are still waiting. Warns if the alias matches another contact's |
| Profile | `/perfil` | Your alias, identifier and fingerprint; your contact link with a button to copy it; logging out |
| Contacts | `/contactos` | Every contact, filtered by state (active, received, sent), and removing one, saying first what removing it does |
| Contact detail | `/contactos/<id>` | A contact's fingerprint in large print, to compare it in person with the one on their profile |

The address bar always ends where the device's state allows: without an
account any address leads to *Create account*, and without an open session, to
*Log in*.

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
