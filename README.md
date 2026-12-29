# P08 · Decentralized Secure Messaging

**English** · [Español](README.es.md)

A messaging service where users can be offline, where no central database keeps
the conversations, and where only the two people in a conversation can read it.

Final project for *Distributed Systems* (2026), Faculty of Mathematics and
Computer Science, University of Havana.

## Project status

- **Phase 1, finished.** A prototype distributed on
  [Ray](https://www.ray.io/). Its code, experiments and results are in the
  tag
  [`phase1-completed`](https://github.com/Bazan49/Distributed-Systems-Project/tree/phase1-completed).
  To run it, `git checkout phase1-completed` and follow the README of that
  version. The design, the contract and the experiments are explained in the
  [Phase 1 report](docs/phase-1-report/main.pdf) (in Spanish).
- **Phase 2, finished.** The same system without Ray: its own RPC over TCP,
  five replicas of every mailbox, and service through two simultaneous
  failures. It runs as local processes or in Docker containers. The
  architecture is explained in the
  [Phase 2 report](docs/phase-2-report/main.pdf) (in Spanish).
- **Phase 3, in progress.** The fault campaign on the Phase 2 system and its
  comparison with the Ray version of Phase 1.

## Requirements

- **Python 3.10, 3.11 or 3.12**
- **Linux or macOS**
- **Docker**, only to run the system in containers. Your user must be able
  to run it without `sudo`, that is, be in the `docker` group.

## Installation

```bash
git clone https://github.com/Bazan49/Distributed-Systems-Project.git
cd Distributed-Systems-Project

python3 -m venv .venv
source .venv/bin/activate          # run it in every new terminal

pip install -e ".[dev]"            # the application and the development tools
```

## Running it on one machine

Start the five nodes and two devices, `client1` and `client2`:

```bash
python -m source.composition.launcher --device client1 --device client2
```

Each process prints `READY` when it is up. Ctrl+C stops them all, the
devices first.

In another terminal, open a device's interface, in the terminal or in the
browser:

```bash
python -m source.composition.cli --device client1
python -m source.composition.web --device client2 --port 8001   # http://127.0.0.1:8001
```

The web page listens on `127.0.0.1`, on port 8000 by default; give each
device its own port. Closing an interface does not close the session: the
device keeps sending and receiving.

To try it, create an account on each device, copy the link from *My profile
and link* on one device into *Add a contact* on the other, accept the request,
and send a message.

To start over, stop the cluster and delete `data/cluster/`.

## Running it in Docker

```bash
python -m deploy.cluster up --devices client1 client2   # builds the image, starts 5 nodes and 2 devices
python -m deploy.cluster status
docker exec -it client1 python -m source.composition.cli --device client1
python -m deploy.cluster down                           # removes the containers, their data and the network
```

Every node and device is a container on the network `p08`, with its own
volume `p08-<name>`. In Docker the interface is the terminal one: the web
page is not published outside the container. `down --keep-data` keeps the
volumes, so the accounts and messages are still there after the next `up`.

## Adding devices

A device is one account. Any name made of lowercase letters, digits and
hyphens is valid, and it does not have to be in the configuration.

- **On one machine**, while the cluster runs, start it in another terminal:

  ```bash
  python -m source.composition.device_main --device client3
  ```

  It can also start with the others: one more `--device` for the launcher,
  or an entry in `clients` of `config/cluster.json`.
- **In Docker**, while the cluster runs, start its container with the same
  options the script uses:

  ```bash
  docker run --detach --name client3 --hostname client3 --network p08 \
    --label p08.role=device --restart on-failure --init \
    --volume p08-client3:/data p08 device --device client3
  ```

  With the label `p08.role=device`, `status` and `down` treat it like the
  others. It can also start with the others: one more name after `--devices`.

## Configuration

Both modes read a file with the same format: `config/cluster.json` on one
machine and `config/docker.json` in Docker. Only the addresses (`127.0.0.1`
with one port per node, or the container's name) and the folders change.

| Key | Meaning |
|---|---|
| `version` | Version of the list of nodes |
| `nodes` | The id and address (`host:port`) of each node |
| `seeds` | The nodes a device asks for the list when it starts |
| `data_dir` | Folder of the data, relative to the file: `nodes/<id>/` for each node and `devices/` for the devices |
| `log_dir` | Folder of the logs (default `logs/`) |
| `clients` | Devices the launcher starts; one machine only |

The list of nodes is static: to add or remove a node, edit the file and
start the cluster again.

## Tests and quality checks

```bash
pytest                       # every test
ruff check . && ruff format --check .
mypy .
lint-imports                 # architecture rules
pre-commit install           # once: run the checks before every commit
```

The integration tests start real local processes and do not need Docker.
GitHub Actions runs the same checks on every push.

## Logs

Each process writes one JSON event per line to `logs/<process>.jsonl`. To
follow them live, or to follow one message across every process:

```bash
tail -f logs/*.jsonl | python -m tools.logview
python -m tools.logview logs/*.jsonl --msg <message id or a prefix>
```

In Docker, copy the containers' logs first:

```bash
python -m deploy.cluster logs                # into logs/docker/
python -m tools.logview logs/docker/*.jsonl --msg <message id or a prefix>
```

## AI use

The use of AI tools in this project is declared in [ai_use.yml](ai_use.yml).
