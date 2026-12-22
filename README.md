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
- **Phase 2, in progress.** The same system without Ray. This guide will
  explain how to run it once it is finished.

## Requirements

- **Python 3.10, 3.11 or 3.12**
- **Linux or macOS**

## Installation

```bash
git clone https://github.com/Bazan49/Distributed-Systems-Project.git
cd Distributed-Systems-Project

python3 -m venv .venv
source .venv/bin/activate          # run it in every new terminal

pip install -e ".[dev]"            # the application and the development tools
```

## Tests and quality checks

```bash
pytest                       # every test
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
