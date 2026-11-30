"""E0 · Línea base (F0, carga W1): un emisor, un receptor, envíos secuenciales.

Sin fallos y sin concurrencia. Mide cuánto tarda un envío por cada camino, y
es la referencia con la que se comparan los demás experimentos:

* vía directa: el receptor está conectado; el envío vuelve como entregado;
* buzones: el receptor está desconectado; el envío vuelve como aceptado por
  los buzones, y el receptor lo recoge al conectarse.

    python -m experiments.e0_baseline --messages 50
"""

from __future__ import annotations

import time
from typing import Any

from experiments.common import (
    PASSWORD,
    Run,
    base_parser,
    befriend,
    check_delivery,
    cluster,
    latency_summary,
    log,
    register,
    status_counts,
    wait_until,
    write_csv,
    write_json,
    write_observed,
)
from source.domain.outgoing_status import OutgoingStatus

NAME = "e0_baseline"


def main() -> None:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--messages", type=int, default=50, help="messages per path")
    args = parser.parse_args()
    run = Run.start(NAME, args)

    with cluster(run, args) as c:
        sender, receiver = c.device("sender"), c.device("receiver")
        register(sender, "Emisor")
        register(receiver, "Receptor")
        ps, pr = befriend(sender, receiver)
        rows: list[dict[str, Any]] = []

        log("vía directa: receptor conectado")
        for path in ("direct", "mailbox"):
            if path == "mailbox":
                log("buzones: receptor desconectado")
                receiver.logout()
            for i in range(args.messages):
                body = f"{path}-{i:04d}"
                started = time.perf_counter()
                sent = sender.send(pr.user_id, body)
                rows.append(
                    {
                        "path": path,
                        "index": i,
                        "body": body,
                        "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                        "status": sent.status.value,
                    }
                )

        receiver.login(PASSWORD)  # the mailbox messages are collected on login
        delivery = check_delivery(receiver, ps.user_id, [r["body"] for r in rows])
        receipts_s = wait_until(
            lambda: all(
                e.status is OutgoingStatus.DELIVERED
                for e in sender.history(pr.user_id, len(rows) + 10)
            ),
            "every message is confirmed to the sender",
        )

    summary: dict[str, Any] = {
        path: {
            **latency_summary([r["latency_ms"] for r in rows if r["path"] == path]),
            "statuses": status_counts(r for r in rows if r["path"] == path),
        }
        for path in ("direct", "mailbox")
    }
    summary["delivery"] = delivery
    summary["all_confirmed_after_s"] = round(receipts_s, 2)
    write_csv(run.out / "messages.csv", rows)
    write_json(run.out / "summary.json", summary)

    d, m = summary["direct"], summary["mailbox"]
    write_observed(
        run,
        scenario="F0 Línea base: sin fallos.",
        workload=f"W1 Sanity secuencial: un emisor, un receptor, {args.messages} "
        "mensajes por cada camino, uno tras otro.",
        configuration=f"{args.nodes} nodos, 2 dispositivos, ciclo de {args.tick_ms} ms, "
        f"semilla {args.seed}. Ver run.json.",
        fault_trigger="Ninguno. El receptor cierra sesión para la segunda fase.",
        evidence="messages.csv (una fila por mensaje), summary.json, trace/ (logs "
        "de cada proceso).",
        observed_result=(
            f"Vía directa: p50 {d['p50_ms']} ms, p95 {d['p95_ms']} ms; estados "
            f"{d['statuses']}. Buzones: p50 {m['p50_ms']} ms, p95 {m['p95_ms']} ms; "
            f"estados {m['statuses']}. Recibidos {delivery['received']} de "
            f"{delivery['expected']}, duplicados {delivery['duplicates']}, en orden: "
            f"{delivery['in_order']}. Todos confirmados al emisor en "
            f"{summary['all_confirmed_after_s']} s."
        ),
    )
    log(f"resultados en {run.out}")


if __name__ == "__main__":
    main()
