"""E2 · Caída de nodos de servicio: la línea base de los buzones, con nodos que fallan.

La misma configuración que E0 (3 nodos, semilla 7, ciclo de 200 ms). El
receptor está desconectado, así que todo va por los buzones. Solo cambia una
cosa: los nodos de servicio fallan, en tres fases.

1. ``crash``: en medio de una ráfaga, el proceso de ``node-1`` muere y Ray lo
   reinicia solo (``crash_node``).
2. ``one_down``: ``node-2`` muere y se queda caído (``kill_node``); se envía
   con dos nodos de tres.
3. ``two_down``: además muere ``node-3``. Sin quórum, los envíos quedan en
   cola. Tras ``--down-s`` segundos vuelve ``node-3`` (``restart_node``) y se
   mide cuándo se acepta cada mensaje. Después vuelve ``node-2``.

Al final el receptor se conecta y se comprueba que recibe todo una vez y en
orden, y que el emisor ve cada mensaje como entregado.

    RAY_memory_usage_threshold=0.99 python -m experiments.e2_node_crash
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from typing import Any

from experiments.common import (
    HISTORY_LIMIT,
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
from source.adapters.system.ray.remote_client import RemoteClient
from source.composition.faults import crash_node, kill_node, restart_node
from source.domain.identifiers import UserId
from source.domain.outgoing_status import OutgoingStatus

NAME = "e2_node_crash"
PHASES = ("crash", "one_down", "two_down")


def now_utc() -> str:
    """Wall-clock time, like the ``ts`` of the trace, to line both up."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def send_one(
    sender: RemoteClient, to: UserId, phase: str, i: int, t0: float
) -> dict[str, Any]:
    body = f"{phase}-{i:04d}"
    started = time.perf_counter()
    sent = sender.send(to, body)
    return {
        "phase": phase,
        "index": i,
        "body": body,
        "message_id": sent.message_id.value,
        "started_s": round(started - t0, 4),
        "latency_ms": round((time.perf_counter() - started) * 1000, 2),
        "status": sent.status.value,
        "accepted_after_restart_s": "",
    }


def statuses(sender: RemoteClient, to: UserId) -> dict[str, OutgoingStatus | None]:
    """The current status of every message sent to ``to``, by body."""
    return {e.body: e.status for e in sender.history(to, HISTORY_LIMIT) if e.status}


def main() -> None:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--messages", type=int, default=50, help="messages per phase")
    parser.add_argument(
        "--crash-after",
        type=int,
        default=10,
        help="phase crash: messages sent before the node dies",
    )
    parser.add_argument(
        "--down-s",
        type=float,
        default=10.0,
        help="phase two_down: seconds with two nodes down before one comes back",
    )
    args = parser.parse_args()
    if args.nodes != 3:
        parser.error("this experiment is designed for 3 nodes (quorum 2 of 3)")
    run = Run.start(NAME, args)
    faults: list[dict[str, Any]] = []

    def fault(action: str, node: str, **extra: Any) -> None:
        faults.append({"utc": now_utc(), "action": action, "node": node, **extra})
        log(f"{action} {node} {extra or ''}")

    with cluster(run, args) as c:
        sender, receiver = c.device("sender"), c.device("receiver")
        register(sender, "Emisor")
        register(receiver, "Receptor")
        ps, pr = befriend(sender, receiver)
        receiver.logout()  # everything goes through the mailboxes
        rows: list[dict[str, Any]] = []
        t0 = time.perf_counter()

        # ---- 1. crash: Ray restarts the node, in the middle of a burst
        log("fase crash: node-1 muere a mitad de la ráfaga y Ray lo reinicia")
        burst: list[dict[str, Any]] = []

        def keep_sending() -> None:
            for i in range(args.messages):
                burst.append(send_one(sender, pr.user_id, "crash", i, t0))

        worker = threading.Thread(target=keep_sending)
        worker.start()
        wait_until(lambda: len(burst) >= args.crash_after, "the burst starts")
        sent_before_crash = len(burst)
        fault("crash_node", "node-1", sent_before=sent_before_crash)
        started = time.perf_counter()
        crash_node(c.running, "node-1")
        # Until crash_node got an answer from the NEW process. This is not how
        # long Ray takes to restart it (that is the node's actor.restarted in
        # its trace): a call that was going to the dead process takes about a
        # second to fail, even when the new one is already up.
        recovery_s = time.perf_counter() - started
        fault("restarted_by_ray", "node-1", recovery_s=round(recovery_s, 3))
        worker.join()
        rows += burst

        # ---- 2. one node down, for good
        log("fase one_down: node-2 caído")
        fault("kill_node", "node-2")
        kill_node(c.running, "node-2")
        rows += [
            send_one(sender, pr.user_id, "one_down", i, t0)
            for i in range(args.messages)
        ]

        # ---- 3. two nodes down: no quorum
        log("fase two_down: node-2 y node-3 caídos")
        fault("kill_node", "node-3")
        kill_node(c.running, "node-3")
        queued = [
            send_one(sender, pr.user_id, "two_down", i, t0)
            for i in range(args.messages)
        ]
        time.sleep(args.down_s)
        still_queued = statuses(sender, pr.user_id)
        before_restart = sum(
            still_queued.get(r["body"]) is OutgoingStatus.QUEUED for r in queued
        )
        fault("restart_node", "node-3", queued_before=before_restart)
        restart_node(c.running, "node-3")
        back = time.perf_counter()
        pending = {r["body"]: r for r in queued}
        while pending and time.perf_counter() - back < 120:
            current = statuses(sender, pr.user_id)
            for body in list(pending):
                if current.get(body) not in (OutgoingStatus.QUEUED, None):
                    pending.pop(body)["accepted_after_restart_s"] = round(
                        time.perf_counter() - back, 3
                    )
            time.sleep(0.05)
        drained_s = time.perf_counter() - back
        fault("queue_drained", "node-3", after_s=round(drained_s, 3))
        rows += queued
        fault("restart_node", "node-2")
        restart_node(c.running, "node-2")

        # ---- the receiver comes back
        receiver.login(PASSWORD)
        delivery = check_delivery(receiver, ps.user_id, [r["body"] for r in rows])
        try:
            receipts_s: float = wait_until(
                lambda: all(
                    e.status is OutgoingStatus.DELIVERED
                    for e in sender.history(pr.user_id, HISTORY_LIMIT)
                    if e.status is not None
                ),
                "every message is confirmed to the sender",
            )
        except TimeoutError:
            receipts_s = float("nan")
        final = status_counts(
            {"status": s.value} for s in statuses(sender, pr.user_id).values() if s
        )

    accepted_after = [
        float(r["accepted_after_restart_s"])
        for r in rows
        if r["phase"] == "two_down" and r["accepted_after_restart_s"] != ""
    ]
    summary: dict[str, Any] = {
        phase: {
            **latency_summary([r["latency_ms"] for r in rows if r["phase"] == phase]),
            "statuses": status_counts(r for r in rows if r["phase"] == phase),
        }
        for phase in PHASES
    }
    summary["crash"]["ray_recovery_s"] = round(recovery_s, 3)
    summary["crash"]["sent_before_crash"] = sent_before_crash
    summary["two_down"]["queued_when_node_returned"] = before_restart
    summary["two_down"]["accepted_after_restart_s"] = {
        "first": round(min(accepted_after), 3) if accepted_after else None,
        "last": round(max(accepted_after), 3) if accepted_after else None,
        "count": len(accepted_after),
    }
    summary["faults"] = faults
    summary["delivery"] = delivery
    summary["final_statuses"] = final
    summary["all_confirmed_after_s"] = round(receipts_s, 2)
    write_csv(run.out / "messages.csv", rows)
    write_json(run.out / "summary.json", summary)

    cr, one, two = (summary[p] for p in PHASES)
    acc = summary["two_down"]["accepted_after_restart_s"]
    write_observed(
        run,
        scenario="F1 Caída de nodos de servicio: un nodo que Ray reinicia, un nodo "
        "caído y dos nodos caídos.",
        workload=f"W1 Sanity secuencial por los buzones (receptor desconectado): un "
        f"emisor, un receptor, {args.messages} mensajes por fase, uno tras otro.",
        configuration=f"{args.nodes} nodos, 2 dispositivos, ciclo de {args.tick_ms} "
        f"ms, semilla {args.seed}; dos nodos caídos durante {args.down_s} s. Ver "
        "run.json.",
        fault_trigger=(
            f"crash_node(node-1) tras {sent_before_crash} envíos de la primera fase; "
            "kill_node(node-2) antes de la segunda; kill_node(node-3) antes de la "
            f"tercera; restart_node(node-3) tras {args.down_s} s y después "
            "restart_node(node-2). Horas exactas en summary.json (faults)."
        ),
        evidence="messages.csv (una fila por mensaje, con la fase y, en la tercera, "
        "cuándo se aceptó), summary.json, trace/ (logs de cada proceso).",
        observed_result=(
            "Reinicio por Ray: crash_node recibió respuesta del proceso nuevo a "
            f"los {summary['crash']['ray_recovery_s']} "
            f"s; envíos p50 {cr['p50_ms']} ms, p95 {cr['p95_ms']} ms, máximo "
            f"{cr['max_ms']} ms; estados {cr['statuses']}. Un nodo caído: p50 "
            f"{one['p50_ms']} ms, p95 {one['p95_ms']} ms; estados {one['statuses']}. "
            f"Dos nodos caídos: p50 {two['p50_ms']} ms; estados {two['statuses']}; "
            f"{before_restart} seguían en cola al volver el nodo; aceptados entre "
            f"{acc['first']} y {acc['last']} s después. Recibidos "
            f"{delivery['received']} de {delivery['expected']}, duplicados "
            f"{delivery['duplicates']}, en orden: {delivery['in_order']}. Estados "
            f"finales {final}; todos confirmados al emisor en "
            f"{summary['all_confirmed_after_s']} s."
        ),
    )
    log(f"resultados en {run.out}")


if __name__ == "__main__":
    main()
