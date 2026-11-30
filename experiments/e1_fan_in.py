"""E1 · Muchos emisores, un receptor (carga W3, punto caliente).

Varios emisores escriben a la vez a un mismo receptor conectado. Todos los
mensajes directos pasan por su buzón de entrada y por el mismo dispositivo,
que los guarda de uno en uno. Mide la contención: cómo crece la latencia con
el número de emisores y si algún envío agota el plazo de la vía directa (1,5 s)
y acaba en los buzones.

    python -m experiments.e1_fan_in --senders 1 2 4 --messages 30
"""

from __future__ import annotations

from typing import Any

from experiments.common import (
    Run,
    Sender,
    base_parser,
    befriend,
    check_delivery,
    cluster,
    latency_summary,
    log,
    register,
    send_burst,
    status_counts,
    write_csv,
    write_json,
    write_observed,
)

NAME = "e1_fan_in"


def main() -> None:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument(
        "--senders", type=int, nargs="+", default=[1, 2, 4], help="senders per round"
    )
    parser.add_argument("--messages", type=int, default=30, help="messages per sender")
    args = parser.parse_args()
    run = Run.start(NAME, args)

    all_rows: list[dict[str, Any]] = []
    rounds: list[dict[str, Any]] = []
    with cluster(run, args) as c:
        for n in args.senders:
            log(f"{n} emisor(es) hacia un receptor")
            receiver = c.device(f"f{n}-receiver")
            register(receiver, "Receptor")
            senders: list[Sender] = []
            for k in range(n):
                s = c.device(f"f{n}-s{k}")
                register(s, f"Emisor {k}")
                _, pr = befriend(s, receiver)
                senders.append(Sender(f"s{k}", s, pr.user_id, group=f"senders={n}"))

            rows, wall_s = send_burst(senders, args.messages, prefix=f"f{n}")
            delivery = [
                check_delivery(
                    receiver,
                    sender.device.profile().user_id,
                    [row["body"] for row in rows if row["sender"] == sender.name],
                )
                for sender in senders
            ]
            c.turn_off_devices()

            total = len(rows)
            rounds.append(
                {
                    "senders": n,
                    "messages": total,
                    "wall_s": round(wall_s, 3),
                    "throughput_msg_s": round(total / wall_s, 1),
                    **latency_summary([r["latency_ms"] for r in rows]),
                    "statuses": status_counts(rows),
                    "received": sum(d["received"] for d in delivery),
                    "duplicates": sum(d["duplicates"] for d in delivery),
                    "all_in_order": all(d["in_order"] for d in delivery),
                }
            )
            all_rows += rows

    write_csv(run.out / "messages.csv", all_rows)
    write_json(run.out / "summary.json", rounds)

    observed = " ".join(
        f"{r['senders']} emisor(es): {r['throughput_msg_s']} msg/s, p50 {r['p50_ms']} "
        f"ms, p95 {r['p95_ms']} ms, estados {r['statuses']}, recibidos "
        f"{r['received']}/{r['messages']}, duplicados {r['duplicates']}, en orden "
        f"{r['all_in_order']}."
        for r in rounds
    )
    write_observed(
        run,
        scenario="Sin fallos: contención en un receptor.",
        workload=f"W3 Punto caliente: {args.senders} emisores hacia un mismo receptor, "
        f"{args.messages} mensajes por emisor, todos a la vez.",
        configuration=f"{args.nodes} nodos, ciclo de {args.tick_ms} ms, semilla "
        f"{args.seed}. Ver run.json.",
        fault_trigger="Ninguno. Lo que cambia entre rondas es solo el número de "
        "emisores simultáneos.",
        evidence="summary.json (una entrada por ronda), messages.csv (una fila por "
        "mensaje), trace/.",
        observed_result=observed,
    )
    log(f"resultados en {run.out}")


if __name__ == "__main__":
    main()
