"""Las cifras de E2 para el reporte, sacadas de la evidencia de la última ejecución.

Lee ``results/e2_node_crash/`` (``summary.json``, ``messages.csv`` y la traza)
y ``results/e0_baseline/summary.json``, y escribe un archivo LaTeX con macros
que la subsección de E2 del reporte usa: las latencias de cada fase, los
tiempos de recuperación, los puntos de la gráfica y las filas de la tabla de
la traza. Así el reporte no lleva ninguna cifra escrita a mano.

    python -m experiments.e2_report        # escribe docs/phase-1-report/sections/e2_datos.tex

No ejecuta nada ni cambia la evidencia: solo la lee.
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime
from pathlib import Path
from typing import Any

HERE = Path(__file__).parent
ROOT = HERE.parent
E2 = HERE / "results" / "e2_node_crash"
E0 = HERE / "results" / "e0_baseline"
OUT = ROOT / "docs" / "phase-1-report" / "sections" / "e2_datos.tex"
NODO = {"node-1": "nodo 1", "node-2": "nodo 2", "node-3": "nodo 3"}
PROCESO = {"client-sender": "cliente 1", "client-receiver": "cliente 2"}


# ---------------------------------------------------------------- formats


def coma(value: float, decimals: int = 1) -> str:
    """A number the Spanish way: ``18,6``."""
    return f"{value:.{decimals}f}".replace(".", ",")


def segundos(ms: float) -> str:
    """Milliseconds as seconds with two decimals: ``1157.8`` -> ``1,16``."""
    return coma(ms / 1000, 2)


def when(ts: str) -> datetime:
    """A trace ``ts`` (``...Z``) or a fault ``utc`` (``...+00:00``)."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def hora(moment: datetime) -> str:
    """Seconds within the minute, as in the report: ``52.283``."""
    return f"{moment.second:02d}.{moment.microsecond // 1000:03d}"


def code(name: str) -> str:
    return "\\code{" + name.replace("_", "\\_") + "}"


# ------------------------------------------------------------------ input


def events(process: str) -> list[dict[str, Any]]:
    path = E2 / "trace" / f"{process}.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def first(items: list[dict[str, Any]], **match: Any) -> dict[str, Any]:
    for item in items:
        if all(item.get(k) == v for k, v in match.items()):
            return item
    raise LookupError(f"no event with {match}")


# ----------------------------------------------------------------- output


def macros(values: dict[str, str]) -> list[str]:
    return [f"\\newcommand{{\\{name}}}{{{value}}}" for name, value in values.items()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args()

    summary = json.loads((E2 / "summary.json").read_text(encoding="utf-8"))
    run = json.loads((E2 / "run.json").read_text(encoding="utf-8"))
    e0 = json.loads((E0 / "summary.json").read_text(encoding="utf-8"))["mailbox"]
    with (E2 / "messages.csv").open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    faults = {(f["action"], f["node"]): f for f in summary["faults"]}
    crash, one, two = summary["crash"], summary["one_down"], summary["two_down"]

    # ---- the slow send of the restart phase
    crash_rows = [r for r in rows if r["phase"] == "crash"]
    slowest = max(crash_rows, key=lambda r: float(r["latency_ms"]))
    top = max(float(r["latency_ms"]) for r in crash_rows)
    ymax = max(100, int(top * 2.5))  # room above the slowest send

    # ---- the head of the queue with two nodes down
    two_rows = [r for r in rows if r["phase"] == "two_down"]
    head_id = two_rows[0]["message_id"]
    last_id = two_rows[-1]["message_id"]
    sender = events("client-sender")
    receiver = events("client-receiver")
    node3 = events("node-3")
    killed = when(faults[("kill_node", "node-3")]["utc"])
    restarted = when(faults[("restart_node", "node-3")]["utc"])
    head = [e for e in sender if e.get("msg") == head_id]
    retries = [e for e in head if e["event"] == "delivery.retry_scheduled"]
    failed = [e for e in head if e["event"] == "quorum.write_failed"]
    accepted = first(head, event="delivery.mailbox_accepted")
    last_accepted = first(sender, event="delivery.mailbox_accepted", msg=last_id)
    node_up = next(
        e
        for e in node3
        if e["event"] in ("actor.started", "actor.restarted")
        and when(e["ts"]) >= restarted
    )
    stored = first(receiver, event="receive.stored", msg=head_id)
    receipt = next(
        e
        for e in sender
        if e["event"] == "receipt.applied" and when(e["ts"]) >= when(stored["ts"])
    )
    login = [e for e in receiver if e["event"] == "session.started"][-1]
    presence = [
        e
        for e in sender
        if e["event"] == "presence.renew_failed"
        and killed <= when(e["ts"]) <= restarted
    ]
    waits = [coma(e["retry_in_ms"] / 1000) for e in retries]
    head_after_up = (when(accepted["ts"]) - when(node_up["ts"])).total_seconds()
    drained = (when(last_accepted["ts"]) - when(node_up["ts"])).total_seconds()

    # ---- the trace table, in time order
    trace: list[tuple[datetime, str, str]] = [
        (
            killed,
            "experimento",
            f"muere el nodo 3 ({code('kill_node')}); el nodo 2 ya estaba caído",
        ),
        (
            when(first(head, event="message.queued")["ts"]),
            "cliente 1",
            f"{code('message.queued')}: el mensaje entra en la cola de salida",
        ),
    ]
    for fail, retry in zip(failed, retries, strict=False):
        confirmed = ", ".join(NODO.get(n, n) for n in fail["confirmed_by"]) or "nadie"
        trace.append(
            (
                when(fail["ts"]),
                "cliente 1",
                f"{code('quorum.write_failed')}: intento {retry['attempt']}, solo "
                f"confirma el {confirmed}; reintento en "
                f"{coma(retry['retry_in_ms'] / 1000)}~s",
            )
        )
    trace += [
        (
            restarted,
            "experimento",
            f"el nodo 3 vuelve a arrancar ({code('restart_node')})",
        ),
        (
            when(node_up["ts"]),
            "nodo 3",
            f"{code(node_up['event'])}: el proceso nuevo reabre sus bases de datos",
        ),
        (
            when(accepted["ts"]),
            "cliente 1",
            f"{code('delivery.mailbox_accepted')}: intento {accepted['attempt']}, "
            "dos nodos lo guardan",
        ),
        (
            when(last_accepted["ts"]),
            "cliente 1",
            f"{code('delivery.mailbox_accepted')}: el último de los "
            f"{len(two_rows)}, en la misma vuelta",
        ),
        (when(login["ts"]), "cliente 2", f"{code('session.started')}: se conecta"),
        (
            when(stored["ts"]),
            "cliente 2",
            f"{code('receive.stored')}: lo recoge y lo guarda",
        ),
        (
            when(receipt["ts"]),
            "cliente 1",
            f"{code('receipt.applied')}: el acuse lo marca entregado",
        ),
    ]
    if presence:
        span = f"{hora(when(presence[0]['ts']))}--{hora(when(presence[-1]['ts']))}"
        trace.append(
            (
                when(presence[0]["ts"]),
                "cliente 1",
                f"{code('presence.renew_failed')} ({span}): {len(presence)} "
                "renovaciones de la presencia sin quórum",
            )
        )
    trace.sort(key=lambda row: row[0])
    trace_rows = " ".join(f"{hora(t)} & {p} & {e} \\\\" for t, p, e in trace)

    points = " ".join(f"({r['index']},{r['latency_ms']})" for r in crash_rows)
    delivery = summary["delivery"]
    values = {
        # what the run used
        "EdosCommit": run["git"]["commit"],
        "EdosRay": run["ray"].rsplit(".", 1)[0],
        "EdosMensajes": str(int(crash["count"])),
        "EdosCaidaS": coma(run["params"]["down_s"], 0),
        "EdosEnviadosAntes": str(crash["sent_before_crash"]),
        # E0 by the mailboxes (the reference)
        "EceroPcincuenta": coma(e0["p50_ms"]),
        "EceroPnoventaycinco": coma(e0["p95_ms"]),
        "EceroMax": coma(e0["max_ms"]),
        "EceroLinea": str(e0["p50_ms"]),  # for the plot: a dot, not a comma
        # the three phases
        "EdosCrashPcincuenta": coma(crash["p50_ms"]),
        "EdosCrashPnoventaycinco": coma(crash["p95_ms"]),
        "EdosCrashMax": coma(crash["max_ms"]),
        "EdosUnoPcincuenta": coma(one["p50_ms"]),
        "EdosUnoPnoventaycinco": coma(one["p95_ms"]),
        "EdosUnoMax": coma(one["max_ms"]),
        "EdosDosPcincuenta": coma(two["p50_ms"]),
        "EdosDosPnoventaycinco": coma(two["p95_ms"]),
        "EdosDosMax": coma(two["max_ms"]),
        "EdosCrashAceptados": str(crash["statuses"].get("accepted", 0)),
        "EdosUnoAceptados": str(one["statuses"].get("accepted", 0)),
        "EdosDosEnCola": str(two["statuses"].get("queued", 0)),
        # recovery
        "EdosRecuperacionS": coma(crash["ray_recovery_s"], 2),
        "EdosLentoS": segundos(float(slowest["latency_ms"])),
        "EdosLentoIndice": slowest["index"],
        "EdosColaAlVolver": str(two["queued_when_node_returned"]),
        "EdosPrimeroTrasVolverS": coma(head_after_up, 2),
        "EdosVaciadaS": coma(drained, 1),
        "EdosIntentosFallidos": str(len(retries)),
        "EdosEsperas": ", ".join(waits[:-1]) + " y " + waits[-1]
        if len(waits) > 1
        else "".join(waits),
        "EdosPresenciaFallos": str(len(presence)),
        "EdosPresenciaS": coma(
            (when(presence[-1]["ts"]) - when(presence[0]["ts"])).total_seconds()
            if presence
            else 0.0
        ),
        # the end
        "EdosRecibidos": str(delivery["received"]),
        "EdosEsperados": str(delivery["expected"]),
        "EdosSinDuplicados": "sin duplicados"
        if delivery["duplicates"] == 0
        else f"con {delivery['duplicates']} duplicados",
        "EdosEnOrden": "en orden" if delivery["in_order"] else "desordenados",
        "EdosEntregados": str(summary["final_statuses"].get("delivered", 0)),
        # the plot and the trace
        "EdosYmax": str(ymax),
        "EdosLineaCaida": coma(crash["sent_before_crash"] - 0.5).replace(",", "."),
        "EdosTraza": trace_rows,
    }
    lines = [
        "% Generado por `python -m experiments.e2_report` a partir de",
        "% experiments/results/e2_node_crash/ y experiments/results/e0_baseline/.",
        f"% Commit de la ejecución: {run['git']['commit']}, "
        f"dirty: {str(run['git']['dirty']).lower()}. No editar a mano.",
        *macros(values),
        "\\newcommand{\\EdosGrafica}{\\addplot[acento, only marks, mark=*, "
        f"mark size=1.4pt] coordinates {{{points}}};}}",
        "",
    ]
    args.out.write_text("\n".join(lines), encoding="utf-8")
    print(f"escrito {args.out}")
    if run["git"]["dirty"]:
        print("AVISO: la ejecución tiene cambios sin confirmar (dirty: true)")


if __name__ == "__main__":
    main()
