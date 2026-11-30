# Envío diferido (depósito en los buzones con quórum)

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

El cliente 2 está desconectado: no tiene buzón de entrada. El mensaje se
deposita en sus **3 nodos** y queda aceptado con **2 confirmaciones**.

En el caso normal su presencia ya caducó y el envío directo ni se intenta. Los
primeros pasos del diagrama solo ocurren si cerró la sesión hace menos de
30 s: al salir no retira su presencia, que caduca sola.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso del cliente 1
        participant D as DeliveryService
        participant T1 as RayPeerTransport
        participant Q as QuorumClient
        participant M as MembershipService
        participant G as RayNodeGateway
        participant S1 as SQLite local
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS
        participant REF as ObjectRef<br/>y ray.wait
    end
    box rgb(46,125,50) Nodos del cliente 2
        participant NA as service-node-A
        participant NB as service-node-B
        participant NC as service-node-C
    end

    Note over D,GCS: Normalmente la presencia ya dice desconectado y los pasos<br/>1 a 4 no ocurren. Solo pasan si sigue vigente: al cerrar<br/>sesión no se retira, caduca sola en 30 s
    D->>T1: send_direct, solo si la presencia sigue vigente
    T1->>GCS: get_actor("client-id del cliente 2")
    GCS-->>T1: no existe (desconectado)
    T1-->>D: UNREACHABLE
    D->>Q: deposit(sobre)
    Q->>M: ¿qué nodos no están DEAD?
    Q->>Q: write_targets: los 3 nodos del cliente 2
    Q->>G: deposit([A,B,C], bytes, required=2, 2000 ms)
    G->>GCS: get_actor por nombre (si no está en caché)
    par las 3 llamadas a la vez, cada una devuelve un ObjectRef
        G->>NA: deposit.remote(bytes)
        G->>NB: deposit.remote(bytes)
        G->>NC: deposit.remote(bytes)
    end
    Note over NA,NC: MailboxService: from_bytes valida, idempotente<br/>por id de mensaje, caduca a los 14 días,<br/>guarda en mailbox.db (log mailbox.deposited)
    G->>REF: ray.wait(pendientes, num_returns=1,<br/>timeout=tiempo restante)
    NB-->>G: ok (stored)
    NA-->>G: ok (stored)
    Note over G: 2 confirmaciones: quórum. C queda fuera<br/>del resultado sin contar como fallo,<br/>y su llamada sigue en segundo plano
    G-->>Q: [B ok, A ok]
    Q->>M: report_success(A, B)
    Q-->>D: WriteResult accepted (log quorum.write)
    D->>S1: estado ACCEPTED (✓). Log delivery.mailbox_accepted
    NC-->>G: ok, en segundo plano: nadie lo espera
    alt sin quórum (2 nodos caídos o sin respuesta en 2 s)
        Q-->>D: no_quorum (log quorum.write_failed)
        D->>S1: sigue QUEUED, attempts+1, reintento con espera<br/>exponencial y aleatoria (log delivery.retry_scheduled)
        Note over D: los mensajes siguientes de la conversación<br/>esperan detrás (FIFO). Tras 12 fallos: EXPIRED
    end
```

