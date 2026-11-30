# Acuse de recibo (RECEIPT)

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Un mensaje diferido queda **aceptado (✓)**, pero el emisor no está presente
cuando el receptor lo recoge. El receptor le responde con un **acuse de
recibo**: un mensaje más, de tipo RECEIPT, cifrado y firmado, que lleva la
lista de los identificadores recibidos.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso del cliente 2 · receptor
        participant RC2 as ReceiptsService
        participant SM2 as SendMessageService
        participant D2 as DeliveryService
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS
        participant IN1 as Inbox del cliente 1<br/>(si está conectado)
    end
    box rgb(46,125,50) Nodos de servicio
        participant N as Buzones del cliente 1<br/>(si está desconectado)
    end
    box rgb(21,101,192) Proceso del cliente 1 · emisor
        participant RM1 as ReceiveMessagesService
        participant RC1 as ReceiptsService
        participant S1 as SQLite local
        participant CA1 as ClientApp<br/>+ ClientHost
        participant UI as Interfaz<br/>wait_for_change
    end

    Note over RC2: tras una recogida (flujo 7), con los textos<br/>que ya están en el dispositivo
    RC2->>SM2: queue(RECEIPT, ids), uno por conversación<br/>(se parte si hay demasiados ids)
    SM2->>SM2: cifra, firma, seq propio: es un<br/>mensaje como cualquier otro
    SM2->>D2: queda QUEUED en la cola de salida
    alt cliente 1 conectado: vía directa (flujo 5)
        D2->>GCS: get_actor("client-id del cliente 1")
        D2->>IN1: deliver.remote(acuse)
        IN1->>RM1: el hilo de escucha del cliente 1 lo recoge
    else cliente 1 desconectado: buzones (flujos 6 y 7)
        D2->>N: deposit con quórum 2 de 3
        N->>RM1: lo recoge al conectarse
    end
    RM1->>RM1: el mismo proceso: firma, descifrar, ordenar
    RM1->>RC1: on_released(acuse), antes de confirmar la transacción
    RC1->>RC1: solo cuentan los ids de mensajes enviados<br/>a ESE receptor, en ESA conversación
    RC1->>S1: ACCEPTED a DELIVERED, en la misma transacción<br/>(aplicarlo dos veces no cambia nada)
    Note over RC1: log receipt.applied
    RC1-->>RM1: acuse aplicado
    RM1-->>CA1: resultado: hay mensajes liberados
    CA1->>CA1: _changed(): avisa a sus oyentes
    CA1-->>UI: ClientHost._on_change despierta a wait_for_change
    UI->>UI: el mensaje pasa a entregado (✓✓)
```

- Solo el **receptor** puede confirmar, y con su firma. La confirmación de un
  nodo no valdría, porque los nodos no son de confianza.
- Un acuse **nunca se confirma** a su vez. Así dos clientes no se responden
  acuses para siempre.
- Los nodos **no distinguen** un acuse de un texto: viaja cifrado como
  cualquier otro mensaje.
