# Recogida autenticada (*collect* y *acknowledge*)

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Al iniciar sesión, y después cada 10 s, el cliente 2 recoge lo que espera en
sus buzones. Cada petición es un **`MailboxRequest` firmado** con su clave
privada. Así demuestra que es el dueño del buzón, y nadie más puede leerlo ni
vaciarlo.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso del cliente 2 · actor del dispositivo
        participant H as ClientHost<br/>bucle cada 500 ms
        participant CA as ClientApp
        participant CR as CryptoPort
        participant Q as QuorumClient
        participant G as RayNodeGateway
        participant RM as ReceiveMessagesService
        participant RC as ReceiptsService
    end
    box rgb(191,54,12) Runtime de Ray
        participant REF as ObjectRef<br/>y ray.wait
    end
    box rgb(46,125,50) Nodos del cliente 2
        participant N as service-node-x (los 3)<br/>MailboxService + ReplayGuard + SQLite
    end

    H->>CA: tick(). Recogida al conectarse y cada 10 s
    CA->>CR: MailboxRequest COLLECT: clave pública, hora,<br/>límite 100, nonce aleatorio, firma de todo
    CA->>Q: collect(petición)
    Q->>Q: read_targets: nodos que pueden tener el buzón
    Q->>G: collect(targets, bytes de la petición, 2000 ms)
    par la MISMA petición a todos
        G->>N: collect.remote(petición), nodo A
        G->>N: collect.remote(petición), nodo B
        G->>N: collect.remote(petición), nodo C
    end
    Note over N: ANTES de tocar el almacén: el buzón es el hash<br/>de la clave, la firma es válida, la hora está<br/>a menos de 5 min y el nonce no se vio (ReplayGuard).<br/>Luego, hasta 100 sobres no caducados
    G->>REF: ray.wait hasta todos o el plazo
    N-->>G: sobres (bytes), de cada nodo
    G->>G: Envelope.from_bytes valida cada uno
    G-->>Q: respuestas
    Q->>Q: merge_envelopes: une y quita repetidos por id
    Q-->>CA: sobres
    CA->>RM: receive_batch: el mismo proceso que en la vía directa
    RM-->>CA: resultados y lista de ids asentados
    CA->>RC: send_receipts: ver flujo 8 (ANTES de confirmar)
    CA->>CR: MailboxRequest ACKNOWLEDGE: ids (hasta 256),<br/>nonce nuevo, firma
    CA->>Q: acknowledge(petición)
    Q->>G: acknowledge(targets, petición)
    G->>N: acknowledge.remote(petición), a todos
    Note over N: mismas comprobaciones,<br/>y borra esos sobres
    N-->>G: cuántos borró
    alt petición falsa, ajena, vieja o repetida
        N-->>G: NodeReply refused (log mailbox.request_refused)
        Note over N: el almacén no se toca. Un rechazo<br/>significa que el nodo está vivo
    end
```

- La recogida **lee de todos** los nodos y une los resultados. Un sobre
  aparece hasta 3 veces y el receptor descarta las copias por su
  identificador.
- **Se confirma después de guardar.** Si el cliente se cae entre las dos
  cosas, vuelve a recoger esos sobres y los descarta como duplicados. Nunca se
  borra algo que no se guardó.

