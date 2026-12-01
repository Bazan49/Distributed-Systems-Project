# Resolver un contacto (lectura del directorio)

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Antes de enviar, el emisor pregunta si el receptor está conectado. Para eso
lee su registro de presencia en los nodos del receptor. Es una **lectura**: no
espera un quórum, pregunta a todos y se queda con la versión válida más
alta.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso del cliente 1
        participant D as DeliveryService
        participant DC as DirectoryClient
        participant Q as QuorumClient
        participant CR as CryptoPort
        participant G as RayNodeGateway
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS
        participant REF as ObjectRef<br/>y ray.wait
    end
    box rgb(46,125,50) Nodos del cliente 2
        participant N as service-node-x<br/>DirectoryService + SQLite
    end

    D->>DC: is_online(cliente 2)
    DC->>Q: resolve(cliente 2)
    Q->>Q: read_targets: sus 3 nodos de siempre<br/>más los reemplazos de los DEAD
    Q->>G: resolve_record(targets, cliente 2, 2000 ms), sin required
    G->>GCS: get_actor por nombre (si no está en caché)
    par a todos a la vez
        G->>N: resolve_record.remote(id), nodo A
        G->>N: resolve_record.remote(id), nodo B
        G->>N: resolve_record.remote(id), nodo C
    end
    Note over N: devuelve el registro guardado,<br/>o nada si ya expiró
    G->>REF: ray.wait hasta que respondan todos<br/>o se agote el plazo
    N-->>G: registro v=17
    N-->>G: registro v=18
    N-->>G: nada (no lo tenía)
    Note over G,N: si un nodo murió con la llamada en curso, la lectura<br/>la espera ~1 s hasta que Ray la da por fallida, aunque ya lo haya reiniciado
    G-->>Q: respuestas
    Q->>Q: membresía: quién respondió
    loop por cada registro recibido
        Q->>CR: check_record_authenticity: el id es el hash<br/>de la clave y la firma es válida
        Q->>Q: ¿es de ese usuario? ¿no ha expirado?
    end
    Q->>Q: latest_record: gana la versión válida más alta (v=18)
    Q-->>DC: registro v=18, o None
    DC-->>D: conectado = hay un registro válido y vigente
```
