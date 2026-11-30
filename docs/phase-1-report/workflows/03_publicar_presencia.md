# Publicar presencia (quórum de escritura)

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Un usuario conectado anuncia «estoy en línea hasta tal hora» con un **registro
firmado** en el directorio de sus 3 nodos. Basta con que lo guarden 2. Se hace
al iniciar sesión y, después, cada vez que a la presencia le quedan 20 de sus
30 segundos.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso del cliente 1 · actor del dispositivo
        participant H as ClientHost<br/>bucle cada 500 ms
        participant CA as ClientApp
        participant DC as DirectoryClient
        participant CR as CryptoPort<br/>NaClCrypto
        participant Q as QuorumClient
        participant G as RayNodeGateway
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS
        participant REF as ObjectRef<br/>y ray.wait
    end
    box rgb(46,125,50) Nodos del cliente 1
        participant N as service-node-x (los 3)<br/>DirectoryService + SQLite
    end

    H->>CA: tick()
    CA->>DC: renew_if_due()
    Note over DC: solo si quedan menos de 20 s<br/>de presencia (o al iniciar sesión)
    DC->>DC: next_version(): mayor que todas las anteriores
    DC->>CR: sign(clave privada, registro)
    Note over DC: registro = clave pública, versión,<br/>expira dentro de 30 s, firma
    DC->>Q: publish_record(registro)
    Q->>Q: write_targets: los 3 nodos del usuario<br/>(rendezvous hashing), sin los DEAD
    Q->>G: publish_record(targets, registro, required=2, 2000 ms)
    G->>GCS: get_actor por nombre (si no está en caché)
    par las 3 llamadas a la vez
        G->>N: publish_record.remote(registro), nodo A
        G->>N: publish_record.remote(registro), nodo B
        G->>N: publish_record.remote(registro), nodo C
    end
    Note over N: cada nodo comprueba la forma, que el id sea<br/>el hash de la clave, la firma, el lease<br/>y que la versión sea mayor. Guarda en SQLite<br/>(log record.accepted o record.rejected)
    G->>REF: ray.wait(num_returns=1) en bucle
    N-->>G: ok (stored), nodo A
    N-->>G: ok (stored), nodo B
    Note over G: 2 confirmaciones: quórum. El tercero<br/>no se espera ni se cancela
    G-->>Q: [A ok, B ok]
    Q->>Q: membresía: A y B vivos. Log quorum.write
    Q-->>DC: WriteResult accepted
    DC-->>CA: presence.published
    alt sin quórum (2 nodos caídos)
        Q-->>DC: WriteResult no_quorum (log quorum.write_failed)
        DC-->>CA: presence.renew_failed. Se reintenta en la próxima vuelta del bucle
    end
```

El nodo **no confía** en el cliente: valida el registro antes de guardarlo. Y
nadie puede alargar la presencia de otro, porque la duración va dentro de la
firma.
