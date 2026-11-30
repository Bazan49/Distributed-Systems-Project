# Envío directo (*peer-to-peer*)


| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

El cliente 2 está conectado. El mensaje va de dispositivo a dispositivo a
través del **buzón de entrada** del receptor: un actor de Ray registrado con el
nombre `client-<user_id>`, que solo existe mientras el usuario está conectado.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso del cliente 1 · actor del dispositivo
        participant UI as Interfaz<br/>RemoteClient
        participant H1 as ClientHost<br/>candado único
        participant SM as SendMessageService
        participant S1 as SQLite local
        participant D as DeliveryService
        participant T1 as RayPeerTransport
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS
        participant IN as Inbox del cliente 2<br/>actor asíncrono client-id
    end
    box rgb(21,101,192) Proceso del cliente 2 · actor del dispositivo
        participant T2 as RayPeerTransport<br/>hilo de escucha
        participant RM as ReceiveMessagesService
        participant S2 as SQLite local
    end

    UI->>H1: send.remote(cliente 2, texto)
    H1->>SM: send_text (con el candado)
    SM->>SM: seq y Lamport, cifra para el receptor,<br/>firma el sobre (cifrar y luego firmar)
    SM->>S1: enqueue_outgoing: estado QUEUED (duradero)
    H1->>D: deliver_due(): el primero de la conversación
    D->>D: is_online(cliente 2): ver flujo 4
    D->>T1: send_direct(cliente 2, sobre, 1500 ms)
    T1->>GCS: ray.get_actor("client-id del cliente 2")
    GCS-->>T1: handle del Inbox
    T1->>IN: deliver.remote(bytes, 1,5 s)
    Note over IN: encola el sobre y espera el veredicto
    T2->>IN: next.remote(espera larga)
    IN-->>T2: (clave, bytes)
    T2->>T2: Envelope.from_bytes: validación estricta
    T2->>RM: receive (con el candado del cliente 2)
    Note over RM: ¿para mí? ¿repetido? clave del contacto,<br/>firma, descifrar, ordenar por seq
    RM->>S2: commit_inbound: historial y orden,<br/>en una sola transacción
    RM-->>T2: asentado
    T2->>IN: settle.remote(clave, True)
    IN-->>T1: True
    T1-->>D: DELIVERED
    D->>S1: estado DELIVERED
    H1-->>UI: mensaje con estado entregado (✓✓)
    alt no hay Inbox, o no hay veredicto en 1,5 s
        T1-->>D: UNREACHABLE, nunca una excepción
        Note over D: no cuenta como intento fallido:<br/>pasa a los buzones (flujo 6)
    end
```

- El receptor **recoge** (*pull*) del buzón de entrada en lugar de recibir una
  llamada. Un actor de Ray no puede llamar a un proceso cualquiera, y así el
  receptor controla su ritmo.
- **Entregado** significa que el receptor *guardó* el mensaje. Un envío que
  agotó el plazo no se cancela: puede llegar después, y el receptor descarta el
  duplicado por su identificador.

