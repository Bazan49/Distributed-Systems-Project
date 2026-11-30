# Descubrimiento de nodos

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Un cliente nuevo solo conoce las **semillas** de la configuración. El resto lo
aprende, a través de un nodo, del registro de nombres de Ray.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(29,107,197) Proceso del cliente · actor del dispositivo
        participant F as RayClientFactory
        participant G as RayNodeGateway
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS<br/>registro de actores con nombre
    end
    box rgb(46,125,50) Nodos de servicio · semillas
        participant S1 as service-node-node-1
        participant S2 as service-node-node-2
    end

    F->>G: from_seeds([node-1, node-2], namespace)
    G->>GCS: ray.get_actor("service-node-node-1"), ("...-node-2")
    GCS-->>G: handles de los actores
    par se pregunta a todas las semillas a la vez
        G->>S1: list_nodes.remote()
        G->>S2: list_nodes.remote()
    end
    S1->>GCS: list_named_actors(all_namespaces=True)
    GCS-->>S1: service-node-1, -2, -3 del namespace
    Note over S1: quita los pares que su membresía<br/>considera DEAD
    S1-->>G: NodeReply ok [node-1, node-2, node-3]
    Note over G: ray.wait con required=1: basta la primera<br/>respuesta válida. En la Fase 1 la lista<br/>se aprende solo aquí, al arrancar
    G-->>F: pasarela con los 3 nodos
    Note over F,S2: Si NINGUNA semilla responde: DiscoveryError<br/>y el cliente no arranca, aunque otro nodo esté vivo
```
