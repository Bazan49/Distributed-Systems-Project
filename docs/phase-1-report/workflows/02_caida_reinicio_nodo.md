# Caída y reinicio de un nodo


| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Ray distingue dos formas de morir. `composition/faults.py` reproduce las dos.

```mermaid
%%{init: {'theme': 'base', 'themeCSS': 'g:first-child:not(g g) rect { stroke: #1e1e1e !important; stroke-width: 8000px !important; paint-order: stroke; }', 'themeVariables': {'background': '#1e1e1e', 'fontSize': '18px', 'primaryColor': '#263238', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#eceff1', 'lineColor': '#e0e0e0', 'textColor': '#ffffff', 'actorBkg': '#263238', 'actorBorder': '#eceff1', 'actorTextColor': '#ffffff', 'actorLineColor': '#b0bec5', 'signalColor': '#e0e0e0', 'signalTextColor': '#ffffff', 'labelBoxBkgColor': '#37474f', 'labelBoxBorderColor': '#eceff1', 'labelTextColor': '#ffffff', 'loopTextColor': '#ffffff', 'noteBkgColor': '#6a1b9a', 'noteBorderColor': '#e1bee7', 'noteTextColor': '#ffffff', 'activationBkgColor': '#455a64', 'activationBorderColor': '#eceff1', 'sequenceNumberColor': '#111111'}, 'sequence': {'useMaxWidth': false,'actorFontSize': 18, 'messageFontSize': 18, 'noteFontSize': 17}}}%%
sequenceDiagram
    autonumber
    box rgb(21,101,192) Proceso de un cliente
        participant Q as QuorumClient<br/>+ MembershipService
        participant G as RayNodeGateway
    end
    box rgb(191,54,12) Runtime de Ray
        participant GCS as GCS<br/>nombres y ciclo de vida
    end
    box rgb(46,125,50) Nodo de servicio node-2
        participant P1 as Proceso viejo
        participant P2 as Proceso nuevo
        participant DB as mailbox.db<br/>directory.db
    end

    rect rgba(255,214,0,0.22)
    Note over Q,DB: A. El proceso muere y Ray lo reinicia solo (max_restarts=-1)
    G->>P1: llamada en curso
    GCS->>P1: el proceso muere (crash o ray.kill con no_restart=False)
    GCS->>P2: crea enseguida un proceso nuevo con el mismo nombre<br/>y los mismos argumentos de __init__ (en E2, a los 0,12 s)
    P2->>P2: LogSetup y log actor.restarted
    P2->>DB: reabre los mismos archivos SQLite
    P2->>DB: purge_expired: lo que caducó mientras estaba caído
    P1--xG: RayActorError, ~1 s después de la caída. Con max_task_retries=0 no se repite
    Note over G,P1: Ray espera hasta 1 s a saber por qué murió el actor<br/>antes de fallar la llamada (timeout_ms_task_wait_for_death_info)
    G-->>Q: NodeReply(ok=False, "node down")
    Q->>Q: membresía: node-2 pasa a SUSPECT
    G->>P2: la siguiente llamada usa el mismo handle
    P2-->>G: ok, con todos los datos aceptados antes
    G-->>Q: NodeReply ok, y node-2 vuelve a ALIVE
    end

    rect rgba(0,0,0,0.40)
    Note over Q,DB: B. El proceso muere para siempre (ray.kill con no_restart=True)
    GCS->>GCS: borra el nombre service-node-node-2
    G->>GCS: ray.get_actor: el nombre no existe
    G-->>Q: NodeReply(ok=False, "node down: no actor"), al momento
    Q->>Q: membresía: SUSPECT y, tras 15 s sin respuesta, DEAD
    Note over Q: un nodo DEAD se salta: se escribe en el<br/>siguiente nodo del orden de preferencia
    Note over GCS,DB: alguien lo vuelve a arrancar (restart_node),<br/>con la misma carpeta de datos
    GCS->>P2: actor nuevo con el mismo nombre
    P2->>DB: reabre los mismos archivos
    Q->>G: ping a todos los nodos (cada 5 s), muertos incluidos
    G->>GCS: get_actor otra vez: handle nuevo
    G->>P2: ping.remote()
    P2-->>G: ok, y node-2 vuelve a ALIVE
    end
```

Hay dos casos distintos al llamar a un nodo caído:

- Si el cliente **ya sabe** que está caído (no hay actor con ese nombre), la
  llamada falla al momento.
- Si la llamada **iba al proceso que murió**, tarda en torno a un segundo en
  fallar, aunque Ray ya haya arrancado el proceso nuevo (en E2, a los 0,12 s).
  Antes de fallar una llamada cuya conexión se cortó, Ray espera hasta 1 s a
  saber por qué murió el actor (`timeout_ms_task_wait_for_death_info`).

Una llamada en curso cuando el nodo muere **falla y no se repite**
(`max_task_retries=0`): cada intento debe ser una petición nueva, con otro
*nonce*, y quien decide reintentar es el cliente, con su quórum y sus plazos.
Si Ray la repitiera en el proceso nuevo, reutilizaría el *nonce*, y ese nodo ni
siquiera lo notaría, porque al reiniciarse olvida los *nonces* que vio.
