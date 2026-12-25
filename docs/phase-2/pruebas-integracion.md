# Pruebas de integración

Estas pruebas levantan el sistema completo con procesos locales (5 nodos y
los dispositivos alice y bob, cada uno en su proceso y en puertos libres) y
lo manejan como lo hacen las interfaces: por el puerto de control de cada
dispositivo. No necesitan Docker y se ejecutan en el CI.

Están en `tests/integration/`. Los ayudantes comunes están en
`tests/support/people.py`:

- `People` registra a alice y a bob y los hace contactos;
- `envelopes_on` cuenta los sobres que el buzón de un nodo guarda en disco;
- `until` espera a que algo ocurra, con un límite de tiempo.

Los fallos se provocan con `LocalFaults` ([fallos-locales.md](fallos-locales.md)).

```bash
pytest tests/integration
```

## Receptor desconectado

`tests/integration/test_offline_receiver.py`

```mermaid
sequenceDiagram
    participant A as alice
    participant N as 5 nodos
    participant B as bob
    Note over B: stop: bob desconectado
    A->>N: deposit (3 mensajes)
    N-->>A: 3 de 5 lo guardan: aceptado
    Note over N: los 5 buzones guardan los 3 sobres
    Note over B: start + login
    B->>N: collect (quórum de lectura de 3)
    N-->>B: los 3 sobres
    B->>N: acknowledge, a todos sin esperar
    Note over N: los 5 borran los sobres
    B-->>A: acuse de recibo: entregado
```

| Prueba | Qué comprueba |
|---|---|
| `test_an_offline_receiver_gets_each_message_once_and_the_nodes_delete_it` | Con bob parado, los 3 mensajes de alice quedan `accepted` y los 5 buzones los guardan. Al volver, bob los recibe en orden; los 5 nodos los borran; recoger otras tres veces no muestra ninguno dos veces; alice los ve `delivered` |
| `test_a_receiver_back_after_a_node_restart_still_gets_everything_once` | Un nodo que se cae y vuelve mientras bob está fuera conserva su copia en disco. Bob la recibe una vez y todos los nodos, también el reiniciado, la borran |

El borrado se comprueba en el propio disco de cada nodo (`mailbox.db`), no
preguntando al nodo. Así se ve que la confirmación llegó a todos y que no
queda ninguna copia que pudiera entregarse otra vez.
