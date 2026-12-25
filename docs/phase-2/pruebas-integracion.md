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

## Dos nodos caídos

`tests/integration/test_two_nodes_down.py`

Bob está desconectado, así que todo pasa por los buzones. La prueba se
ejecuta dos veces: con node-4 y node-5 caídos, y con node-1 y node-2, que
son semillas.

```mermaid
sequenceDiagram
    participant A as alice
    participant U as 3 nodos vivos
    participant D as 2 nodos caídos
    participant B as bob
    A->>U: «before»
    A->>D: «before»
    Note over D: stop: se caen con su copia de «before»
    A->>U: «during 1», «during 2» (3 de 5: aceptados)
    Note over B: vuelve
    B->>U: collect: los tres mensajes
    B->>U: acknowledge: los borran
    B--xD: el acuse no les llega
    Note over D: start: vuelven con la copia vieja
    Note over U: stop de 2 de ellos: quedan 3 vivos
    B->>D: collect: «before» otra vez
    Note over B: ya lo tiene: no se muestra dos veces
    B->>D: acknowledge: la borran
```

| Paso | Qué comprueba |
|---|---|
| Con 2 nodos caídos | Los dos mensajes se aceptan con los 3 nodos vivos (W = 3) |
| Bob vuelve | Aunque estén caídas dos semillas, arranca con la tercera y recoge los tres mensajes de los 3 nodos vivos (R = 3) |
| Los nodos vuelven | Conservan en disco su copia vieja de «before». Se paran otros dos nodos, así que el quórum de lectura son los dos que volvieron y el que queda |
| Siguiente recogida | Bob vuelve a leer «before» de ellos, no lo muestra dos veces y lo confirma; los dos nodos lo borran |
| Al final | Bob ve los tres mensajes una sola vez y alice los ve `delivered` |

Que los nodos que vuelven lleguen a 0 sobres demuestra que Bob sí leyó de
ellos: solo borran después de su confirmación. La recogida que los alcanza es
la siguiente programada (`collect_interval_ms`, 10 s), así que ese paso
tiene un límite de tiempo calculado a partir de ese intervalo.

**Por qué se paran otros dos nodos.** Una recogida termina con las 3
primeras respuestas (R = 3). Si los 5 nodos están vivos, los que nunca se
cayeron suelen responder antes, y la copia vieja puede quedarse sin leer
durante varias recogidas. Eso no es un error: si se lee, no se muestra dos
veces; si no se lee, caduca. Que un nodo rezagado se ponga al día por sí
solo sería la lectura reparadora, que queda fuera de alcance. Pero la prueba
tiene que asegurarse de leerla, y por eso deja vivos solo 3 nodos, entre
ellos los dos que tienen la copia vieja. La primera versión de la prueba no
lo hacía y falló una vez con el CI cargado.
