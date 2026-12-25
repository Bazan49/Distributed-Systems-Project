# Registro de eventos

Cada proceso del sistema registra lo que hace como **eventos estructurados**.
Este documento explica dónde se guardan, cómo leerlos y qué significa cada
evento, para poder reconstruir el recorrido de un mensaje entre procesos.

## Dónde se guardan

Cada proceso escribe en su propio archivo, un objeto JSON por línea, en el
momento en que ocurre cada evento:

| Proceso | Archivo |
|---|---|
| Nodo de servicio | `logs/node-<n>.jsonl` |
| Dispositivo de un usuario | `logs/device-<dispositivo>.jsonl` |
| Interfaz de un usuario | `logs/cli-<dispositivo>.jsonl` (terminal) o `logs/web-<dispositivo>.jsonl` (web) |
| Lanzador de procesos locales (`launcher.py`) | `logs/launcher.jsonl` |

Las ejecuciones se añaden al final del archivo. Cada una lleva su **número de
arranque** (`boot`: 1, 2, 3…) y un identificador aleatorio (`run`). El último
número de arranque de cada proceso se guarda junto a su registro, en
`logs/<proceso>.boot`, así que un nodo que Docker reinicia escribe `boot: 2`
aunque sea el mismo contenedor. Si ese archivo se pierde o se
estropea, la cuenta vuelve a empezar en 1 (y se avisa con
`logging.boot_unreadable` si estaba estropeado). Por defecto se registran los
eventos de nivel `INFO` o superior; con la variable de entorno
`P08_LOG_LEVEL=DEBUG` se registran todos.

## Cómo leerlos

```bash
# Todos los procesos juntos, ordenados por tiempo
python -m tools.logview logs/*.jsonl

# El recorrido de un mensaje por todos los procesos 
python -m tools.logview logs/*.jsonl --msg 9c1e04b7

# Solo avisos y errores, solo ciertos eventos o solo un proceso
python -m tools.logview logs/*.jsonl --level WARNING
python -m tools.logview logs/*.jsonl --event delivery.
python -m tools.logview logs/*.jsonl --who node-2

# Solo el segundo arranque de node-2 (después de un reinicio)
python -m tools.logview logs/*.jsonl --who node-2#2

# En vivo, mientras el sistema funciona
tail -f logs/*.jsonl | python -m tools.logview
```

## Formato de un evento

```json
{"ts":"2026-11-30T16:41:16.126Z","level":"INFO","logger":"p08.delivery","event":"delivery.mailbox_accepted","pid":13533,"process":"device-sender","boot":3,"run":"544112e6","device":"sender","msg":"d149e05feb919059ca8fa91db46af137","seq":14,"attempt":1}
```

| Campo | Contenido |
|---|---|
| `ts` | Hora UTC, con milisegundos |
| `level` | `DEBUG`, `INFO`, `WARNING` o `ERROR` |
| `event` | Nombre del evento (ver el catálogo) |
| `process`, `boot`, `run`, `pid` | Proceso que lo emite, su número de arranque, identificador de la ejecución y proceso del sistema operativo. Un `boot` mayor con el mismo `process` indica que el proceso se reinició; `logview` lo muestra junto al nombre: `node-2#1`, `node-2#2` |
| `device` / `node` | Dispositivo o nodo que lo emite |
| `msg` | Identificador completo del mensaje: permite seguirlo entre procesos |
| `peer`, `user`, `conv` | Usuario o conversación, acortados a 8 caracteres |
| `seq`, `lamport`, `attempt` | Número de secuencia, sello de Lamport e intento de entrega |
| `reason`, `outcome` | Motivo o resultado de una decisión |

Los niveles se usan así: `INFO` para los cambios de estado relevantes,
`WARNING` para situaciones anómalas que el sistema maneja (una firma inválida,
un quórum no alcanzado), `ERROR` para fallos inesperados y `DEBUG` para el
detalle de cada paso, incluido lo que se repite por diseño, como los mensajes
duplicados.

## Privacidad

Los registros **nunca** contienen el texto de los mensajes, contraseñas,
claves, firmas, enlaces de contacto ni alias. Los usuarios aparecen solo por su
identificador acortado. Si un campo sensible llegara a registrarse, se escribe
como `[redacted]`.

## Catálogo de eventos

### Cliente

| Evento | Nivel | Significado |
|---|---|---|
| `account.created` | INFO | Se creó la cuenta del dispositivo |
| `account.refused` | INFO | No se creó la cuenta (`reason`: alias inválido, contraseña débil o cuenta ya existente) |
| `login.succeeded` | INFO | Inicio de sesión correcto |
| `login.failed` | WARNING | Inicio de sesión fallido (`reason`: sin cuenta, contraseña incorrecta o clave que no corresponde) |
| `session.started` / `session.ended` | INFO | El usuario se conecta o se desconecta |
| `message.queued` | INFO | Un mensaje entra en la cola de salida (`kind`: texto, solicitud, aceptación o acuse) |
| `delivery.direct_delivered` | INFO | El receptor confirmó el mensaje por la vía directa |
| `delivery.direct_ack_rejected` | WARNING | Alguien respondió en la dirección del receptor con un acuse que no es suyo (otra firma, otro usuario u otro mensaje): no cuenta como entregado y el mensaje va a los buzones (`endpoint`) |
| `delivery.mailbox_accepted` | INFO | Dos nodos guardaron el mensaje en los buzones |
| `delivery.retry_scheduled` | WARNING | El envío falló; se reintentará tras `retry_in_ms` |
| `delivery.expired` | WARNING | Se agotaron los intentos: el mensaje no se pudo entregar |
| `delivery.waiting_for_earlier` | DEBUG | El mensaje espera a que salga uno anterior de su conversación |
| `receive.stored` | INFO | Un mensaje se guarda en el historial (`late`: llegó tras saltar su hueco) |
| `receive.buffered` / `receive.duplicate` | DEBUG | Un mensaje espera a uno anterior, o es una copia de uno ya recibido |
| `receive.deferred` | INFO | Un mensaje se deja para más tarde (remitente desconocido o demasiado adelantado) |
| `receive.rejected` | WARNING | Un mensaje se descarta (`reason`: firma inválida, ilegible, en conflicto o para otro usuario) |
| `receive.gap_skipped` | WARNING | Se dejó de esperar un hueco en la secuencia de un remitente |
| `contact.added` | INFO | El usuario añade un contacto a partir de su enlace |
| `contact.link_refused` | INFO / WARNING | Un enlace de contacto no es válido (WARNING si su firma es falsa) |
| `contact.request_received` | INFO | Llega una solicitud de contacto |
| `contact.request_dropped` | WARNING | Se descarta una solicitud (bandeja llena, ilegible o firma inválida) |
| `contact.accepted` / `contact.confirmed` | INFO | El usuario acepta una solicitud, o el otro acepta la suya |
| `contact.accepted_again` | INFO | Un contacto activo vuelve a pedir la conexión y se le responde |
| `contact.rejected` / `contact.removed` | INFO | Se rechaza una solicitud o se elimina un contacto |
| `contact.look_alike` | WARNING | Un contacto tiene el mismo alias que otro: posible suplantación |
| `receipt.queued` | DEBUG | El receptor pone en cola un acuse de recibo (`count`: mensajes que confirma) |
| `receipt.applied` | INFO | Un acuse marca como entregados `count` mensajes |
| `client.tick` | DEBUG | Resumen de una vuelta del bucle periódico, si hizo algo |
| `client.tick_failed` | ERROR | Una vuelta del bucle falló; la siguiente lo reintenta |

### Nodos y comunicación con ellos

| Evento | Nivel | Significado |
|---|---|---|
| `quorum.write` | DEBUG | Una escritura (depósito o presencia) alcanzó el quórum (`confirmed_by`: nodos que la guardaron) |
| `quorum.write_failed` | WARNING | Una escritura no alcanzó el quórum |
| `node.state_changed` | INFO / WARNING | El cliente cambia su opinión sobre un nodo: vivo, sospechoso o muerto (WARNING si muerto) |
| `presence.published` | DEBUG | El usuario publicó su presencia (`expires_in_ms`: cuánto dura) |
| `presence.renew_failed` | WARNING | No se pudo renovar la presencia (`retry_in_ms`: cuánto espera antes de reintentar, cada vez más tras cada fallo seguido) |
| `record.accepted` / `record.rejected` | DEBUG / WARNING | Un nodo acepta o rechaza un registro de presencia (por ejemplo, firma inválida o caducado) |
| `mailbox.deposited` | DEBUG | Un nodo guarda un mensaje en un buzón |
| `mailbox.collected` / `mailbox.acknowledged` | DEBUG | Un usuario recoge su buzón, o confirma lo recogido para que se borre |
| `mailbox.request_refused` | WARNING | Un nodo rechaza una petición al buzón (repetida, mal firmada, caducada o de otro usuario) |
| `node.purged` / `node.purge_failed` | DEBUG / ERROR | Un nodo borra mensajes y registros caducados, o falla al hacerlo |
| `node.started` | INFO | Un nodo abre sus bases de datos y arranca; tras un reinicio aparece otra vez, con otro `boot` |
| `node.call_timeout` | WARNING | Un nodo no respondió a tiempo a una llamada por TCP (`method`, `timeout_ms`) |
| `node.listening` / `node.stopped` | INFO | Un nodo empieza a atender en su dirección (`address`), o se detiene |
| `node.start_failed` | ERROR | Un nodo no pudo arrancar (puerto ocupado, base de datos que no abre…) |
| `launcher.ready` / `launcher.stopped` | INFO | El lanzador tiene todos los procesos listos (`nodes`, `devices`), o los ha detenido todos |
| `launcher.start_failed` | ERROR | Un proceso no arrancó; el lanzador detuvo los que ya había arrancado (`error`) |
| `launcher.process_exited` | WARNING | Un proceso del lanzador terminó sin que nadie lo detuviera (`process`, `code`) |
| `launcher.killed` | WARNING | Un proceso no se detuvo con SIGTERM a tiempo y se mató con SIGKILL (`process`) |
| `rpc.bad_frame` | WARNING | Un servidor recibe una trama vacía o demasiado grande (`length`) y cierra la conexión |
| `rpc.method_failed` | ERROR | Un método falló en el servidor; el cliente solo recibe `node_error`/`internal` |
| `rpc.busy` | WARNING | Un servidor pasa uno de sus límites de sobrecarga y responde `node_error`/`busy`: `reason` es `connections` (demasiadas conexiones abiertas: se cierra la nueva, con `peer`) o `queue` (demasiadas peticiones esperando un hilo: se rechaza esa, con `peer` y `method`) |
| `rpc.expired` | DEBUG | Una petición caducó en la cola del servidor: ni se ejecuta ni se responde |
| `rpc.late_answer` | DEBUG | Llega una respuesta que nadie espera (su llamada ya agotó el plazo): se ignora |
| `rpc.bad_response` | WARNING | Un servidor responde algo que no es nuestro RPC: se cierra la conexión |

### Inyección de fallos

Solo aparecen en un dispositivo arrancado con `--fault-injection` (ver
[docs/phase-2/inyeccion-de-fallos.md](phase-2/inyeccion-de-fallos.md)).

| Evento | Nivel | Significado |
|---|---|---|
| `fault.injection_on` | WARNING | El dispositivo arranca obedeciendo las reglas de fallos de `file` |
| `fault.rules_loaded` | INFO | Las reglas cambiaron y se leyeron de nuevo: `rules` dice cuántas hay (0 al borrar el archivo) |
| `fault.rules_invalid` | WARNING | El archivo de reglas no se puede leer como reglas (`error`): se siguen usando las que había |
| `fault.applied` | DEBUG | Una regla rompe una llamada: `action` (`block`, `delay` o `drop`), `address` y `method` |

### Vía directa e interfaz

| Evento | Nivel | Significado |
|---|---|---|
| `logging.configured` | INFO | El proceso empieza a registrar: es el primer evento de cada arranque |
| `logging.boot_unreadable` | WARNING | El archivo `<proceso>.boot` no tenía un número de arranque válido: la cuenta vuelve a empezar en 1 |
| `direct.listening` / `direct.stopped` | INFO | El dispositivo empieza o deja de aceptar envíos directos, al iniciar o cerrar sesión (`endpoint`) |
| `direct.unreachable` / `direct.not_settled` | DEBUG | Un envío directo no llega o no se confirma: el mensaje va a los buzones |
| `direct.unreadable_ack` | WARNING | La respuesta a un envío directo no se puede leer como acuse: el mensaje va a los buzones |
| `cli.store_failed` | ERROR | La interfaz no pudo leer o guardar datos del dispositivo |
