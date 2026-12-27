# Formato de trama y de RPC (versión 1)

## 1. Trama

```
+----------------------+------------------------------+
| longitud: 4 bytes    | contenido: `longitud` bytes  |
| sin signo, big-endian| un objeto JSON canónico      |
+----------------------+------------------------------+
```

- `MAX_FRAME_BYTES = 1 MiB` (1 048 576), en `source/domain/node_replies.py`.
  Cabe un sobre máximo (128 KiB, unos 171 KiB en base64) varias veces; una
  recogida que no cabe se recorta (sección 4.1).
- Longitud `0` o mayor que el máximo: el receptor **no lee el
  contenido**, responde `rejected`/`malformed` con `id: null` y cierra la
  conexión.
- Se lee exactamente lo anunciado. Si la conexión se corta a mitad de trama,
  la trama se descarta: nunca se procesa una trama incompleta.
- Una vez llegada la cabecera, el contenido debe llegar en 5 s; si no, se
  cierra la conexión (así un emisor lento no retiene un hilo del servidor).
- Una conexión puede llevar varias peticiones seguidas, también a la vez.
  El servidor la cierra cuando está **inactiva**: ninguna llamada suya en
  curso y 30 s desde su última petición o su última respuesta. Una llamada
  que dura más de 30 s mantiene abierta su conexión hasta que responde.
- Quien llama deja de reutilizar una conexión sin llamadas pendientes a los
  20 s de su última petición o respuesta, y abre otra. Los dos cuentan desde
  los mismos momentos, así que quedan 10 s de margen: una petición nueva
  nunca sale cuando el servidor está cerrando.
- Una petición que no cabe en una trama no se envía: es un error de quien
  llama (`ValueError`), como un nombre de método inválido.

## 2. JSON canónico

- **Al enviar**, `canonical_json` de `source/domain/canonical.py`: claves
  ordenadas, sin espacios y solo ASCII. Así los mismos datos dan los mismos
  bytes en cualquier máquina.
- **Al recibir**, `parse_json_object(datos, MAX_FRAME_BYTES)`:
  - UTF-8 válido;
  - un objeto en la raíz;
  - claves sin repetir.
- Después, `require_keys` exige **exactamente** los campos de la sección 3 o
  la 4, ni uno más ni uno menos.
- Los enteros se comprueban con `is_int`, para que `true` no pase por `1`.
- Los bytes viajan en base64url sin relleno (`b64e`/`b64d`), y `b64d` rechaza
  las formas no canónicas.
- Nunca viajan objetos de Python serializados (nada de `pickle`).

## 3. Petición

```json
{"args":"eyJ1c2VyIjoiYWxpY2UifQ","deadline_ms":1500,"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","method":"mailbox.fetch","v":1}
```

| Campo | Tipo | Regla |
|---|---|---|
| `v` | entero | Siempre `1`. Otra versión → `rejected`/`malformed`. |
| `id` | texto | Lo elige el cliente: 16 bytes aleatorios en base64url (22 caracteres). Único entre las peticiones abiertas de esa conexión. |
| `method` | texto | Cumple `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`, con 64 caracteres como máximo. El catálogo de métodos del nodo está en la sección 4.2; el del puerto de control del dispositivo, en la 4.3, y el de la vía directa, en la 4.4. |
| `args` | texto | Los argumentos como bytes en base64url. Qué hay dentro (normalmente JSON canónico o un sobre firmado) lo define cada método. |
| `deadline_ms` | entero | El **tiempo que le queda** a la llamada, en ms, de 1 a 60 000. |

`deadline_ms` es un tiempo relativo y no una hora, así que no depende de que
los relojes de las máquinas coincidan.

El servidor apunta `llegada + deadline_ms` como límite local. Si al sacar la
petición de la cola el plazo ya pasó, **no la ejecuta ni responde**: el
cliente ya dejó de esperar.

## 4. Respuesta

Éxito:

```json
{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":true,"result":"W10","v":1}
```

Error:

```json
{"error":{"code":"denied","kind":"rejected","message":"stale record"},"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":false,"v":1}
```

- `id` repite el de la petición, o es `null` si no se pudo leer.
- `kind` es `rejected` o `node_error`, y `code` precisa el motivo (sección 5).
- `result` son bytes en base64url, como `args`.
- `message` sirve solo para los logs y las personas: tiene 200 caracteres como
  máximo, nunca lleva secretos y **ningún código decide según su texto**.

Las respuestas pueden llegar en otro orden que las peticiones: el cliente las
empareja por `id` e ignora las que no reconoce, por ejemplo las de una
petición cuyo plazo ya venció.

### 4.1 Qué va dentro de `result` y de `error`

Lo define `source/domain/node_replies.py` (tarea 0.4b). Los bytes de
`result` son JSON canónico:

```json
{"node":"node-2","v":1,"value":"stored"}
```

`node` es quien respondió: el cliente comprueba que es el nodo al que llamó,
para que una dirección mal configurada (dos ids en un mismo puerto) no haga
contar dos veces a un nodo en el quórum. `value` depende del método:

| Método | `value` |
|---|---|
| `ping` | `null` |
| `deposit` | `"stored"` o `"already_present"` |
| `collect` | lista de sobres, cada uno en base64 de su `to_bytes` |
| `acknowledge` | cuántos de los sobres indicados tenía el nodo |
| `publish_record` | `true` |
| `resolve_record` | `null`, o el registro en base64 de su `to_bytes` |
| `list_nodes` | la lista de nodos, con la misma forma que `config/cluster.json` |

- La lectura es estricta: lo leído tiene que volver a escribirse en los
  mismos bytes. Un byte alterado se rechaza, o se lee exactamente como llegó
  (otro valor válido); nunca se acepta una forma «parecida».
- `result` no puede pasar de 3/4 de la trama, porque viaja en base64. Si los
  sobres pendientes no caben, el nodo envía solo los más antiguos que caben
  (`fit_envelopes`); el resto llega en la siguiente recogida.
- Un `result` que no se puede leer cuenta como «sin respuesta»
  (`error="invalid answer: …"`, `refused=False`): ni suma al quórum ni prueba
  que el nodo esté sano.

### 4.2 Qué va dentro de `args` (catálogo de métodos del nodo)

Lo aplica `source/adapters/system/net/node_server.py` (tarea 1B.4).

| Método | `args` |
|---|---|
| `ping` | vacío |
| `deposit` | el sobre, `Envelope.to_bytes()` |
| `collect` | la petición COLLECT firmada, `MailboxRequest.to_bytes()` |
| `acknowledge` | la petición ACKNOWLEDGE firmada, `MailboxRequest.to_bytes()` |
| `publish_record` | el registro, `directory.to_bytes(registro)` |
| `resolve_record` | el id del usuario, como texto ASCII |
| `list_nodes` | vacío |

- Los `args` se leen en el servidor **antes** de llegar al nodo, con la
  misma lectura estricta de siempre. Si no se pueden leer, la respuesta es
  `rejected`/`malformed`. Si se leen pero las reglas del nodo no los aceptan
  (firma, nonce repetido, registro viejo), es `rejected`/`denied` con el
  motivo.
- `list_nodes` responde la lista estática de la configuración (D3), no qué
  nodos están vivos: eso lo observa cada cliente (D9).

### 4.3 Puerto de control del dispositivo

El cliente de un dispositivo (`ClientHost`) y sus interfaces (CLI, web,
experimentos) son procesos distintos. Las interfaces llaman al cliente por
este mismo RPC, a través del **puerto de control**:

- `control_server.py` atiende;
- `tcp_remote_client.py` llama (`TcpRemoteClient`, que cumple la `ClientApi`);
- `control_protocol.py` define el formato, y lo usan los dos lados.

Es la tarea 1A.2. El puerto solo escucha en `127.0.0.1`, porque las
interfaces corren en la misma máquina (o el mismo contenedor) y nadie más debe
poder usar la cuenta.

**Métodos.** Hay uno por cada método de la `ClientApi`, con el mismo nombre:

| Método | `args` | `value` |
|---|---|---|
| `is_registered`, `logged_in` | vacío | `true` o `false` |
| `register` | `alias`, `password` | el perfil |
| `login` | `password` | el perfil |
| `logout` | vacío | `null` |
| `profile` | vacío | el perfil |
| `add_contact` | `link` | `outcome` y la vista del contacto |
| `contacts` | `state` (o `null`, para todos) | lista de vistas de contacto |
| `pending_requests` | vacío | lista de vistas de contacto |
| `accept` | `user` | la vista del contacto |
| `reject` | `user` | `null` |
| `remove_contact` | `user` | `true` o `false` |
| `send` | `to`, `body` | el mensaje saliente, con su sobre en base64 |
| `retry` | `message` | el mismo mensaje saliente, otra vez en cola si había caducado |
| `history` | `contact`, `limit` | lista de entradas de la conversación |
| `tick` | vacío | `null` |
| `wait_for_change` | `after`, `wait_ms` | el número de versión |

- **`args`:** JSON canónico con exactamente esas claves, o vacío si el
  método no lleva argumentos.
- **`result`:** `{"v":1,"value":...}`. No lleva `node`: hay un solo
  dispositivo, en una dirección local conocida, así que no hay quórum que
  proteger.

**Errores del cliente dentro de `result`.** Si el cliente responde con un
error propio (contraseña incorrecta, contacto desconocido…), el `result` es:

```json
{"error":{"message":"wrong password","name":"wrong_password"},"v":1}
```

y el RPC responde `ok: true`. Los nombres posibles son: `wrong_password`,
`weak_password`, `already_registered`, `not_registered`, `invalid_link`,
`no_pending_request`, `unknown_contact`, `contact_not_active`,
`unknown_message`, `not_logged_in`, `store` e `invalid`. Quien llama lanza esa clase de
excepción con el mismo texto, y la interfaz reacciona igual que con un
cliente en su propio proceso. Una subclase llega como la clase de la lista
a la que pertenece: un `CorruptedStoreError` llega como `StoreError`.

En los nodos, en cambio, un rechazo es `rejected`/`denied` (sección 5). La
diferencia es deliberada:

- **En los nodos**, `denied` existe para el quórum: el nodo está vivo, pero
  esa respuesta no cuenta para W ni para R. Al quórum no le importa *por
  qué* dijo que no.
- **En el control** no hay quórum ni membresía, y la interfaz sí necesita
  saber *qué* error fue: cada uno muestra un aviso distinto. Un error RPC
  solo podría decirlo en `message`, que ningún código puede leer
  (sección 4). El único lugar con un formato definido y legible es
  `result`.

Los errores RPC quedan para las llamadas que no se pudieron atender:
`malformed` (argumentos ilegibles), `unknown_method` e `internal` (una
excepción inesperada, sin detalles). Un error de almacenamiento del cliente
sí viaja con su texto (`store`), a diferencia de un nodo, porque quien
pregunta es el mismo usuario en la misma máquina.

**Qué ve quien llama:**

| Lo que llega | En `TcpRemoteClient` |
|---|---|
| `result` con `value` | El valor |
| `result` con `error` | La misma excepción del cliente |
| Un error RPC | `ControlError` |
| Nada (`unreachable`, `timeout`) o un `result` ilegible | `ClientUnavailableError`: el dispositivo no está disponible |

**Tamaños.** Los `args` y el `result` caben en 3/4 de la trama, como en la
sección 4.1:

- **Argumentos demasiado grandes:** quien llama no los envía. Lanza el
  error que el cliente daría para ese valor: `WrongPasswordError` para la
  contraseña de `login`, `WeakPasswordError` para la de `register`,
  `InvalidLinkError` para el enlace y `ValueError` para el alias o el
  mensaje. Todos los límites reales (mensaje de 16 KiB, enlace de 2048
  caracteres…) quedan muy por debajo, así que esto solo ocurre con texto
  pegado por error.
- **Un `history` que no cabe:** envía las entradas **más recientes** que
  caben (`fit_history`), igual que `collect` con `fit_envelopes`. Con
  mensajes normales caben unas 3600 entradas. Las anteriores siguen
  guardadas en el dispositivo. Para poder leerlas haría falta paginar
  (`history` desde un punto dado) en todas las capas; queda como mejora.

**La espera de `wait_for_change`.** El servidor cierra una conexión tras
30 s sin peticiones, contados desde la última petición, aunque haya una
llamada en curso. Quien llama la reutiliza durante 20 s, contados desde la
respuesta. Una llamada que dure menos de la diferencia (10 s) nunca se
encuentra con ese cierre, y esos 10 s se reparten a partes iguales:

- **`wait_ms`, de 0 a 5000:** lo que el dispositivo espera un cambio antes
  de contestar (`MAX_WAIT_MS`).
- **5 s más de margen:** lo que quien llama da a la respuesta para llegar
  (`ANSWER_MARGIN_MS`). Sin margen, una espera que termina sin cambios se
  daría siempre por perdida justo antes de que llegue su respuesta.

Una espera más larga se hace con varias llamadas seguidas
(`TcpRemoteClient`), y termina en el primer cambio o cuando pasa todo el
tiempo pedido.

**Lectura estricta.** Es la misma que en la sección 4.1: claves exactas,
base64 canónico, identificadores válidos, y lo leído tiene que volver a
escribirse en los mismos bytes.

### 4.4 Vía directa entre dispositivos

Cuando el receptor está conectado, el emisor le entrega el sobre
directamente, sin pasar por los nodos (`tcp_peer_transport.py`, tarea 1A.3).
El dispositivo receptor escucha en la dirección que publica en su presencia
firmada, y atiende un único método:

| Método | `args` | `result` |
|---|---|---|
| `deliver` | el sobre (`Envelope.to_bytes`) | el acuse firmado por el receptor (`DirectAck.to_bytes`) |

- **El receptor** lee el sobre de forma estricta; si no es un sobre válido,
  responde `rejected`/`malformed` y el cliente no llega a verlo. Si el
  cliente lo guarda, firma con su clave el acuse de ese mensaje, y ese acuse
  es el `result`. Si no lo guarda, responde `rejected`/`denied`.
- **El emisor** espera como mucho 1,5 s (`direct_timeout_ms`). Solo marca el
  mensaje como entregado si el acuse es del receptor y de ese mensaje
  (`check_direct_ack`). Cualquier otra cosa (sin respuesta, un error, bytes
  que no son un acuse, un acuse de otra persona o de otro mensaje) hace que
  el mensaje vaya a los buzones.

**Por qué un acuse firmado.** Cualquiera puede escuchar en la dirección
publicada: otro proceso que ocupó el puerto, o alguien malicioso. Si el
emisor creyera un "guardado" falso, marcaría el mensaje como entregado y
nunca lo dejaría en los buzones, así que se perdería. Solo el receptor puede
firmar con su clave.

**Quién firma y quién comprueba.** El transporte solo lleva bytes: el sobre
en un sentido y el acuse en el otro. Firmar el acuse (`ClientApp`) y
comprobarlo (`DeliveryService`) se hace en la aplicación, que es la que
tiene las claves, igual que con el sobre, la presencia y las peticiones al
buzón. Ningún adaptador maneja claves.

Un envío que agotó el plazo no se cancela: el sobre puede guardarse después.
No hace daño, porque el mismo sobre va también por los buzones y el receptor
descarta los duplicados por su id.

## 5. Los cuatro tipos de error

Dos llegan en una respuesta del nodo y dos los detecta el
cliente porque no hay respuesta. Todos se traducen a un `NodeReply` (en
`source/domain/records.py`), y su `error` empieza por el tipo, por ejemplo
`"rejected:denied"`.

| Tipo | Quién lo detecta | Cuándo | `NodeReply` |
|---|---|---|---|
| `rejected` (rechazado) | Respuesta del nodo | El nodo dice que no. `code`: `malformed` (trama, JSON, campos o `args` no válidos), `unknown_method` o `denied` (las reglas del método lo rechazan: firma inválida, registro viejo, nonce repetido…). | `ok=False, refused=True` |
| `node_error` (error del nodo) | Respuesta del nodo | El nodo no pudo atenderla. `code`: `busy` (demasiadas conexiones, en cuyo caso se responde con `id: null` y se cierra, o la cola de trabajo llena) o `internal` (una excepción inesperada; se registra en el log sin dar detalles). | `ok=False, refused=True` |
| `unreachable` (nodo caído) | Cliente | La conexión se rechaza o se corta antes de la respuesta. | `ok=False, refused=False` |
| `timeout` (plazo agotado) | Cliente | Vence el plazo sin respuesta. | `ok=False, refused=False` |

- **Quórum:** solo cuenta `ok=True`. Ninguno de los cuatro errores suma
  para W=3 o R=3.
- **Membresía:** un fallo es solo `unreachable` o `timeout`. `rejected`
  y `node_error` son respuestas y prueban que el nodo está vivo: «un rechazo
  es una respuesta, no un fallo». Por eso los dos usan `refused=True`, que es
  lo que hoy ya hace `answered` en el quórum.

## 6. Sin reintentos y sin esperas inútiles

- La capa RPC **nunca repite** una llamada. Si hay que repetir, lo
  decide la capa de arriba: la cola duradera del dispositivo, con espera
  exponencial y límite.
- Un `timeout` no significa que la operación no se hiciera. Lo que hace
  seguro repetir es que el depósito es **idempotente por identificador del
  sobre** y la presencia lleva una versión creciente.
- Cada petición al buzón lleva un **nonce nuevo**, así que un reintento es
  una petición nueva, no la misma repetida: el nodo rechaza como repetido
  (`rejected`/`denied`) un nonce que ya vio.
- **Confirmación sin esperar** (`acknowledge`): se envía a todos los nodos y
  se vuelve sin leer ninguna respuesta. Un nodo caído no retiene al
  cliente; si no la recibió, devuelve esos sobres en la siguiente recogida,
  el receptor los descarta por id y confirma otra vez.
- **Sobrecarga**: un servidor nunca deja esperando en una cola sin
  fin. Tiene dos límites y, al pasar cualquiera de ellos, responde
  `node_error`/`busy` al momento y sigue atendiendo a los demás:
  - **Conexiones abiertas a la vez** (`max_connections`, 128 por defecto):
    a la siguiente se le responde `busy` con `id: null` y se cierra, sin leer
    ninguna de sus peticiones. El cliente termina con `busy` todas las
    llamadas de esa conexión, incluso la que aún no había podido enviarse:
    un nodo ocupado nunca debe parecer caído.
  - **Peticiones esperando un hilo** (`max_queued`, 256 por defecto): a la
    siguiente se le responde `busy` con su propio `id`, y la conexión sigue.

  `busy` es una respuesta: el nodo está vivo para la membresía, pero no
  suma para el quórum. Volver a intentarlo lo decide la capa de arriba,
  como cualquier reintento.
- **Varias llamadas en paralelo**: salen a la vez con un plazo total.
  Cada una envía como `deadline_ms` lo que **queda** de ese plazo, y se
  responde en cuanto hay las respuestas válidas necesarias (`required`:
  W para escribir, R para leer). Las que siguen
  pendientes no se cancelan, porque cancelar no deshace; si llegan, se
  ignoran.

## 7. Decisiones que hay que aprobar

1. 1 MiB de trama máxima, 5 s para completar una trama y 30 s de inactividad.
2. Una trama demasiado grande es `rejected`/`malformed` y no
   `node_error`/`busy`: es un error de quien la envía, no una sobrecarga del
   nodo.
3. `node_error` cuenta como respuesta para la membresía (el nodo está vivo),
   pero no para el quórum.
4. Las respuestas se emparejan por `id`, así que un servidor puede atender
   varias peticiones de una misma conexión en paralelo.
5. Límites de sobrecarga por servidor: 128 conexiones abiertas y 256
   peticiones esperando un hilo. Al pasarlos se responde `busy` en vez de
   encolar (D16).
