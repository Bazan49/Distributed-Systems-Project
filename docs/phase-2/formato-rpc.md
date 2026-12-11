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
- Una conexión puede llevar varias peticiones seguidas. Se cierra si pasa
  30 s sin tráfico.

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
| `method` | texto | Cumple `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`, con 64 caracteres como máximo. El catálogo de métodos del nodo está en la sección 4.2. |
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
