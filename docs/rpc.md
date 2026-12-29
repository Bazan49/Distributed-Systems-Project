# RPC (versión 1)

Los procesos del sistema se comunican mediante un RPC propio sobre TCP. Cada
llamada consiste en una petición y una respuesta, y cada una viaja en una
trama. El mismo formato sirve a los tres canales del sistema; solo cambian
el servidor y sus métodos:

| Canal | Quién llama | Quién atiende | Métodos |
|---|---|---|---|
| Nodos de servicio | La aplicación del cliente | El servidor de cada nodo | Sección 4.2 |
| Control | La interfaz (terminal o web) | El servidor de control de la aplicación del cliente, solo en `127.0.0.1` | Sección 4.3 |
| Vía directa | La aplicación del cliente emisora | La vía directa del dispositivo receptor | Sección 4.4 |

Las secciones 1 y 2 describen cómo viajan los bytes; la 3 y la 4, la
petición y la respuesta; la 5, los tipos de error, y la 6, los reintentos y
el control de la sobrecarga.

## 1. Trama

```
+----------------------+------------------------------+
| longitud: 4 bytes    | contenido: `longitud` bytes  |
| sin signo, big-endian| un objeto JSON canónico      |
+----------------------+------------------------------+
```

- **Tamaño máximo:** 1 MiB, muy superior al de un sobre de tamaño máximo
  (128 KiB). Cuando los sobres de una recogida exceden ese límite, el nodo
  envía solo una parte (sección 4.1).
- **Longitud no válida:** una trama de longitud cero o superior al máximo se
  rechaza sin leer su contenido. El receptor responde `rejected`/`malformed`
  y cierra la conexión.
- **Integridad:** una trama se procesa completa o no se procesa. Si la
  conexión se interrumpe antes de recibirla entera, la trama se descarta.
- **Plazo de lectura:** recibida la cabecera, el contenido debe llegar en un
  máximo de 5 s, de modo que un emisor lento no retiene un hilo del servidor.
- **Tamaño de una petición:** una petición que excede el tamaño máximo de la
  trama no se envía. Se trata como un error de quien llama, al igual que un
  nombre de método no válido.

**Conexiones.** Una conexión transporta varias peticiones, sucesivas o
simultáneas. El servidor la cierra cuando queda inactiva: sin ninguna llamada
en curso y sin peticiones ni respuestas durante 30 s. Una llamada que dura más
mantiene abierta su conexión hasta que responde. Quien llama deja de
reutilizar una conexión sin llamadas pendientes a los 20 s de su última
actividad y abre otra. Ambos plazos se cuentan desde los mismos momentos, de
modo que el margen de 10 s impide que una petición nueva salga por una
conexión que el servidor está cerrando.

## 2. Codificación

- **Al enviar,** el contenido se escribe en JSON canónico: claves ordenadas,
  sin espacios y solo caracteres ASCII. Los mismos datos producen así los
  mismos bytes en cualquier máquina.
- **Al recibir,** la lectura es estricta. Se exige:
  - UTF-8 válido y un objeto en la raíz, sin claves repetidas;
  - exactamente los campos definidos en las secciones 3 y 4;
  - enteros en sentido estricto: un valor booleano no se admite como número;
  - bytes en base64url sin relleno, en su forma canónica.
- **Reescritura exacta:** lo leído debe volver a escribirse en los mismos
  bytes. Un byte alterado produce un rechazo o, a lo sumo, otro valor válido
  leído tal como llegó; nunca se acepta una forma aproximada.
- **Sin objetos de Python:** nunca viajan objetos serializados (por ejemplo,
  con `pickle`).

## 3. Petición

```json
{"args":"","deadline_ms":2000,"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","method":"ping","v":1}
```

| Campo | Tipo | Regla |
|---|---|---|
| `v` | entero | Versión del formato; siempre `1`. Otra versión se rechaza como `rejected`/`malformed`. |
| `id` | texto | Generado por quien llama: 16 bytes aleatorios en base64url (22 caracteres). Su aleatoriedad evita en la práctica que se repita entre las peticiones abiertas de una conexión. |
| `method` | texto | Letras minúsculas, dígitos y guiones bajos, en partes separadas por puntos; 64 caracteres como máximo. |
| `args` | texto | Los argumentos, como bytes en base64url. Su contenido lo define cada método. |
| `deadline_ms` | entero | Tiempo restante de la llamada, en milisegundos, de 1 a 60 000. |

El plazo es un tiempo relativo y no una hora, por lo que no depende de que
los relojes de las máquinas coincidan. El servidor calcula su propio límite a
partir del momento de llegada. Si el plazo ha vencido cuando un hilo de trabajo
toma la petición, el servidor no la ejecuta ni responde, puesto que quien llamó
ya no espera la respuesta.

## 4. Respuesta

Éxito (la respuesta al `ping` anterior):

```json
{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":true,"result":"eyJub2RlIjoibm9kZS0yIiwidiI6MSwidmFsdWUiOm51bGx9","v":1}
```

Error (un registro de presencia más antiguo que el guardado):

```json
{"error":{"code":"denied","kind":"rejected","message":"rejected_stale"},"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":false,"v":1}
```

- `id` repite el de la petición, o es `null` si la petición no pudo leerse.
- `kind` es `rejected` o `node_error`, y `code` precisa el motivo
  (sección 5).
- `result` son bytes en base64url, como `args`.
- `message` está destinado únicamente a los registros y a las personas: tiene
  200 caracteres como máximo, nunca contiene secretos y ninguna parte del
  sistema toma decisiones a partir de su texto.

Las respuestas pueden llegar en un orden distinto al de las peticiones. Quien
llama las empareja por `id` e ignora las que no reconoce, como la de una
petición cuyo plazo ya venció.

### 4.1 Contenido de `result` en los nodos

Los bytes de `result` son, a su vez, JSON canónico. El `result` del ejemplo
de la sección 4 contiene:

```json
{"node":"node-2","v":1,"value":null}
```

`node` identifica al nodo que respondió. Quien llama comprueba que coincide
con el nodo al que llamó, para que una dirección mal configurada (dos nodos en
un mismo puerto) no haga contar dos veces a un nodo en el quórum. `value`
depende del método:

| Método | `value` |
|---|---|
| `ping` | `null` |
| `deposit` | `"stored"` o `"already_present"`: un depósito repetido también es un éxito |
| `collect` | la lista de sobres pendientes, cada uno en base64 |
| `acknowledge` | cuántos de los sobres indicados tenía el nodo |
| `publish_record` | `true` |
| `resolve_record` | `null`, o el registro de presencia en base64 |
| `list_nodes` | la versión de la lista, los nodos con sus direcciones y las semillas, con la misma forma que en `config/cluster.json` |

- **Tamaño:** como viaja en base64, `result` está limitado a las tres cuartas
  partes de la trama. Si los sobres pendientes exceden ese límite, el nodo
  envía los más antiguos hasta alcanzarlo, y el resto se entrega en la
  recogida siguiente.
- **Respuesta ilegible:** un `result` que no puede leerse se trata como si no
  hubiera llegado respuesta. No suma al quórum ni prueba que el nodo funcione.

### 4.2 Métodos del nodo

| Método | `args` |
|---|---|
| `ping` | vacío |
| `deposit` | el sobre |
| `collect` | la petición de recogida, firmada por el titular del buzón |
| `acknowledge` | la petición de confirmación, firmada por el titular del buzón |
| `publish_record` | el registro de presencia, firmado por su titular |
| `resolve_record` | el identificador del usuario, como texto ASCII |
| `list_nodes` | vacío |

- El servidor lee los `args` antes de entregarlos al nodo, con la misma
  lectura estricta. Si no pueden leerse, responde `rejected`/`malformed`. Si
  se leen pero las reglas del nodo no los aceptan (firma inválida, *nonce*
  repetido, registro más antiguo que el guardado), responde
  `rejected`/`denied` con el motivo.
- `list_nodes` devuelve la lista estática de la configuración, no los nodos
  que están vivos: el estado de cada nodo lo determina cada dispositivo de
  forma independiente.

### 4.3 Puerto de control

La aplicación del cliente y sus interfaces (la terminal y la web) son
procesos distintos. Las interfaces llaman a la aplicación
mediante este mismo RPC, a través del puerto de control. El puerto solo
escucha en `127.0.0.1`: las interfaces se ejecutan en el mismo equipo (o en el
mismo contenedor) y nadie más debe poder operar la cuenta.

**Métodos.** Hay uno por cada operación que la aplicación ofrece a las
interfaces:

| Método | `args` | `value` |
|---|---|---|
| `is_registered`, `logged_in` | vacío | `true` o `false` |
| `register` | `alias`, `password` | el perfil |
| `login` | `password` | el perfil |
| `logout` | vacío | `null` |
| `profile` | vacío | el perfil |
| `add_contact` | `link` | el resultado y la vista del contacto |
| `contacts` | `state` (o `null`, para todos) | la lista de contactos |
| `pending_requests` | vacío | la lista de solicitudes pendientes |
| `accept` | `user` | la vista del contacto |
| `reject` | `user` | `null` |
| `remove_contact` | `user` | `true` o `false` |
| `send` | `to`, `body` | el mensaje saliente, con su sobre |
| `retry` | `message` | el mismo mensaje, de nuevo en cola si no se había entregado |
| `history` | `contact`, `limit` | las entradas de la conversación |
| `tick` | vacío | `null` |
| `wait_for_change` | `after`, `wait_ms` | el número de versión de los datos |

- **`args`:** JSON canónico con exactamente esas claves, o vacío si el método
  no lleva argumentos.
- **`result`:** `{"v":1,"value":...}`. No incluye el campo `node`: hay un
  único dispositivo, en una dirección local conocida, y no existe quórum que
  proteger.

**Errores de la aplicación.** Cuando la aplicación rechaza una operación
(contraseña incorrecta, contacto desconocido…), el RPC responde con éxito y el
error viaja dentro de `result`:

```json
{"error":{"message":"wrong password","name":"wrong_password"},"v":1}
```

Los nombres posibles son `wrong_password`, `weak_password`,
`already_registered`, `not_registered`, `invalid_link`, `no_pending_request`,
`unknown_contact`, `contact_not_active`, `unknown_message`, `not_logged_in`,
`store` e `invalid`. La interfaz recibe el mismo error que obtendría si la
aplicación se ejecutara en su propio proceso, y reacciona del mismo modo.

En los nodos, en cambio, un rechazo es un error RPC `rejected`/`denied`
(sección 5). La diferencia es deliberada:

- **En los nodos,** el rechazo existe para el quórum: indica que el nodo está
  vivo pero que su respuesta no computa. El motivo es irrelevante para el
  quórum.
- **En el control** no hay quórum, y la interfaz necesita saber qué error se
  produjo para mostrar el aviso adecuado. Un error RPC solo podría indicarlo
  en `message`, que ninguna parte del sistema interpreta; `result` es el único
  lugar con un formato definido.

Los errores RPC quedan reservados para las llamadas que no pudieron
atenderse: `malformed` (argumentos ilegibles), `unknown_method` e `internal`
(un fallo inesperado, sin detalles). Un error de almacenamiento sí viaja con
su texto (`store`), porque quien consulta es el propio usuario, desde el mismo
equipo.

**Qué recibe la interfaz:**

| Lo que llega | Resultado en la interfaz |
|---|---|
| `result` con `value` | El valor |
| `result` con `error` | El mismo error de la aplicación |
| Un error RPC | Un error de control |
| Nada (dispositivo inalcanzable o plazo agotado), o un `result` ilegible | El dispositivo no está disponible |

**Tamaños.** Los `args` y el `result` están limitados a las tres cuartas
partes de la trama, como en la sección 4.1:

- **Argumentos demasiado grandes:** no se envían, y quien llama recibe el
  error que la aplicación daría para ese valor (por ejemplo, contraseña
  incorrecta o enlace no válido). Los límites reales (16 KiB por mensaje,
  2048 caracteres por enlace) son muy inferiores, por lo que este caso solo se
  produce con texto pegado por error.
- **Historial demasiado largo:** `history` envía las entradas más recientes
  hasta alcanzar el límite, igual que `collect` con los sobres. Las anteriores
  permanecen en el dispositivo; acceder a ellas requeriría paginar el
  historial, lo que queda como mejora.

**Espera de cambios.** Cada llamada a `wait_for_change` espera un cambio en el
dispositivo durante 5 s como máximo y concede otros 5 s de margen para que
llegue la respuesta. Sin ese margen, una espera que termina sin cambios se
daría por perdida justo antes de recibir su respuesta. Una espera más larga se
compone de varias llamadas sucesivas, y termina con el primer cambio o al
agotarse el tiempo pedido.

### 4.4 Vía directa entre dispositivos

Cuando el receptor está conectado, el emisor le entrega el sobre directamente,
sin pasar por los nodos. El receptor escucha en la dirección que publica en su
presencia firmada y atiende un único método:

| Método | `args` | `result` |
|---|---|---|
| `deliver` | el sobre | el acuse firmado por el receptor |

- **El receptor** lee el sobre de forma estricta; si no es válido, responde
  `rejected`/`malformed` y el sobre no llega a la aplicación. Si la aplicación
  guarda el sobre, firma con su clave el acuse de ese mensaje, que es el
  `result`. Si no lo guarda, responde `rejected`/`denied`.
- **El emisor** espera como máximo 1,5 s. Solo marca el mensaje como entregado
  si el acuse procede del receptor y corresponde a ese mensaje. Cualquier otro
  resultado (sin respuesta, un error, bytes que no son un acuse, o el acuse de
  otro usuario o de otro mensaje) hace que el mensaje se deposite en los
  buzones.

**Por qué un acuse firmado.** Cualquier proceso puede escuchar en la dirección
publicada: otro que haya ocupado el puerto o un proceso malicioso. Si el emisor
creyera una confirmación falsa, marcaría el mensaje como entregado, no lo
depositaría en los buzones y el mensaje se perdería. Solo el receptor puede
firmar con su clave.

**Quién firma y quién comprueba.** La vía directa solo transporta bytes: el
sobre en un sentido y el acuse en el otro. Tanto la firma como la comprobación
del acuse las realiza la aplicación del cliente, que es quien tiene las
claves, igual que con el sobre, la presencia y las peticiones al buzón.

Un envío cuyo plazo ha vencido no se cancela, por lo que el receptor puede
guardar el sobre más tarde. Esto no tiene consecuencias: el mismo sobre se
deposita también en los buzones, y el receptor descarta los duplicados por su
identificador.

## 5. Tipos de error

Hay cuatro tipos de error. Dos llegan en una respuesta del nodo; los otros dos
los detecta quien llama, porque no hay respuesta.

| Tipo | Detectado por | Cuándo | ¿Cuenta para el quórum? | ¿Prueba que el nodo está vivo? |
|---|---|---|---|---|
| `rejected` (rechazado) | Respuesta del nodo | El nodo rechaza la petición. `code`: `malformed` (trama, campos o `args` no válidos), `unknown_method` o `denied` (las reglas del método no la aceptan: firma inválida, registro antiguo, *nonce* repetido…). | No | Sí |
| `node_error` (error del nodo) | Respuesta del nodo | El nodo no pudo atenderla. `code`: `busy` (sobrecarga, sección 6) o `internal` (un fallo inesperado, que se registra sin detalles en la respuesta). | No | Sí |
| `unreachable` (inalcanzable) | Quien llama | La conexión se rechaza o se corta antes de la respuesta. | No | No |
| `timeout` (plazo agotado) | Quien llama | Vence el plazo sin respuesta. | No | No |

- **Quórum:** solo computa una respuesta correcta. Ninguno de los cuatro
  errores cuenta para las tres respuestas que exigen la escritura (W = 3) y la
  lectura (R = 3).
- **Detección de fallos:** cuentan como fallo del nodo `unreachable`,
  `timeout` y una respuesta ilegible o procedente de otro nodo (sección 4.1).
  Un rechazo o un error del nodo son respuestas y demuestran que el nodo está
  vivo.

## 6. Reintentos y sobrecarga

**Reintentos.**

- La capa RPC nunca repite una llamada. La decisión de repetirla corresponde
  a la capa superior: la cola duradera del dispositivo, con espera exponencial
  y un límite de intentos.
- Un `timeout` no significa que la operación no se realizara. Repetirla es
  seguro porque el depósito es idempotente por identificador del sobre, y la
  presencia lleva una versión creciente.
- Cada petición al buzón lleva un *nonce* nuevo, de modo que un reintento es
  una petición distinta y no la misma repetida. El nodo rechaza como repetido
  (`rejected`/`denied`) un *nonce* que ya ha visto.
- La confirmación (`acknowledge`) se envía a todos los nodos sin esperar sus
  respuestas, de modo que un nodo caído no demora al dispositivo. Si un nodo no
  la recibió, devuelve esos sobres en la recogida siguiente; el receptor los
  descarta por su identificador y confirma de nuevo.

**Varias llamadas en paralelo.** Las llamadas de una operación a varios nodos
salen a la vez, con un plazo total. Cada una indica en `deadline_ms` el tiempo
restante de ese plazo, y la operación concluye en cuanto reúne las respuestas
válidas necesarias: tres para escribir y tres para leer. Las llamadas que
siguen pendientes no se cancelan, porque la cancelación no desharía lo ya
ejecutado; si sus respuestas llegan, se ignoran.

**Sobrecarga.** Un servidor nunca deja peticiones esperando en una cola sin
límite. Tiene dos límites y, al superar cualquiera de ellos, responde
`node_error`/`busy` de inmediato y sigue atendiendo al resto:

- **Conexiones abiertas a la vez** (128): a la siguiente se le responde
  `busy`, con `id` nulo, y se cierra sin leer sus peticiones. Quien llama da
  por terminadas con `busy` todas las llamadas de esa conexión, incluida la
  que aún no había podido enviar: un nodo ocupado nunca debe parecer caído.
- **Peticiones esperando un hilo** (256): a la siguiente se le responde
  `busy` con su propio `id`, y la conexión continúa.

`busy` es una respuesta: el nodo está vivo para la detección de fallos, pero
no computa para el quórum. La decisión de reintentar corresponde a la capa
superior, como en cualquier otro caso.

## Ubicación en el código

| Parte | Archivo |
|---|---|
| Trama | `source/adapters/system/net/framing.py` |
| Petición, respuesta, servidor y cliente RPC | `source/adapters/system/net/rpc.py` |
| Contenido de las respuestas de los nodos y tamaño de la trama | `source/domain/node_replies.py` |
| Métodos del nodo | `source/adapters/system/net/node_server.py` |
| Llamadas a los nodos desde el dispositivo | `source/adapters/system/net/tcp_gateway.py` |
| Puerto de control | `source/adapters/system/net/control_protocol.py`, `control_server.py` y `tcp_remote_client.py` |
| Vía directa | `source/adapters/system/net/tcp_peer_transport.py` |
