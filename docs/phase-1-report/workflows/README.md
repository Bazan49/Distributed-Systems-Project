# Flujos del sistema sobre Ray

Diagramas de secuencia de las operaciones principales, de punta a punta. Cada
uno muestra los **componentes lógicos de la aplicación** (casos de uso,
puertos y adaptadores) y los **componentes del runtime de Ray** de los que
dependen: el registro de actores con nombre (GCS), las llamadas remotas con
sus resultados futuros (`ObjectRef`, `ray.wait`), los actores y su reinicio.

| # | Flujo | Qué responde |
|---|---|---|
| 1 | [Descubrimiento de nodos](01_descubrimiento_nodos.md) | Cómo un cliente nuevo encuentra el clúster |
| 2 | [Caída y reinicio de un nodo](02_caida_reinicio_nodo.md) | Qué hace Ray cuando un nodo muere y cómo vuelve con sus datos |
| 3 | [Publicar presencia](03_publicar_presencia.md) | Cómo un usuario anuncia que está conectado (quórum de escritura) |
| 4 | [Resolver un contacto](04_resolver_contacto.md) | Cómo se sabe si un contacto está conectado y cuál es su clave |
| 5 | [Envío directo](05_envio_directo.md) | Cómo llega un mensaje a un receptor conectado |
| 6 | [Envío diferido](06_envio_diferido.md) | Cómo se deja un mensaje en los buzones de quien no está |
| 7 | [Recogida autenticada](07_recogida_autenticada.md) | Cómo el receptor recoge y borra sus mensajes, y solo él |
| 8 | [Acuse de recibo](08_acuse_recibo.md) | Cómo se entera el emisor de que un mensaje diferido llegó |

| Color | Qué agrupa |
|---|---|
| 🟦 Azul | **Proceso de un cliente**: el actor del dispositivo (`ClientHost`) con `ClientApp`, sus casos de uso, puertos y adaptadores |
| 🟧 Naranja | **Runtime de Ray**: GCS (registro de nombres y ciclo de vida), `ObjectRef` y `ray.wait`, y el buzón de entrada (`Inbox`) |
| 🟩 Verde | **Nodos de servicio**: los actores `service-node-<id>` con `MailboxService`, `DirectoryService` y SQLite |
| 🟪 Nota morada | Explicación de un paso |

Valores por defecto que aparecen en los flujos:

| Parámetro | Valor | Dónde |
|---|---|---|
| Réplicas por usuario / quórum de escritura | 3 / 2 | `domain/placement.py`, `domain/quorum.py` |
| Plazo total de una llamada a los nodos | 2 s | `QuorumPolicy.timeout_ms` |
| Plazo de la vía directa | 1,5 s | `DeliveryPolicy.direct_timeout_ms` |
| Duración de la presencia / renovación | 30 s / cuando quedan 20 s | `client_directory.py` |
| Bucle del dispositivo | cada 500 ms | `DEFAULT_TICK_INTERVAL_MS` en `ray_client.py` |
| Recogida | al conectarse y cada 10 s, hasta 100 sobres | `ClientPolicy` |
| Caducidad de un sobre en los buzones | 14 días | `MailboxPolicy.ttl_ms` |
