# Informe de Arquitectura y Decisiones de Diseño

## 1. Soporte para Múltiples Clientes
El primer desafío fue aislar el estado de múltiples clientes que envían datos en simultáneo. Para lograr esto, decidí estampar un identificador único por cliente desde el punto de entrada.
Aprovechando que la especificación permite modificar el `message_handler` del Gateway, inyecté la generación de un `uuid` único por cada conexión TCP entrante (Al no poder modificar le Gateway, era imposible generar un id centralizado, por ejemplo de tipo incremental). Este `client_id` viaja adjunto a cada mensaje de datos y EOF, lo que me permitió que cada nodo de la topología (`Sum`, `Aggregator`, `Join`) mantenga diccionarios separados (`state_by_client`).

## 2. Segmentación de Carga: ¿Por qué por Fruta y no por Cliente?
El sistema utiliza el nodo `Sum` como Dispatcher hacia el nodo `Aggregator`. Durante el diseño, evalué si agrupar los datos por Cliente o por Fruta:
- Si segmentaba por cliente y había un solo cliente conectado (o pocos), el uso del sistema se reduciría a 1 nodo `Sum` y 1 `Aggregator`, dejando al resto del clúster completamente ocioso.
- Al segmentar por fruta, el esfuerzo de calcular los subtotales se paraleliza y se aprovechan todos los nodos de la red, independientemente de la cantidad de clientes activos.

**Optimización de Hashing Compuesto (`fruit:client_id`):**
A pesar de segmentar por fruta, noté un posible cuello de botella: si una fruta en particular es extremadamente popular, un solo `Aggregator` sufriría un pico de carga. Para perfeccionar este ruteo, modifique la funcion de hash ( Que usa MD5 por su bajo costo computacional). Antes el hasheo se hacia solo con el tipo de fruta, ahora tiene en cuenta tambien el id del cliente: `md5(f"{fruit}:{client_id}") % AGGREGATION_AMOUNT`.
Al incluir el `client_id` en la semilla del hash, aseguro que las frutas idénticas de un cliente vayan siempre al mismo Aggregator (garantizando el determinismo), pero que la carga global se distribuya equitativamente a lo largo del clúster.

## 3. El Desafío de la Sincronización  EOF
El problema arquitectónico más complejo radicó en la propagación del cierre de conexión (EOF). El cliente envía un único EOF, y el Gateway lo despacha a la cola Round-Robin (`INPUT_QUEUE`). Como hay múltiples nodos `Sum`, solo uno de ellos lee el EOF, pero el sistema requiere que *todos* los nodos hagan el flush de sus buffers en memoria.

Aprovechando la variable de entorno `SUM_CONTROL_EXCHANGE`, implemente otro exchange de control. El nodo que recibe el EOF original se encarga de reenviarlo a todos los demás mediante un broadcast.

El problema de este enfoque es que el canal de datos y el canal de control son distintos y propensos a *race conditions*. Si, por ejemplo, el EOF llega a un nodo `Sum`, este hace el broadcast, y a otro nodo `Sum` (que todavía tenía datos encolados en la red) le llega ese EOF de control antes de terminar de leer sus datos, se produciría un flush prematuro y se perderían frutas. 

Por este motivo, introduje un delay de 1 segundo en el procesamiento del EOF para darle tiempo a la red de entregar todos los mensajes de datos pendientes. Soy consciente de que es una solución pobre y poco robusta. El problema se podría solucionar de raíz si la especificación permitiera modificar el Gateway para que este se encargue de realizar el broadcast del EOF directamente a las colas de datos de cada nodo `Sum`.

## 4. Barreras en Aggregator y Join
Dado que repliqué la cantidad de nodos `Sum`, el `Aggregator` ya no puede cerrar con el primer EOF que recibe. Lo transformé en una barrera de sincronización:
- El `Aggregator` cuenta los EOF recibidos agrupados por `client_id`. Recién cuando el contador alcanza `SUM_AMOUNT`, tiene la certeza de que no llegarán más frutas de ese cliente, calcula su Top Local, lo envía al `Join`, y emite su propio EOF.
- El `Join`, a su vez, funciona como la barrera final. Espera recibir `AGGREGATION_AMOUNT` EOFs. Una vez alcanzado el umbral, fusiona todos los Tops Locales del cliente, los ordena, corta el Top Global final y se lo despacha de vuelta al Gateway. Al ser nodos *single-threaded*, esta lógica es naturalmente segura (Thread-Safe).

## 5. Cierre Ordenado de Contenedores (Graceful Shutdown)
Implementé un listener de la señal `SIGTERM` en todos los nodos. Al recibir la orden de apagado:
1. El nodo invoca inmediatamente `stop_consuming()` en el hilo principal y secundario.
2. Utilizo primitivas de sincronización (`threading.Event()` y `.join()`) para interrumpir limpiamente cualquier espera activa y asegurar que los hilos terminen su procesamiento en curso.
3. El programa principal ejecuta un bloque `finally` con un método metódico de `.close()`, cerrando todos los descriptores de red con RabbitMQ (`input_queue`, `exchanges`, etc.).

De esta manera, el clúster se apaga vaciando los buffers de memoria ordenadamente, sin dejar sockets rotos ni procesos zombies.