Empiezo implementando la logica de separacion de frutas por agregators, implemento un hash para cada fruta usando el algritmo md5 (Es muy barato de procesar). Con eso decido a que agregator enviar cada fruta. El hash deberia ser igual para cualquier instancia de sum, PARA TESTEAR


Borrador: Porque conviene segmetnar por frutas y no por clientes, en caso de tener muchos clientes es irrelevante, en caos de tener pocos clientes, y segmentar por ellos, el uso del sistema seria reducido a 1 nodo de suma y 1 de agregator y dejaa alos demas sin aprovechar, en cambio si segmentamos por frutas, el uso del sistema se distrbuye mejor para un unico cliente y los casos botrdes se darian por poca variedad de frutras, hay que pensar tambien que si s se tiene mas agregadores que tipos de frutas no se pdoria distribuir la carfga correctamente... mmm


Modifico el Message Handler para segmentar los mensajes por clientes, uso uuid para hacer las ids, ya que deberia tener acceso al gateway para hacerlo dem anera incremental, en este caso cumple perfectamente.


Surge un problema con el EOF, El cliente envia 1 y ese envio es round robin, tanto para los datos como para el EOF, el problema es q eu todos los usm tiene que saber que el clietne llego al EOF, ademasd e eso hay probelams si esq ue queiro broadcastear el EOF desde el sum, porque si uso un exhange de control es posbile que todavia queden pedidos en la cola ,me lbradcast deberia ser en la misma cola del sumno.

Aprovecho la varible de entorno de Sum Exchange para hacer una cola de meNSAJES DE CONTROL, para que cuando llega un EOF se replique a todos los sums, estos cuando reciban el EOF tomaran todos los datos del cliente y lo enviaran a su agregator correspondiente. 

Todavia no se me ocurre como salvar la race condition del todo. Pero la veo altamemnte improbable por ahora, y l oarreglare al final, use otro hilo que hace de control escuchando el channel, el hilo proincipa ly secundario se habolan mediante los exhchange, n ose como voy a hacer el join o Sigterm todavia, lo dejo para despues.