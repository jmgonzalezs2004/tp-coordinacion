Empiezo implementando la logica de separacion de frutas por agregators, implemento un hash para cada fruta usando el algritmo md5 (Es muy barato de procesar). Con eso decido a que agregator enviar cada fruta. El hash deberia ser igual para cualquier instancia de sum, PARA TESTEAR


Borrador: Porque conviene segmetnar por frutas y no por clientes, en caso de tener muchos clientes es irrelevante, en caos de tener pocos clientes, y segmentar por ellos, el uso del sistema seria reducido a 1 nodo de suma y 1 de agregator y dejaa alos demas sin aprovechar, en cambio si segmentamos por frutas, el uso del sistema se distrbuye mejor para un unico cliente y los casos botrdes se darian por poca variedad de frutras, hay que pensar tambien que si s se tiene mas agregadores que tipos de frutas no se pdoria distribuir la carfga correctamente... mmm


Modifico el Message Handler para segmentar los mensajes por clientes, uso uuid para hacer las ids, ya que deberia tener acceso al gateway para hacerlo dem anera incremental, en este caso cumple perfectamente.