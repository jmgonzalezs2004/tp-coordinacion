En este archivo voy a indicar ideas e hilos de pensamiento que sean relevantes para la toma de deciones o la implementacion, este archivo sera la base para el informe.

Se que el trabajo va a ser supervisado por un corrector, asi que en caso  de dudas de porque hice las cosas de alguna manera en especifico, puedes referirte a este archivo (Si es que no esta especificado en el informe final).

# Conceptos Generales

El primer problema que surge como uno quiere generalizar los sums, es al division de tareas, si uno quisiera distribuir equitativamente cada mensaje recibido de los clientes se entra en un problema en el cual dejamos el reparto nativo de rabbitmq, el cual es un round robin, perfecto para dividir la carga equitativamente, pero no nos da ninguna garantia de que no se mezclen los EOF, lo que puede crear conflictos importantes.

Braintorm:
 - Puedo tratar de separar el flujo de datos del flujo de control (Agregar topicos quizas?)
 - Puedo tratar de expandir el handle de mensajes para añadir indicadores de segmentacion por cliente.
 - En vez de tratar de repartir los mensajes de frutas por clientes, linkeo cada input de un cliente a un sum, asi puedo tener mayor control y centralizar esa logica en el sum ( A priori es mala idea porque arranco a leakear abstracciopnes importantes y mezclo logica de entrada que deberia ser del gateway con el sum).


 Nota: Segmentacion por clientes

 En el gateway por cada cliente se guarda una instancia, parafraseando, (MessageHandler,Socket). Si quiero implementar logica de segmentacion de clientes, es muy buena idea expandir el MessageHandler para que tenga algun tipo de id y estampe esa id en el proceso de mensajes.

Nota: Independencia de las entidades
 Uno de las metricas que mas valoro va a ser la independencia de cada parte del sistema, referido al input, sum, agregator, tanto e ndependcias de proceso (Para aumentar la paralelizacion y reducir el camino critico al minimo) y tambien referido al diseño del sistema, en cada fase el input debe ser lo mas agnostico posible al anterior y no mezclar responsabilidades, por ejemplo que el sum tenga logica de entrada o manejo de mensajes de clientes directo.

