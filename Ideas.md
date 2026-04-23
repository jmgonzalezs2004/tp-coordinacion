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

 Generalizacion del Agregator:

  El problema que surge al a vista del agregator es que calcula el top acotado de sus frutas y lo envia al Join, el problema es que descarta el resto de frutas, cuando hay un solo agregator no hay problema ,puesto que el top local es identico al top global o esperado. Sin embargo cuando tenemos varios agregator, cuando cada uno calcula su top local y lo envia al join, la suma de los top locales peude ser, y sera distinta, al top calculado de forma global, osea sin descartar las frutas en cada agregator que no lleguen al top (Suponinedo que el reparto de frutos es aleatorio entre todos los agregators).

  La solucion trivial que se me ocurre es no calcular el top en el agregator si no hacerlo en el join de maenra global, donde no se pierde imformacion al acotar el top a n frutas. Sin embargo eso hace que el agregator pierda directamente su funcion y quede como un pasamanos entre el sum y join.

  Una idea interesante podria ser cambiar completamente le comportamiento del agregator. En vez de recibir muchas frutas y devovler un top acotado, el agregator recibe un tipo de fruta de VARIOS SUMS, tal que haga la suma de todos y leugo lo envie al JOIN, el join se encargaria de hacer el top. El esquema mental que tengo es similar a un map-reduce, donde map hace las sumas, envia por frutas a diferentes aagregators (Ya sea por topicos predefinidos o hash o lo que sea), cada agregator tiene 1 o mas frutas y se encarga de sumar el resultado de todos los sums, luego o envia al join dopnde se hace una ultima reduccion (Aca entiendo que ya no seria un esquema tradicional de map reduce) donde el resultado de todas las frutas lo actota al top n. En teoria no deberia ser tan costoso en terminos de paralelismo, el Join actuaria naturalmente como una barrera, ya que deberian haberse agrupado el totalidad de frutas antes de calcular el top. Entiendo esto como complejidad esencial del problema y no como una introducida por esta idea especifica, siendo que para el hacer el top de manera confiable se necesita tener toda la informacion de todas las frtutas o uno se arriesga a recortar o redondear informacion en top locales y distorsionar el resultado.

  Si repartimos las frutas por agregator en vez de round robin, osea que para x tipo de frutas todas iran al mismo agregator, se puede hacer un top local valido, puesto que todo subconjunto de frutas esta en unico agregator, si queda fuera del top local de ese agregator, es imposible que entre en el top global, puesto que toda la informacion de ese subconjunto vive unicamente en ese agregator.

Sincronizacion EOF Sum - Agregator - Join:

Actualmente el Agregator da por teminado su trabajo cuando recibe un EOF, el problema es que cuando haya muchos sum no se puede dar por terminado por recibir solo el EOF de uno solo de los agregator, aca se pueden rescatar ideas como la de flujo de control vs flujo de datos o tambien usar de informacion las variables de entorno que indican de manera confiable la cantidad de sums que va ahaber, si asumimos que el envio de EOF  es global, se puede esprar a contar n EOF, por n sums, deberia generalizarse para cualquier cantidad de agregators y sums, y en caso de que el join lo necesite, puede usar la misma logica para los agregators|


LA IDEA MAS SIMPLE:

 AHORA MISMO SE CORTA EL AGREGATOR POR UN SOLO EOF, puedo hacer que EL EOF se BROADCASTEE A TODOS LOS AGREGATORS, LOS AGREGATORS SABEN CUANTOS SUMS HAY, TAL QUE EN CADA EOF SE AGREGA UN +1, si llega a n, cortan ejucicion, misma logica para el join. ESTO FUNCIONA PARA ASUMIMOS QUE NO HAY ERRORES DE RED NI DUPLICADOS Y EL ORDEN DE LOS EOF ES ARBITRARIO (Creo)


 # PROBLEMAS A RESOLVER AUN
Maenjo de EOF PARA Multiples clientes
Manejo de SIGTERM para Join sum y agregator


