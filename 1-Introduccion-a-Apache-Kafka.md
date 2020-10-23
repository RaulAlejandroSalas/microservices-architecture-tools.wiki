## Apache Kafka

Apache Kafka esta escrito en Scala y Java, desarrollado por el equipo de Data Engenniers de Linkedin. Al dia de hoy se hace super importante el procesamiento, analisis y manejo de datos y logs ya sea en tiempo real o de manera tradicional. La clave del diseno de Kafka fue en permitir una plataforma que permitiera el facil escalado, la capacidad de almacenamiento y procesamiento de flujos de datos. A continuacion describo las caracteristicas principales de Apache Kafka.

### Publish-subscribe durable messaging system
Apache kafka(AK) es un sistema durable transferencia de mensajes en cortas palabras es un Publish-Subscribe System. Un sistema de mensajes puede enviar mensajes entre procesos, aplicaciones y servidores. En AK debido a su arquitectura, pueden ser definidos Topicos(topics) donde podemos pensar un topico como una categoria. 

Las Aplicaciones se conectaran al sistema AK y podran transferir un mensaje(Record) dentro de un topico definido. Un mensaje(Record) puede contener un tipo de informacion, ejemplo de esta puede ser el nombre de un evento occurrido en la aplicacion **EVENT_USER_REGISTED** por poner un ejemplo. Aqui otra aplicacion podria connectarse al sistema AK y procesar los mensajes(Records) enviados al topico definido. Algo muy importante a tener en cuenta aqui es que los datos enviados pueden ser almacenados en AK dado un periodo de tiempo.

Un Mensaje(Record) es un arreglo de bytes(8-bits) que puede almacenar cualquier objeto en cualquier formato. En su estructura interna podemos encontrar 4 atributos principales
* Key
* Value(puede ser en formato JSON , texto plano o Avro)
* Timestamp(Opcional)
* Headers(Opcional)

### Partes Principales de Apache Kafka

* **Broker**: Maneja todas las peticiones de los clientes(productores, consumidores, metadatos) y mantiende los datos replicados en el interior del sistema(cluster). 
* **Zookeeper**: Mantiene actualizado el estado del sistema(brokers, topics, users).
* **Productor**: Es el agente que envia los datos al broker.
* **Consumidor**: Agente que consume trozos de los mensajes(records) desde el broker.

#### Kafka Broker
Un cluster Kafka consiste en uno o mas servidores llamados(Kafka brokers) que corren sobre Kafka. Los productores(Producers) son procesos que publican mensajes(Records) en un Topico dentro del Broker. Un consumidor(Consumer) descarga(Pull) los mensajes que perteneces a un o varios Topicos. El manejo de los brokers en el cluster Kafka es tarea de **Zookeeper**, se recomienda segun la documentacion de kafka tener al menos 3 o 5 instancias de Zookepeer dentro del cluster manteniendo asi esta cantidad impar. 

![ApacheKafka](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603461261/apache-kafka/apache-kafka_khskyg.png)
#### kafka Topic
Un Topico es nombre de categoria/feed en la cual los mensajes(Records) son almacenados y publicados. De esta manera se mantiene todo organizado dentro del cluster. Kafka mantiene los mensajes dentro de un Log, dejando al los consumidores la responsabilidad de manejar estos datos("offset"). 

##### Kafka topic partition
Los topicos en Kafka son divididos en un numero de particiones, los cuales contienen mensajes(records) en una secuencia immutable. Cada mensaje dentro de una particion es asignado e identificado con un unico identificador("offset"), dando asi la posibilidad de tener multiple particiones para Logs. Todo esto permite que multiple consumidores lean desde el mismo topico en paralelo. 

**Las particiones permiten que los Topicos sean paralelizados y sus datos sean divididos entre multiples brokers dentro del cluser**


En kafka las replicas son implementadas a nivel de particion, casi siempre una particion tiene al menos una replica lo que significa de que estas particiones contienen mensajes que son replicados en el cluster. Para lograr una alta disponibilidad de los datos cada particion(replica) posee un servidor que actua como lider, garantizando asi de que si este servidor lider falla uno de los otros actuara en este momento como lider y no habra perdida de datos en obsoluto.

Cuando un Productor publica un nuevo mensaje en un topico Kafka el servidor lider inserta este mensaje en el commit log e incrementa el numero de offset para este commit. 

##Consumers and consumer groups
Los consumidores pueden leer los mensajes(Records) desde un offset especifico el que ellos decidan, permitiendo que los consumidores se unan al cluster en cualquier momento.


En kafka exiten dos tipos de consumidores, los consumidores de bajo nivel y los consumidores de alto nivel.

### Low-Level consumers
Los consumidores Low-level pueden leer los mensajes desde una posicion fija ya sea al pricipio o al final de la particion. Pero aqui es dificil garantizar que los mensajes solo se lean una vez por eso el equipo de Kafka desarrollo los High-Level consumers.

### High-Level consumers
Este nivel es mas conocido como Grupo de consumidores(Consumer Group) consiste en uno o mas consumidores los cuales pertenecen a un grupo. El grupo es identificado por un id de la forma "group.id". Asi es como tener un grupo de chat donde se pueden agregar mas personas a el. 
El broker sera encargado de distribuir a cual consumer y a cual particion le toca leer, ademas mantiene una traza cual offset de grupo es para cada particion. 

![Consumer-groups](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603463517/apache-kafka/Kafka-Consumer-Groups_ktt3yg.png)

En cada momento un consumidor es agregado o eliminado de un grupo en asuncion a esto el grupo sera rebalanceado. 

Algo importante a tener en cuenta es que nunca los mensajes son enviados a los consumidores(never pushed out to consumers), los consumidores preguntaran por mensajes cuando esten listos para procesarlos.

## Record flow in Apache Kafka
Hasta ahora se ha estado analizando las responsabilidades de cada parte de in Sistema Kafka, veremos a continuacion un ejemplo en el existe una arquitectura que posee 3 Topicos y 8 particiones par cada uno.

![flow-kafka](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603464942/apache-kafka/apache-kafka-partitions_ga2cqh.png)
 
En el ejemplo anterior se puede apreciar de forma grafica como Kafka ordena los topicos y las particiones dentro del cluster, si un productor publica un mensaje este tendra un offset garantizando que cuando se publique un nuevo mensaje este posea el offet = offet +1 