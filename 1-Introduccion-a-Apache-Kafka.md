## Apache Kafka

Apache Kafka esta escrito en Scala y Java, desarrollado por el equipo de Data Engenniers de Linkedin. Al dia de hoy se hace super importante el procesamiento, analisis y manejo de datos y logs ya sea en tiempo real o de manera tradicional. En este sentido podemos preguntarnos ?Por que Apache Kafka esta jugando un papel importante en el campo de flujos de mensajes?. La clave del diseno de Kafka fue en permitir una plataforma que permitiera el facil escalado, la capacidad de almacenamiento y procesamiento de flujos de datos. A continuacion describo las caracteristicas principales de Apache Kafka.

### Publish-subscribe durable messaging system
Apache kafka(AK) es un sistema durable transferencia de mensajes en cortas palabras es un Publish-Subscribe System. Un sistema de mensajes puede enviar mensajes entre procesos, aplicaciones y servidores. En AK debido a su arquitectura, pueden ser definidos Topicos(topics) donde podemos pensar un topico como una categoria. 

Las Aplicaciones se conectaran al sistema AK y podran transferir un mensaje(Record) dentro de un topico definido. Un mensaje(Record) puede contener un tipo de informacion, ejemplo de esta puede ser el nombre de un evento occurrido en la aplicacion **EVENT_USER_REGISTED** por poner un ejemplo. Aqui otra aplicacion podria connectarse al sistema AK y procesar los mensajes(Records) enviados al topico definido. Algo muy importante a tener en cuenta aqui es que los datos enviados pueden ser almacenados en AK dado un periodo de tiempo.

Un Mensaje(Record) es un arreglo de bytes(8-bits) que puede almacenar cualquier objeto en cualquier formato. En su estructura interna podemos encontrar 4 atributos principales
* Key
* Value(puede ser en formato JSON o texto plano)
* Timestamp(Opcional)
* Headers(Opcional)

### Partes Principales de Apache Kafka

* **Broker**: Maneja todas las peticiones de los clientes(productores, consumidores, metadatos) y mantiende los datos replicados en el interior del sistema(cluster). 
* **Zookeeper**: Mantiene actualizado el estado del sistema(brokers, topics, users).
* **Productor**: Es el agente que envia los datos al broker.
* **Consumidor**: Agente que consume trozos de los mensajes(records) desde el broker.

#### Kafka Broker
Un cluster Kafka consiste en uno o mas servidores llamados(Kafka brokers) que corren sobre Kafka. Los productores(Producers) son procesos que publican mensajes(Records) en un Topico dentro del Broker. Un consumidor(Consumer) descarga(Pull) los mensajes que perteneces a un o varios Topicos. El manejo de los brokers en el cluster Kafka es tarea de **Zookeeper**, se recomienda segun la documentacion de kafka tener al menos 3 o 5 instancias de Zookepeer dentro del cluster manteniendo asi esta cantidad impar. 

![ApacheKafka](https://viewer.diagrams.net/?highlight=0000ff&edit=_blank&layers=1&nav=1#G10w-pAMqmFq9d2A4L_jKo0V2mmpz_y8Up)
#### kafka Topic
Un Topico es nombre de categoria/feed en la cual los mensajes(Records) son almacenados y publicados. De esta manera se mantiene todo organizado dentro del cluster. Kafka mantiene los mensajes dentro de un Log, dejando al los consumidores la responsabilidad de manejar estos datos("offset"). 

##### Kafka topic partition
Los topicos en Kafka son divididos en un numero de particiones, los cuales contienen mensajes(records) en una secuencia immutable. Cada mensaje dentro de una particion es asignado e identificado con un unico identificador("offset"), dando asi la posibilidad de tener multiple particiones para Logs. Todo esto permite que multiple consumidores lean desde el mismo topico en paralelo. 

**Las particiones permiten que los Topicos sean paralelizados y sus datos sean divididos entre multiples brokers dentro del cluser**






#Image


 