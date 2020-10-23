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

#Image


 