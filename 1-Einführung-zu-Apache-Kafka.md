## Apache Kafka

Apache Kafka ist in Scala und Java geschrieben und wurde von Linkedins Data Engenniers-Team entwickelt. Heutzutage ist es sehr wichtig, Daten und Protokolle in Echtzeit oder auf traditionelle Weise zu verarbeiten, zu analysieren und zu verwalten. Der Schlüssel zu Kafkas Entwurf bestand darin, eine Plattform zu ermöglichen, die eine einfache Skalierung, Speicherung und Verarbeitung von Datenströmen ermöglicht. Im Folgenden beschreibe ich die Hauptmerkmale von Apache Kafka.

### Publish-subscribe durable messaging system

Un tema es el nombre de la categoría/alimentación en la que se almacenan y publican las noticias (registros). De esta manera, todo permanece organizado dentro del cúmulo. Kafka guarda los mensajes en un cuaderno de bitácora y deja la responsabilidad del manejo de estos datos ("offset") a los consumidores.

Las aplicaciones se conectarán al sistema AK y podrán transmitir un mensaje (registro) dentro de un tema definido. Un mensaje de registro puede contener algún tipo de información, por ejemplo el nombre de un evento que haya ocurrido en la aplicación **EVENT_USER_REGISTED**. Aquí otra aplicación podría conectarse al sistema AK y procesar los mensajes (registros) enviados al tema definido. Es muy importante señalar que los datos enviados pueden ser almacenados en el AK con un cierto período de tiempo.

Un mensaje (registro) es una matriz de bytes (8 bits) que cualquier objeto puede almacenar en cualquier formato. En su estructura interna podemos encontrar 4 atributos principales
* Llave(Key)
* Valor(Valor) (puede ser en JSON, texto simple o formato avro)
* Sello de tiempo (opcional)
* Títulos (opcional)

### Hauptteile von Apache Kafka

**Broker**: Procesa todas las solicitudes de los clientes (productores, consumidores, metadatos) y mantiene los datos replicados dentro del cluster. 
* **Zookeeper**: Mantiene actualizado el estado del sistema (corredores, sujetos, usuarios).
**Productor**: Es el agente que envía los datos al corredor.
**Consumidor**: Agente que consume partes de los mensajes del corredor.

#### Kafka Broker
Un clúster de Kafka consiste en uno o más de los llamados servidores (corredores de Kafka) que funcionan en Kafka. Los productores son procesos que publican noticias en un tema dentro del corredor. Un consumidor descarga las noticias que pertenecen a uno o más temas. Según la documentación de Kafka se recomienda tener por lo menos 3 o 5 instancias de Zookepeer dentro del cluster manteniendo este número impar.

![ApacheKafka](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603461261/apache-kafka/apache-kafka_khskyg.png)

#### kafka Topic
Un tema es el nombre de la categoría/alimentación en la que se almacenan y publican las noticias (registros). De esta manera, todo permanece organizado dentro del cúmulo. Kafka guarda los mensajes en un cuaderno de bitácora y deja la responsabilidad del manejo de estos datos ("offset") a los consumidores.

##### Kafka topic partition
Los temas de Kafka se dividen en una serie de particiones que contienen mensajes (registros) en un orden inalterable. Cada mensaje dentro de una partición recibe un identificador único ("offset") y se identifica, lo que hace posible tener múltiples particiones para los protocolos. Esto permite que varios consumidores lean del mismo tema en paralelo. 

**Las particiones permiten la paralelización de los temas y la distribución de sus datos a varios intermediarios dentro del grupo**


En kafka, el espejado se implementa a nivel de la partición, normalmente una partición tiene al menos un espejo, lo que significa que estas particiones contienen mensajes que son espejados en el cluster. Para lograr una alta disponibilidad de datos, cada partición (espejo) tiene un servidor que actúa como líder y garantiza que si este servidor líder falla, uno de los otros actuará como líder en ese momento y no se impedirá la pérdida de datos.

Cuando un productor publica un nuevo mensaje en un tema de Kafka, el servidor principal añade este mensaje al registro de confirmaciones y aumenta el número de compensación para esta transferencia. 

##Consumers and consumer groups
Los consumidores pueden leer los mensajes (registros) a partir de un cierto desfase que ellos mismos determinan, de modo que los consumidores pueden unirse al grupo en cualquier momento.

Hay dos tipos de consumidores en Kafka, los de bajos ingresos y los de altos ingresos.

### Low-Level consumers
Los consumidores de bajo nivel pueden leer los mensajes desde una posición fija, ya sea al principio o al final de la partición. Pero aquí es difícil garantizar que los mensajes se lean sólo una vez, por lo que el equipo de Kafka desarrolló el consumidor de alto nivel.

### High-Level consumers
Este nivel es más conocido como grupo de consumidores y consiste en uno o más consumidores pertenecientes a un grupo. El grupo se identifica mediante un identificador en la forma "group.id". De esta manera tienes un grupo de chat al que puedes añadir otras personas. 
El corredor se encargará de distribuir qué consumidor y qué partición leer y llevará un registro de la compensación de grupo para cada partición. 

![Consumer-groups](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603463517/apache-kafka/Kafka-Consumer-Groups_ktt3yg.png)

Cada vez que se añade o se quita un consumidor de un grupo, suponiendo que el grupo se reequilibre. 

Una cosa importante que hay que tener en cuenta es que los mensajes nunca se postergan para los consumidores, sino que éstos los pedirán cuando estén listos para procesarlos.

## Record flow in Apache Kafka
Hasta ahora hemos analizado las responsabilidades de las partes individuales del sistema Kafka. A continuación vemos un ejemplo donde hay una arquitectura con 3 temas y 8 particiones para cada tema.

![flow-kafka](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603464942/apache-kafka/apache-kafka-partitions_ga2cqh.png)
 
En el ejemplo anterior se puede ver gráficamente cómo Kafka organiza los temas y las particiones dentro del cluster. Cuando un productor publica una noticia, tiene un offset que asegura que cuando se publica una nueva noticia, el offset = offset +1.