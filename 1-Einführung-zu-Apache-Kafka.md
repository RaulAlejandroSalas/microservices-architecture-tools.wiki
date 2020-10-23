## Apache Kafka

Apache Kafka ist in Scala und Java geschrieben und wurde von Linkedins Data Engenniers-Team entwickelt. Heutzutage ist es sehr wichtig, Daten und Protokolle in Echtzeit oder auf traditionelle Weise zu verarbeiten, zu analysieren und zu verwalten. Der Schlüssel zu Kafkas Entwurf bestand darin, eine Plattform zu ermöglichen, die eine einfache Skalierung, Speicherung und Verarbeitung von Datenströmen ermöglicht. Im Folgenden beschreibe ich die Hauptmerkmale von Apache Kafka.

### Publish-subscribe durable messaging system

Apache kafka(AK) ist ein dauerhaftes Kurznachrichten-Übertragungssystem und ist ein Publish-Subscribe-System. Ein Nachrichtensystem kann Nachrichten zwischen Prozessen, Anwendungen und Servern senden. In der AK können aufgrund ihrer Architektur Themen definiert werden, bei denen ein Thema als Kategorie gedacht werden kann. 

Die Anwendungen werden sich mit dem AK-System verbinden und in der Lage sein, eine Nachricht (Record) innerhalb eines definierten Themas zu übertragen. Eine Record-Meldung kann eine Art von Informationen enthalten, beispielsweise den Namen eines Ereignisses, das in der Anwendung **EVENT_USER_REGISTED** aufgetreten ist. Hier könnte sich eine andere Anwendung mit dem AK-System verbinden und die an das definierte Thema gesendeten Nachrichten (Records) verarbeiten. Dabei ist es sehr wichtig zu beachten, dass die gesendeten Daten mit einer gewissen Zeitspanne in der AK gespeichert werden können.

Eine Nachricht (Record) ist ein Array von Bytes (8-Bits), das jedes Objekt in jedem Format speichern kann. In seiner internen Struktur können wir 4 Hauptattribute finden
* Taste(Key)
* Wert(Value) (kann im JSON-, Nur-Text- oder Avro-Format sein)
* Zeitstempel(Timestamp) (optional)
* Überschriften (fakultativ)

### Hauptteile von Apache Kafka

* **Broker**: Bearbeitet alle Kundenanfragen (Produzenten, Konsumenten, Metadaten) und pflegt die replizierten Daten innerhalb des Clusters. 
* **Zoowärter**: Hält den Status des Systems auf dem neuesten Stand (Broker, Themen, Benutzer).
* **Producer**: Ist der Agent, der die Daten an den Makler sendet.
* **Verbraucher**: Agent, der Teile der Nachrichten(sätze) des Maklers konsumiert.

#### Kafka Broker
Ein Kafka-Cluster besteht aus einem oder mehreren sogenannten Servern (Kafka-Broker), die auf Kafka laufen. Produzenten sind Prozesse, die Nachrichten in einem Thema innerhalb des Brokers veröffentlichen. Ein Verbraucher lädt die Nachrichten herunter, die zu einem oder mehreren Themen gehören. Die Verwaltung der Makler im Kafka-Cluster ist die Aufgabe des **Zookeepers**, es wird laut der Dokumentation von Kafka empfohlen, mindestens 3 oder 5 Instanzen von Zookepeer innerhalb des Clusters zu haben, die diese ungerade Zahl pflegen. 

![ApacheKafka](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603461261/apache-kafka/apache-kafka_khskyg.png)
#### kafka Topic
Ein Topic ist der Name der Kategorie/des Feeds, in der die Nachrichten (Records) gespeichert und veröffentlicht werden. Auf diese Weise bleibt alles innerhalb des Clusters organisiert. Kafka führt die Nachrichten in einem Logbuch und überlässt den Verbrauchern die Verantwortung für den Umgang mit diesen Daten ("Offset"). 

##### Kafka topic partition
Die Themen in Kafka sind in eine Reihe von Partitionen unterteilt, die Nachrichten (Datensätze) in einer unveränderlichen Reihenfolge enthalten. Jede Nachricht innerhalb einer Partition wird mit einer eindeutigen Kennung ("Offset") versehen und identifiziert, wodurch die Möglichkeit besteht, mehrere Partitionen für Protokolle zu haben. Dies ermöglicht es mehreren Verbrauchern, parallel aus demselben Thema zu lesen. 

**Partitionen ermöglichen die Parallelisierung von Themen und die Aufteilung ihrer Daten auf mehrere Broker innerhalb des Clusters


In kafka wird die Spiegelung auf Partitionsebene implementiert, normalerweise hat eine Partition mindestens einen Spiegel, was bedeutet, dass diese Partitionen Nachrichten enthalten, die im Cluster gespiegelt werden. Um eine hohe Verfügbarkeit der Daten zu erreichen, verfügt jede Partition (Spiegelung) über einen Server, der als Leader fungiert und garantiert, dass beim Ausfall dieses Leader-Servers einer der anderen zu diesem Zeitpunkt als Leader fungiert und kein Datenverlust behindert wird.

Wenn ein Produzent eine neue Nachricht in einem Kafka-Thema veröffentlicht, fügt der Lead-Server diese Nachricht in das Commit-Log ein und erhöht die Offset-Nummer für diese Übertragung. 

##Consumers and consumer groups
Die Verbraucher können die Botschaften (Aufzeichnungen) von einem bestimmten, von ihnen festgelegten Offset aus lesen, so dass die Verbraucher jederzeit dem Cluster beitreten können.


In Kafka gibt es zwei Arten von Verbrauchern, nämlich Verbraucher mit niedrigem und Verbraucher mit hohem Einkommen.

### Low-Level consumers
Low-Level-Verbraucher können Nachrichten von einer festen Position entweder am Anfang oder am Ende der Partition lesen. Aber hier ist es schwierig zu garantieren, dass die Botschaften nur einmal gelesen werden, also entwickelte das Kafka-Team die High-Level-Verbraucher.

### High-Level consumers
Diese Ebene ist besser bekannt als eine Verbrauchergruppe und besteht aus einem oder mehreren Verbrauchern, die einer Gruppe angehören. Die Gruppe wird durch eine Kennung in der Form "group.id" identifiziert. Auf diese Weise haben Sie eine Chatgruppe, der Sie weitere Personen hinzufügen können. 
Der Makler wird dafür verantwortlich sein, zu verteilen, welcher Verbraucher und welche Partition zu lesen ist, und er wird verfolgen, welcher Gruppenversatz für jede Partition gilt. 

![Consumer-groups](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603463517/apache-kafka/Kafka-Consumer-Groups_ktt3yg.png)

Jedes Mal, wenn ein Verbraucher zu einer Gruppe hinzugefügt oder aus einer Gruppe entfernt wird, in der Annahme, dass die Gruppe wieder ins Gleichgewicht gebracht wird. 

Eine wichtige Sache, die man im Auge behalten sollte, ist, dass Botschaften niemals an die Verbraucher hinausgeschoben werden, sondern dass die Verbraucher nach Botschaften fragen werden, wenn sie bereit sind, sie zu verarbeiten.

## Record flow in Apache Kafka
Bisher haben wir die Zuständigkeiten der einzelnen Teile des Kafka-Systems analysiert. Im Folgenden sehen wir ein Beispiel, in dem es eine Architektur mit 3 Themen und 8 Partitionen für jedes Thema gibt.

![flow-kafka](https://res.cloudinary.com/dbuagdmyn/image/upload/v1603464942/apache-kafka/apache-kafka-partitions_ga2cqh.png)
 
Im vorherigen Beispiel können Sie grafisch sehen, wie Kafka die Themen und Partitionen innerhalb des Clusters anordnet. Wenn ein Produzent eine Nachricht veröffentlicht, hat er einen Offset, der sicherstellt, dass bei der Veröffentlichung einer neuen Nachricht der Offset = Offset +1.