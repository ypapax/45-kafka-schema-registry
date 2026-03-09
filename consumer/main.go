package main

import (
	"fmt"
	"log"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/protobuf"

	pb "kafka-schema-registry/orderpb"
)

/*
==============================================
Consumer + Schema Registry (Protobuf)
==============================================

  proto/order.proto:

  message Order {
    int32  amount  = 1; // копейки
    string product = 2;
  }

  Библиотека confluent-kafka-go сама:
  - читает magic byte + schema_id
  - получает схему из Registry
  - десериализует через protobuf
*/

func main() {
	// Schema Registry клиент
	registry, err := schemaregistry.NewClient(
		schemaregistry.NewConfig(
			"http://localhost:8081",
		),
	)
	if err != nil {
		log.Fatal("registry: ", err)
	}

	// Protobuf десериализатор
	// (сам читает schema_id и
	//  получает схему из Registry)
	deserializer, err := protobuf.NewDeserializer(
		registry,
		serde.ValueSerde,
		protobuf.NewDeserializerConfig(),
	)
	if err != nil {
		log.Fatal("deserializer: ", err)
	}

	// Kafka консюмер
	consumer, err := kafka.NewConsumer(
		&kafka.ConfigMap{
			"bootstrap.servers": "localhost:9092",
			"group.id":          "order-processor",
			"auto.offset.reset": "earliest",
		},
	)
	if err != nil {
		log.Fatal("consumer: ", err)
	}
	defer consumer.Close()

	consumer.Subscribe("orders", nil)

	fmt.Println("Читаем сообщения...")
	for {
		msg, err := consumer.ReadMessage(-1)
		if err != nil {
			log.Printf("read: %v\n", err)
			continue
		}

		// Десериализуем
		// (schema_id извлекается
		//  автоматически из байтов 1-4,
		//  схема берётся из Registry)
		value, err := deserializer.Deserialize(
			*msg.TopicPartition.Topic,
			msg.Value,
		)
		if err != nil {
			log.Printf("deserialize: %v\n", err)
			continue
		}

		order := value.(*pb.Order)
		fmt.Printf(
			"offset=%d amount=%d product=%s\n",
			msg.TopicPartition.Offset,
			order.Amount,
			order.Product,
		)
	}
}
