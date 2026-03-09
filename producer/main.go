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
Producer + Schema Registry (Protobuf)
==============================================

  proto/order.proto:

  message Order {
    int32  amount  = 1; // копейки
    string product = 2;
  }

  Библиотека confluent-kafka-go сама:
  - регистрирует схему в Registry
  - добавляет magic byte + schema_id
  - сериализует через protobuf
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

	// Protobuf сериализатор
	// (сам регистрирует схему и
	//  добавляет magic byte + schema_id)
	serializer, err := protobuf.NewSerializer(
		registry,
		serde.ValueSerde,
		protobuf.NewSerializerConfig(),
	)
	if err != nil {
		log.Fatal("serializer: ", err)
	}

	// Kafka продюсер
	producer, err := kafka.NewProducer(
		&kafka.ConfigMap{
			"bootstrap.servers": "localhost:9092",
		},
	)
	if err != nil {
		log.Fatal("producer: ", err)
	}
	defer producer.Close()

	// Создаём заказ
	order := &pb.Order{
		Amount:  9990,
		Product: "iPhone",
	}

	topic := "orders"

	// Сериализуем
	// (схема регистрируется автоматически,
	//  magic byte + schema_id добавляются
	//  библиотекой)
	payload, err := serializer.Serialize(
		topic, order,
	)
	if err != nil {
		log.Fatal("serialize: ", err)
	}

	// Отправляем
	err = producer.Produce(
		&kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &topic,
				Partition: kafka.PartitionAny,
			},
			Value: payload,
		},
		nil,
	)
	if err != nil {
		log.Fatal("produce: ", err)
	}

	// Ждём подтверждение
	e := <-producer.Events()
	msg := e.(*kafka.Message)
	if msg.TopicPartition.Error != nil {
		log.Fatal(msg.TopicPartition.Error)
	}

	fmt.Printf(
		"Отправлено: partition=%d offset=%d\n",
		msg.TopicPartition.Partition,
		msg.TopicPartition.Offset,
	)
	fmt.Printf(
		"amount=%d коп (%.2f руб)\n",
		order.Amount,
		float64(order.Amount)/100,
	)
}
