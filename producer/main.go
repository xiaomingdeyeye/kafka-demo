package main

import (
	"fmt"
	"os"
	"time"

	"github.com/IBM/sarama"
)

func main() {
	// 获取 Kafka broker 地址
	brokers := os.Getenv("KAFKA_BROKER")
	if brokers == "" {
		brokers = "kafka:9092"
	}
	fmt.Println("Kafka brokers:", brokers)

	// Sarama 配置
	config := sarama.NewConfig()
	config.Version = sarama.V3_5_0_0
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Return.Successes = true

	var producer sarama.SyncProducer
	var err error

	// 重试连接 Kafka
	for i := 0; i < 10; i++ {
		producer, err = sarama.NewSyncProducer([]string{brokers}, config)
		if err == nil {
			break
		}
		fmt.Println("Kafka not ready, waiting 3s...")
		time.Sleep(3 * time.Second)
	}

	if err != nil {
		fmt.Println("producer closed, err:", err)
		return
	}
	defer producer.Close()

	fmt.Println("Producer started, sending messages every 10 seconds...")

	counter := 1
	for {
		msg := &sarama.ProducerMessage{
			Topic: "web_log",
			Value: sarama.StringEncoder(fmt.Sprintf("Hello Kafka! message #%d", counter)),
		}

		pid, offset, err := producer.SendMessage(msg)
		if err != nil {
			fmt.Println("Send message failed:", err)
		} else {
			fmt.Printf("Sent message #%d to partition %d offset %d\n", counter, pid, offset)
		}

		counter++
		time.Sleep(10 * time.Second)
	}
}
