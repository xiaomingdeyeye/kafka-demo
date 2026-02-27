package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/IBM/sarama"
)

// 定义 Consumer Group Handler
type consumerGroupHandler struct{}

// Setup 在 Consumer Group session 开始时调用
func (consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error { return nil }

// Cleanup 在 Consumer Group session 结束时调用
func (consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 必须读取 claim.Messages()
func (h consumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	fmt.Printf("ConsumeClaim started for partition %d\n", claim.Partition())
	for msg := range claim.Messages() {
		fmt.Printf("Message claimed: value = %s, partition = %d, offset = %d\n",
			string(msg.Value), msg.Partition, msg.Offset)
		// 标记消息已处理
		sess.MarkMessage(msg, "")
	}
	return nil
}

func main() {
	// Kafka broker 地址
	brokers := os.Getenv("KAFKA_BROKER")
	if brokers == "" {
		brokers = "kafka:9092"
	}
	fmt.Println("Kafka brokers:", brokers)

	// Consumer Group ID
	groupID := "test-group"

	// 消费主题
	topics := []string{"web_log"}

	// Sarama 配置
	config := sarama.NewConfig()
	config.Version = sarama.V3_5_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest                       // 从最旧消息开始消费
	config.Consumer.Return.Errors = true                                        // 返回错误
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin // 分区分配策略

	// 创建 Consumer Group
	consumerGroup, err := sarama.NewConsumerGroup([]string{brokers}, groupID, config)
	if err != nil {
		panic(fmt.Sprintf("Error creating consumer group: %v", err))
	}
	defer consumerGroup.Close()

	// 捕获系统中断信号
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, os.Interrupt)

	// 错误处理
	go func() {
		for err := range consumerGroup.Errors() {
			fmt.Println("Error from consumer group:", err)
		}
	}()

	fmt.Println("Starting consumer group:", groupID)

	// 消费循环
	for {
		err := consumerGroup.Consume(ctx, topics, consumerGroupHandler{})
		if err != nil {
			fmt.Println("Error from consumer group Consume:", err)
		}

		// 如果收到退出信号，关闭程序
		select {
		case <-sigterm:
			fmt.Println("Terminating via signal")
			return
		default:
			time.Sleep(time.Second) // 防止空循环 CPU 占用过高
		}
	}
}
