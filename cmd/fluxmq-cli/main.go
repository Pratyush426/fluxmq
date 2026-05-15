// cmd/fluxmq-cli/main.go — Command line interface for FluxMQ.
package main

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/fluxmq/fluxmq/internal/protocol"
	"github.com/fluxmq/fluxmq/pkg/consumer"
	"github.com/fluxmq/fluxmq/pkg/producer"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	switch cmd {
	case "create-topic":
		createTopic()
	case "produce":
		produceCmd()
	case "consume":
		consumeCmd()
	default:
		fmt.Printf("Unknown command: %s\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`FluxMQ CLI

Usage:
  fluxmq-cli <command> [flags]

Commands:
  create-topic   Create a new topic
  produce        Produce messages to a topic
  consume        Consume messages from a topic`)
}

func createTopic() {
	fs := flag.NewFlagSet("create-topic", flag.ExitOnError)
	broker := fs.String("broker", "127.0.0.1:9092", "Broker address")
	name := fs.String("name", "", "Topic name")
	partitions := fs.Int("partitions", 1, "Number of partitions")
	repFactor := fs.Int("replication-factor", 1, "Replication factor")
	fs.Parse(os.Args[2:])

	if *name == "" {
		fmt.Println("Error: --name is required")
		os.Exit(1)
	}

	conn, err := net.DialTimeout("tcp", *broker, 5*time.Second)
	if err != nil {
		fmt.Printf("Failed to connect to broker: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	var payload bytes.Buffer
	topicName := []byte(*name)
	binary.Write(&payload, binary.BigEndian, uint16(len(topicName)))
	payload.Write(topicName)
	binary.Write(&payload, binary.BigEndian, uint16(*partitions))
	binary.Write(&payload, binary.BigEndian, uint8(*repFactor))

	err = protocol.WriteFrame(conn, protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          protocol.TypeCreateTopic,
		CorrelationID: 1,
	}, payload.Bytes())
	if err != nil {
		fmt.Printf("Failed to send request: %v\n", err)
		os.Exit(1)
	}

	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		fmt.Printf("Failed to read response: %v\n", err)
		os.Exit(1)
	}
	if frame.Header.Type == protocol.TypeError {
		code, msg, _ := protocol.DecodeErrorPayload(frame.Payload)
		fmt.Printf("Broker returned error: %s - %s\n", code, msg)
		os.Exit(1)
	}

	fmt.Printf("Topic %q created successfully.\n", *name)
}

func produceCmd() {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	broker := fs.String("broker", "127.0.0.1:9092", "Broker address")
	topic := fs.String("topic", "", "Topic name")
	key := fs.String("key", "", "Message key")
	message := fs.String("message", "", "Message value")
	fs.Parse(os.Args[2:])

	if *topic == "" || *message == "" {
		fmt.Println("Error: --topic and --message are required")
		os.Exit(1)
	}

	p, err := producer.NewProducer(producer.Config{
		BrokerAddress: *broker,
		Topic:         *topic,
	})
	if err != nil {
		fmt.Printf("Failed to create producer: %v\n", err)
		os.Exit(1)
	}

	err = p.Produce([]byte(*key), []byte(*message))
	if err != nil {
		fmt.Printf("Failed to enqueue message: %v\n", err)
		os.Exit(1)
	}

	err = p.Close() // flushes the batch and waits for ACK
	if err != nil {
		fmt.Printf("Failed to produce: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Message produced successfully.")
}

func consumeCmd() {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	broker := fs.String("broker", "127.0.0.1:9092", "Broker address")
	topic := fs.String("topic", "", "Topic name")
	partition := fs.Int("partition", 0, "Partition ID")
	fs.Parse(os.Args[2:])

	if *topic == "" {
		fmt.Println("Error: --topic is required")
		os.Exit(1)
	}

	c, err := consumer.NewConsumer(consumer.Config{
		BrokerAddress: *broker,
		Topic:         *topic,
		Partition:     *partition,
	})
	if err != nil {
		fmt.Printf("Failed to create consumer: %v\n", err)
		os.Exit(1)
	}
	defer c.Close()

	fmt.Printf("Consuming from topic %q partition %d...\n", *topic, *partition)
	for {
		msgs, err := c.Poll()
		if err != nil {
			fmt.Printf("Failed to poll: %v\n", err)
			time.Sleep(1 * time.Second)
			continue
		}
		if len(msgs) == 0 {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		for _, m := range msgs {
			fmt.Printf("[Offset: %d] Key: %s | Value: %s\n", m.Offset, string(m.Key), string(m.Value))
		}
	}
}
