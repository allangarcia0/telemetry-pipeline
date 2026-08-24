package main

import (
	"fmt"
	"time"
	"context"
	"log"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

//this is the time in milliseconds between each log generation
const logTime = 100

func main() {
	fmt.Println("Starting log generator...")

	//Creating the queue
	rbmqConfig, err := configureRabbitMQ()
	if err != nil {
		log.Fatalf("Failed to configure RabbitMQ: %v", err)
	}

	//Closing the connection and channel when the program ends
	defer rbmqConfig.conn.Close()
	defer rbmqConfig.channel.Close()

    fmt.Println("RabbitMQ configured successfully")	

	for {
		message := generateLogs()
		fmt.Println("Generated log: ", message)

		err := rbmqConfig.channel.PublishWithContext(context.Background(),
	    "",
	    rbmqConfig.queue.Name,
	    false,
	    false,
	    amqp.Publishing{
		    ContentType: "text/plain",
		    Body:        []byte(message),
	    },
	)
	if err != nil {
		log.Println("Failed to publish a message: ", err)
	}

		time.Sleep(logTime * time.Millisecond)
	}
}

type logs struct {
	Timestamp int64  `json:"timestamp"`
	Status    string `json:"status"`
	Path      string `json:"path"`
}

//func for generate logs with random data
func generateLogs() string {
		var log logs

		log.Timestamp = time.Now().Unix()
		log.Status = generateRandomStatus()
		log.Path = generateRandomPath()

		message := fmt.Sprintf("EVENT %d %s %s", log.Timestamp, log.Status, log.Path)
		
		return message
}

//this is just to not generate just one status code and path, we can add more status codes and paths to the slice
func generateRandomStatus() string {
	statusCodes := []string{"200", "400", "500"}
	return statusCodes[time.Now().UnixNano()%int64(len(statusCodes))]
}

//the same thing for the path, we can add more paths to the slice
func generateRandomPath() string {
	paths := []string{"/v1/pay", "/v1/refund", "/v1/cancel"}
	return paths[time.Now().UnixNano()%int64(len(paths))]
}

type rabbitMQConfig struct {
	conn    *amqp.Connection
	queue   amqp.Queue
    channel *amqp.Channel
}

func configureRabbitMQ() (rabbitMQConfig, error) {
	var config rabbitMQConfig

	url := os.Getenv("RABBITMQ_URL")

	//Connecting to RabbitMQ
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("Failed to connect to RabbitMQ: %v", err)
		return config, err
	}

	// Creating a channel
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to open a channel: %v", err)
		return config, err
	}
	
	// Creating the queue
	q, err := ch.QueueDeclare(
		"logs_queue", // name
		true,         // durable
		false,        // delete when unused
		false,        // exclusive
		false,        // no-wait
		nil,          // arguments
	)
	if err != nil {
		log.Fatalf("Failed to declare a queue: %v", err)
	}

	config.queue = q
	config.channel = ch
	config.conn = conn

	return config, nil
}