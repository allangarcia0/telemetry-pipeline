package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting log filter...")
	
	// Configuring RabbitMQ
	config, err := configureRabbitMQ()
	if err != nil {
		log.Fatalf("Failed to configure RabbitMQ: %v", err)
	}

	// Closing the connection and channel when the program ends
	defer config.conn.Close()
	defer config.channel.Close()

	fmt.Println("RabbitMQ configured successfully")

	// Getting limit and window config from environment variables
	envConfig, err := getEnvConfig()
	if err != nil {
		log.Fatalf("Failed to get environment configuration: %v", err)
	}

	fmt.Println("Using limit variable: ", envConfig.limit)
	fmt.Println("Using window variable: ", envConfig.window)

	msgs, err := config.channel.Consume(
		config.logsQueue.Name, // queue
		"",                    // consumer
		true,                  // auto-ack
		false,                 // exclusive
		false,                 // no-local
		false,                 // no-wait
		nil,                   // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer: %v", err)
	}

	fmt.Println("Waiting for messages...")

	var bucketAt int64 = -1
	totalErrors := 0
	paths := make(map[string]int)

	for d := range msgs {
		line := string(d.Body)

		//Separate the strings
		parts := strings.Split(line, " ")

		// Check if the log format is valid
		if len(parts) != 4 || parts[0] != "EVENT" {
			log.Println("Invalid log format, skipping line: ", line)
			continue
		}

		//If the status is 500, we send the log to the notifier queue
		if parts[2] == "500" {
			log.Println("500 captured, sending to notifier queue: ", line)
			epoch, err := strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				log.Println("Failed to parse epoch time: ", parts[1])
				continue
			}

			path := parts[3]

			//Logic to check if the log is within the limit and window
			// When we do this, go discards the rest of division and give us the integer part that represents which bucket in minutes we are
			bucketLog := epoch / int64(envConfig.window)

			// If the bucket changed, that means we are in a new window
			if bucketLog != bucketAt {

				// Check if is the first interaction and if the total errors is greater than the limit
				if bucketAt != -1 && totalErrors >= envConfig.limit {
					topPath := ""
					maxErrors := 0
					for r, count := range paths {
						if count > maxErrors {
							maxErrors = count
							topPath = r
						}
					}

					alertMsg := fmt.Sprintf("ALERT %d %d %d %s", bucketAt*int64(envConfig.window), totalErrors, envConfig.limit, topPath)

					// Now we send the message
					err := config.channel.PublishWithContext(context.Background(),
						"",
						config.notifierQueue.Name,
						false,
						false,
						amqp.Publishing{
							ContentType: "text/plain",
							Body:        []byte(alertMsg),
						},
					)
					if err != nil {
						log.Println("Failed to publish alert message: ", err)
					}
				}

				bucketAt = bucketLog
				totalErrors = 0
				paths = make(map[string]int)
			}
			// Increment the counters for the current log
			totalErrors++
			paths[path]++
		}
	}
}

type envConfig struct {
	limit  int
	window int
}

func getEnvConfig() (envConfig, error) {
	var limitInt int
	limit := os.Getenv("LIMIT")
	if limit == "" {
		log.Println("LIMIT environment variable is not set, using default value of 50")
		limitInt = 50
	} else {
		var err error
		limitInt, err = strconv.Atoi(limit)
		if err != nil {
			log.Fatalf("Failed to convert LIMIT environment variable to int: %v", err)
			return envConfig{}, err
		}
	}

	var windowInt int
	window := os.Getenv("WINDOW")
	if window == "" {
		log.Println("WINDOW environment variable is not set, using default value of 60")
		windowInt = 60
	} else {
		var err error
		windowInt, err = strconv.Atoi(window)
		if err != nil {
			log.Fatalf("Failed to convert WINDOW environment variable to int: %v", err)
			return envConfig{}, err
		}
	}

	envConfig := envConfig{
		limit:  limitInt,
		window: windowInt,
	}

	return envConfig, nil
}

type rabbitMQConfig struct {
	conn          *amqp.Connection
	channel       *amqp.Channel
	logsQueue     amqp.Queue
	notifierQueue amqp.Queue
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

	// Creating the queue for reading logs
	logsQueue, err := ch.QueueDeclare(
		"logs_queue", // name
		true,         // durable
		false,        // delete when unused
		false,        // exclusive
		false,        // no-wait
		nil,          // arguments
	)
	if err != nil {
		log.Fatalf("Failed to declare the logs queue: %v", err)
		return config, err
	}

	// Creating the queue for export to the notifier
	notifierQueue, err := ch.QueueDeclare(
		"notifier_queue", // name
		true,             // durable
		false,            // delete when unused
		false,            // exclusive
		false,            // no-wait
		nil,              // arguments
	)
	if err != nil {
		log.Fatalf("Failed to declare the notifier queue: %v", err)
		return config, err
	}

	config.logsQueue = logsQueue
	config.notifierQueue = notifierQueue
	config.channel = ch
	config.conn = conn

	return config, nil
}
