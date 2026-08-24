package main

import (
	"bytes"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main () {
	fmt.Println("Starting log alerts service...")

	// Configuring RabbitMQ
	config, err := configureRabbitMQ()
	if err != nil {
		log.Fatalf("Failed to configure RabbitMQ: %v", err)
	}

	// Closing the connection and channel when the program ends
	defer config.conn.Close()
	defer config.channel.Close()

	fmt.Println("RabbitMQ configured successfully")

	silenceConfig:= getSilenceConfig()
	webhookURL := os.Getenv("WEBHOOK_URL")
	if webhookURL == "" {
		log.Fatalf("WEBHOOK_URL environment variable is not set.")
	}

	fmt.Printf("Using silence time variable: %ds\n", silenceConfig)
	fmt.Println("Using webhook URL: ", webhookURL)

	alerts, err := config.channel.Consume(
		config.queue.Name, // queue
		"",                 // consumer
		true,               // auto-ack
		false,              // exclusive
		false,              // no-local
		false,              // no-wait
		nil,                // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer: %v", err)
	}

	fmt.Println("Waiting for alerts...")

	var lastAlertTime int64 = 0

	for d := range alerts {
		// Message received from log filter in format "ALERT <minuto> <contagem> <limite> <rota_top>"
		line := string(d.Body)

		parts := strings.Split(line, " ")
		if len(parts) != 5 || parts[0] != "ALERT" {
			log.Printf("Invalid message format: %s", line)
			continue
		}

		timeNow := time.Now().Unix()
		// Check if we are still in the silence period
		if (timeNow - lastAlertTime) < int64(silenceConfig) {
			log.Printf("Alert received but still in silence period. Skipping alert: %s", line)
			continue
		}

		//Extracting the alert details
		minute  := parts[1]
		count   := parts[2]
		limit   := parts[3]
		topPath := parts[4]

		//Creating alert message
		alertMessage := fmt.Sprintf("[ALERTA DE ERRO 500] %s erros detectadors no minuto %s (limite configurado: %s). Rota mais afetada: %s", count, minute, limit, topPath)

		//Sending test webhook to the configured URL (this could be a Slack webhook, for example)
		err := sendWebhook(webhookURL, alertMessage)
		if err != nil {
			log.Printf("Failed to send webhook: %v", err)
			continue
		}
		
		lastAlertTime = timeNow
		log.Println("Alert sent successfully: ", alertMessage)
	}
}

func sendWebhook(webhookURL string, message string) error {
	payload := fmt.Sprintf(`{"text": "%s"}`, message)
	r, err := http.Post(webhookURL, "application/json", bytes.NewBuffer([]byte(payload)))
	if err != nil {
		return err
	}
	defer r.Body.Close()

	if r.StatusCode != http.StatusOK && r.StatusCode != http.StatusCreated {
		return fmt.Errorf("unexpected status code: %d", r.StatusCode)
	}
	return nil
}

func getSilenceConfig() int {
	silenceTime := os.Getenv("SILENCE_TIME")
	if silenceTime == "" {
		log.Println("SILENCE_TIME environment variable is not set. Using default value of 300s.")
		silenceTime = "300"
	}
	val, err := strconv.Atoi(silenceTime)
	if err != nil {
		log.Fatalf("Failed to convert SILENCE_TIME to integer using default value of 300s: %v", err)
	}
	return val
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
		"notifier_queue", // name
		true,             // durable
		false,      	  // delete when unused
		false,        	  // exclusive
		false,        	  // no-wait
		nil,          	  // arguments
	)
	if err != nil {
		log.Fatalf("Failed to declare a queue: %v", err)
	}

	config.queue = q
	config.channel = ch
	config.conn = conn

	return config, nil
}