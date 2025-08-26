package main

import (
	"LG/internal/domain"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, relying on system environment variables")
	}

	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	apiAddr := os.Getenv("API_ADDR")

	if kafkaBrokers == "" || kafkaTopic == "" || apiAddr == "" {
		log.Fatal("missing required environment variables: KAFKA_BROKERS, KAFKA_TOPIC, API_ADDR")
	}

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{kafkaBrokers},
		Topic:    kafkaTopic,
		Balancer: &kafka.LeastBytes{},
	})
	defer writer.Close()

	http.HandleFunc("/logs", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "only POST allowed", http.StatusMethodNotAllowed)
			return
		}

		var logMsg domain.LogMessage
		if err := json.NewDecoder(r.Body).Decode(&logMsg); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}

		if logMsg.Timestamp.IsZero() {
			logMsg.Timestamp = time.Now()
		}

		data, err := json.Marshal(logMsg)
		if err != nil {
			http.Error(w, "encode error", http.StatusInternalServerError)
			return
		}

		err = writer.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(logMsg.Service),
				Value: data,
			})

		if err != nil {
			fmt.Println(err)
			http.Error(w, "kafka error", http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusAccepted)
	})

	log.Printf("API server running on %s", apiAddr)
	log.Fatal(http.ListenAndServe(apiAddr, nil))
}
