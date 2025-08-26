package main

import (
	"LG/internal/domain"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

var (
	ctx = context.Background()
	rdb *redis.Client
)

func getEnvOrPanic(key string) string {
	val := os.Getenv(key)
	if val == "" {
		log.Fatalf("Environment variable %s is not set", key)
	}
	return val
}

func getLogsHandler(w http.ResponseWriter, r *http.Request) {
	values, err := rdb.LRange(ctx, "latest_logs", 0, 9).Result()
	if err != nil {
		http.Error(w, "failed to fetch logs", http.StatusInternalServerError)
		return
	}

	var logs []domain.LogMessage
	for _, v := range values {
		var msg domain.LogMessage
		if err := json.Unmarshal([]byte(v), &msg); err == nil {
			logs = append(logs, msg)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(logs)
}

func main() {

	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, relying on system environment variables")
	}

	topic := getEnvOrPanic("KAFKA_TOPIC")
	broker := getEnvOrPanic("KAFKA_ADDR")

	pgHost := getEnvOrPanic("POSTGRES_HOST")
	pgPort := getEnvOrPanic("POSTGRES_PORT")
	pgUser := getEnvOrPanic("POSTGRES_USER")
	pgPass := getEnvOrPanic("POSTGRES_PASSWORD")
	pgDB := getEnvOrPanic("POSTGRES_DB")

	redisAddr := getEnvOrPanic("REDIS_ADDR")
	httpPort := getEnvOrPanic("HTTP_PORT")

	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		pgHost, pgPort, pgUser, pgPass, pgDB)
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	rdb = redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	defer rdb.Close()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: "log-consumer-group",
	})
	defer reader.Close()

	go func() {
		http.HandleFunc("/getlogs", getLogsHandler)
		addr := fmt.Sprintf(":%s", httpPort)
		fmt.Println("HTTP server started on", addr)
		log.Fatal(http.ListenAndServe(addr, nil))
	}()

	log.Println("Consumer started...")

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		var logMsg domain.LogMessage
		if err := json.Unmarshal(m.Value, &logMsg); err != nil {
			log.Println("Failed to parse JSON:", err)
			continue
		}

		_, err = db.Exec(
			"INSERT INTO logs (service, level, message, timestamp) VALUES ($1, $2, $3, $4)",
			logMsg.Service, logMsg.Level, logMsg.Message, logMsg.Timestamp,
		)
		if err != nil {
			log.Println("Failed to insert into Postgres:", err)
		}

		data, _ := json.Marshal(logMsg)
		rdb.LPush(ctx, "latest_logs", data)
		rdb.LTrim(ctx, "latest_logs", 0, 9)

		fmt.Printf("[%s] %s: %s\n",
			logMsg.Timestamp.Format(time.DateTime),
			logMsg.Service,
			logMsg.Message,
		)
	}
}
