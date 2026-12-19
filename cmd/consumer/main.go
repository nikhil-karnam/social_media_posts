package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"twitter_clone/connections"
	"twitter_clone/functionality"

	"github.com/segmentio/kafka-go"
)

func main() {
	//if this is in connections, any program that loads connections will count as a consumer. hence keep in consumer file only.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: strings.Split(os.Getenv("KAFKA_ADDRS"), ","),
		Topic:   os.Getenv("KAFKA_TOPIC"),
		GroupID: os.Getenv("KAFKA_GROUP"),
		CommitInterval: time.Second,
	})
	defer reader.Close()

	for {
		//fetch works on the next mail without moving the kafka checkpoint
		msg, _ := reader.FetchMessage(connections.Ctx)

		var mail connections.Mail
		//unmarshal just to find the followers to send the mail to
		json.Unmarshal(msg.Value, &mail)

		pipe := connections.Redis.Pipeline()
		for i, follower := range functionality.GetFollowers(mail.User) {
			pipe.RPush(connections.Ctx, "mailbox:"+follower, msg.Value)
			pipe.LTrim(connections.Ctx, "mailbox:"+follower, -200, -1)
			// send every 10,000 followers so a celebrity's millions of writes don't all sit in memory at once
			if (i+1)%10000 == 0 {
				if _, err := pipe.Exec(connections.Ctx); err != nil {
					return
				}
			}
		}

		if _, err := pipe.Exec(connections.Ctx); err != nil {
			//redis is down: quit without moving the checkpoint so the mail gets redelivered
			return
		}

		//time it after the writes landed, so it counts the whole delivery
		fmt.Println(time.Since(msg.Time))

		//only move the checkpoint once every mailbox got the tweet
		reader.CommitMessages(connections.Ctx, msg)
	}
}