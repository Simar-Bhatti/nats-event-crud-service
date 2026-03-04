package main

import (
	"log"

	"github.com/nats-io/nats.go"
)

func main() {

	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}

	nc.Subscribe("user.created", func(m *nats.Msg) {
		log.Println("Received event user.created:", string(m.Data))
	})

	nc.Subscribe("user.updated", func(m *nats.Msg) {
		log.Println("Received event user.updated:", string(m.Data))
	})

	nc.Subscribe("user.deleted", func(m *nats.Msg) {
		log.Println("Received event user.deleted:", string(m.Data))
	})

	log.Println("Worker listening for events...")

	select {}
}
