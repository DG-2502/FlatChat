package main

import (
	"log"

	"FlatChat/internal/chat"
)

func main() {
	server, listener, err := chat.Listen(":9000")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	log.Println("listening on :9000")
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
