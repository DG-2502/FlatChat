package main

import (
	"log"
	"os"

	"FlatChat/internal/chat"
)

func main() {
	if err := chat.RunClient("localhost:9000", os.Stdin, os.Stdout); err != nil {
		log.Fatal(err)
	}
}
