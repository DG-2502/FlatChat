package chat

import (
	"bufio"
	"net"
	"testing"
	"time"
)

func TestServerBroadcastsMessagesToAllClients(t *testing.T) {
	server, listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if err := server.Serve(listener); err != nil {
			t.Errorf("serve: %v", err)
		}
	}()

	first := dialTestClient(t, listener.Addr().String())
	defer first.Close()
	if _, err := first.Write([]byte("ready\n")); err != nil {
		t.Fatal(err)
	}
	if message := readTestMessage(t, first); message != "ready\n" {
		t.Fatalf("got %q, want %q", message, "ready\n")
	}

	second := dialTestClient(t, listener.Addr().String())
	defer second.Close()

	if _, err := second.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}

	for name, client := range map[string]net.Conn{"first": first, "second": second} {
		t.Run(name, func(t *testing.T) {
			message := readTestMessage(t, client)
			if message != "hello\n" {
				t.Fatalf("got %q, want %q", message, "hello\n")
			}
		})
	}
}

func readTestMessage(t *testing.T, client net.Conn) string {
	t.Helper()
	if err := client.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	message, err := bufio.NewReader(client).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func dialTestClient(t *testing.T, address string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}
