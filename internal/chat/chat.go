package chat

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

type Server struct {
	mu      sync.Mutex
	clients map[net.Conn]struct{}
}

func Listen(address string) (*Server, net.Listener, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, nil, err
	}

	return &Server{clients: make(map[net.Conn]struct{})}, listener, nil
}

func (s *Server) Serve(listener net.Listener) error {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go s.handle(conn)
	}
}

func (s *Server) handle(conn net.Conn) {
	defer func() {
		s.remove(conn)
		conn.Close()
	}()

	s.mu.Lock()
	s.clients[conn] = struct{}{}
	s.mu.Unlock()

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		s.broadcast(scanner.Text())
	}
}

func (s *Server) broadcast(message string) {
	s.mu.Lock()
	clients := make([]net.Conn, 0, len(s.clients))
	for conn := range s.clients {
		clients = append(clients, conn)
	}
	s.mu.Unlock()

	for _, conn := range clients {
		if _, err := fmt.Fprintln(conn, message); err != nil {
			s.remove(conn)
			conn.Close()
		}
	}
}

func (s *Server) remove(conn net.Conn) {
	s.mu.Lock()
	delete(s.clients, conn)
	s.mu.Unlock()
}

func RunClient(address string, input io.Reader, output io.Writer) error {
	conn, err := net.Dial("tcp", address)
	if err != nil {
		return err
	}
	defer conn.Close()

	go func() {
		scanner := bufio.NewScanner(input)
		for scanner.Scan() {
			if _, err := fmt.Fprintln(conn, scanner.Text()); err != nil {
				return
			}
		}
		if tcpConn, ok := conn.(*net.TCPConn); ok {
			tcpConn.CloseWrite()
		}
	}()

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		if _, err := fmt.Fprintln(output, scanner.Text()); err != nil {
			return err
		}
	}
	return scanner.Err()
}
