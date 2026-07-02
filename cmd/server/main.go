package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

type Server struct {
	store   *kv.Store
	wal     *wal.WAL
	writeMu sync.Mutex
}

func main() {
	server := &Server{
		store: kv.NewStore(),
		wal:   wal.NewWAL("data/wal.log"),
	}

	if err := server.recoverStore(); err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", "localhost:8080")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	fmt.Println("Server is listening on port 8080")

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("accept error:", err)
			continue
		}

		go server.handleConnection(conn)
	}
}

func (s *Server) executeCommand(record string) (string, error) {
	parts := strings.Fields(record)

	if len(parts) == 0 {
		return "", fmt.Errorf("record is empty")
	}

	switch strings.ToUpper(parts[0]) {
	case "PUT":
		if len(parts) != 3 {
			return "", fmt.Errorf("usage: PUT key value")
		}

		s.writeMu.Lock()
		defer s.writeMu.Unlock()

		if err := s.wal.Append(record); err != nil {
			return "", err
		}
		s.store.Put(parts[1], parts[2])
		return "OK", nil

	case "GET":
		if len(parts) != 2 {
			return "", fmt.Errorf("usage: GET key")
		}
		value, ok := s.store.Get(parts[1])
		if !ok {
			return "NOT_FOUND", nil
		}
		return value, nil

	case "DELETE":
		if len(parts) != 2 {
			return "", fmt.Errorf("usage: DELETE key")
		}

		s.writeMu.Lock()
		defer s.writeMu.Unlock()

		if err := s.wal.Append(record); err != nil {
			return "", err
		}
		s.store.Delete(parts[1])
		return "OK", nil

	default:
		return "", fmt.Errorf("unknown command")
	}
}

func (s *Server) applyRecoveredRecord(record string) error {
	parts := strings.Fields(record)

	if len(parts) == 0 {
		return nil
	}

	switch strings.ToUpper(parts[0]) {
	case "PUT":
		if len(parts) != 3 {
			return fmt.Errorf("invalid WAL PUT record: %q", record)
		}
		s.store.Put(parts[1], parts[2])
		return nil

	case "DELETE":
		if len(parts) != 2 {
			return fmt.Errorf("invalid WAL DELETE record: %q", record)
		}
		s.store.Delete(parts[1])
		return nil
	default:
		return fmt.Errorf("unknown WAL command: %q", record)
	}
}

func (s *Server) recoverStore() error {
	records, err := s.wal.Replay()
	if err != nil {
		return err
	}
	for _, record := range records {
		if err := s.applyRecoveredRecord(record); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	scanner := bufio.NewScanner(conn)

	for scanner.Scan() {
		line := scanner.Text()

		resp, err := s.executeCommand(line)
		if err != nil {
			if !s.writeResponse(conn, "ERROR "+err.Error()) {
				return
			}
			continue
		}
		if !s.writeResponse(conn, resp) {
			return
		}
	}
	if err := scanner.Err(); err != nil {
		log.Println("connection read error: ", err)
	}
}

func (s *Server) writeResponse(conn net.Conn, resp string) bool {
	if _, err := conn.Write([]byte(resp + "\n")); err != nil {
		log.Println("connection write error: ", err)
		return false
	}
	return true
}
