package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
)

func main() {
	// go run cmd/client/main.go PUT x 10
	args := os.Args[1:]
	if err := validateCommand(args); err != nil {
		log.Fatal(err)
	}

	conn, err := net.Dial("tcp", "localhost:8080")
	if err != nil {
		log.Fatal("failed to connect to server: ", err)
	}
	defer conn.Close()

	command := strings.Join(args, " ") + "\n"
	_, err = conn.Write([]byte(command))
	if err != nil {
		log.Fatal("failed to send command: ", err)
	}

	reader := bufio.NewReader(conn)

	resp, err := reader.ReadString('\n')
	if err != nil {
		log.Fatal("failed to read response: ", err)
	}
	fmt.Print(resp)
}

func validateCommand(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: client PUT key value | GET key | DELETE key")
	}

	switch strings.ToUpper(args[0]) {
	case "PUT":
		if len(args) != 3 {
			return fmt.Errorf("usage: client PUT key value")
		}
	case "GET":
		if len(args) != 2 {
			return fmt.Errorf("usage: client GET key")
		}
	case "DELETE":
		if len(args) != 2 {
			return fmt.Errorf("usage: client DELETE key")
		}
	default:
		return fmt.Errorf("unknown command: %s", args[0])
	}
	return nil
}
