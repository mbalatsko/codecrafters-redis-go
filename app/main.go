package main

import (
	"io"
	"log"
	"net"
	"os"
)

func ReadAll(conn net.Conn) ([]byte, error) {
	const buffSize = 512
	b := make([]byte, 0, buffSize)
	for {
		n, err := conn.Read(b[len(b):cap(b)])
		b = b[:len(b)+n]
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return b, err
		}

		if len(b) == cap(b) {
			// Add more capacity (let append pick how much).
			b = append(b, 0)[:len(b)]
		}

		if n < buffSize {
			return b, nil
		}
	}
}

type Server struct {
	Addr     string
	Listener net.Listener
}

func newServer(addr string) *Server {
	return &Server{
		Addr: addr,
	}
}

func (server *Server) Start() error {
	l, err := net.Listen("tcp", server.Addr)
	if err != nil {
		log.Fatal("Failed to bind to port")
		return err
	}
	server.Listener = l
	log.Printf("Started TCP server on %s\n", l.Addr().String())
	return nil
}

func (server *Server) ServeForever() error {
	for {
		conn, err := server.Listener.Accept()
		if err != nil {
			log.Fatal("Error accepting connection: ", err.Error())
			continue
		}
		log.Printf("Connection received from %s\n", conn.RemoteAddr())

		go func() {
			defer conn.Close()

			for {
				reqBytes, err := ReadAll(conn)
				if err != nil {
					log.Println("Error reading from connection: ", err.Error())
					return
				}

                log.Println(string(reqBytes))

				_, err = conn.Write([]byte("+PONG\r\n"))
				if err != nil {
					log.Println("Error writing to connection: ", err.Error())
					return
				}
			}
		}()
	}
}

func main() {
	addr := "0.0.0.0:6379"

	server := newServer(addr)

	err := server.Start()
	if err != nil {
		os.Exit(1)
	}

	err = server.ServeForever()
	if err != nil {
		os.Exit(1)
	}
}
