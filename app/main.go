package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"time"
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

type Value struct {
	val    string
	expiry int64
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

func nextCrlfIdx(b []byte) int {
	for i, e := range b {
		if rune(e) == '\r' && i < len(b)-2 && rune(b[i+1]) == '\n' {
			return i
		}
	}

	return -1
}

func toBulkString(s string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len([]byte(s)), s)
}

func (server *Server) ServeForever() error {
	values := new(sync.Map)

	var wg sync.WaitGroup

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
				if len(reqBytes) == 0 {
					return
				}

				if rune(reqBytes[0]) != '*' {
					conn.Write([]byte("-Error\r\n"))
				}
				arrLenLastIdx := nextCrlfIdx(reqBytes)
				arrLen, _ := strconv.Atoi(string(reqBytes[1:arrLenLastIdx]))
				args := make([]string, arrLen)

				startIdx := arrLenLastIdx + 2
				for i := range arrLen {
					switch rune(reqBytes[startIdx]) {
					case '$':
						strLenLastIdx := nextCrlfIdx(reqBytes[startIdx+1:])
						strLen, _ := strconv.Atoi(string(reqBytes[startIdx+1 : startIdx+1+strLenLastIdx]))
						args[i] = string(reqBytes[startIdx+1+strLenLastIdx+2 : startIdx+1+strLenLastIdx+2+strLen])
						startIdx = startIdx + 1 + strLenLastIdx + 2 + strLen + 2
					}
				}

				switch args[0] {
				case "PING":
					_, err = conn.Write([]byte("+PONG\r\n"))
				case "ECHO":
					_, err = conn.Write([]byte(toBulkString(args[1])))
				case "SET":
					var expiry int64 = -1
					if len(args) == 5 {
						switch args[3] {
						case "EX":
							sec, _ := strconv.Atoi(args[4])
							expiry = time.Now().Add(time.Duration(sec) * time.Second).UnixMilli()
						case "PX":
							mili, _ := strconv.Atoi(args[4])
							expiry = time.Now().Add(time.Duration(mili) * time.Millisecond).UnixMilli()
						}
					}

					wg.Add(1)
					go func() {
						defer wg.Done()
						values.Store(args[1], &Value{args[2], expiry})
					}()
					_, err = conn.Write([]byte("+OK\r\n"))
				case "GET":
					rawValI, found := values.Load(args[1])
					if found {
						rawVal := rawValI.(*Value)
						if rawVal.expiry > time.Now().UnixMilli() || rawVal.expiry == -1 {
							_, err = conn.Write([]byte(toBulkString(rawVal.val)))
						} else {
							wg.Add(1)
							go func() {
								defer wg.Done()
								values.Delete(args[1])
							}()
							_, err = conn.Write([]byte("$-1\r\n"))
						}
					} else {
						_, err = conn.Write([]byte("$-1\r\n"))
					}
				default:
					_, err = conn.Write([]byte("+PONG\r\n"))
				}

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
