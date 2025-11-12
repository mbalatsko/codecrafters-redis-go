package main

import (
	"bufio"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
)

var (
	ErrUnknownCommand    = errors.New("unknown command")
	ErrInvalidArgsNumber = errors.New("invalid number of arguments")
	ErrInvalidCommandArg = errors.New("invalid command argument")
	ErrInvalidArg        = errors.New("invalid argument")
	ErrInvalidType       = errors.New("invalid type")

	TypeNone   = "none"
	TypeString = "string"
	TypeInt    = "int"
	TypeArray  = "array"
	TypeStream = "stream"
)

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

func isTypeAllowedForKey(t string, k string, typeMapping *sync.Map) bool {
	actualI, found := typeMapping.Load(k)
	if !found {
		return true
	}
	actual := actualI.(string)
	return t == actual || (t == TypeString && actual == TypeInt)
}

func storeKeyType(k string, t string, typeMapping *sync.Map) {
	typeMapping.Store(k, t)
}

func deleteKeyType(k string, typeMapping *sync.Map) {
	typeMapping.Delete(k)
}

func handlePing(args []string) Resp3 {
	if len(args) != 0 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}
	return Resp3SimpleString("PONG")
}

func handleEcho(args []string) Resp3 {
	if len(args) != 1 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}
	return Resp3BulkString(args[0])
}

func handleType(args []string, typeMapping *sync.Map) Resp3 {
	if len(args) != 1 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	key := args[0]
	tI, ok := typeMapping.Load(key)
	if !ok {
		return Resp3SimpleString(TypeNone)
	}
	return Resp3SimpleString(tI.(string))
}

func (server *Server) ServeForever() error {
	typeMapping := new(sync.Map)

	kvStore := new(sync.Map)
	lStore := newLStore()
	streamStore := newStreamStore()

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
				r := bufio.NewReaderSize(conn, 32*1024)
				args, err := readRequest(r)
				if err != nil {
					if errors.Is(err, io.EOF) {
						return
					}

					_, err = conn.Write([]byte(Resp3SimpleError{err}.Resp3String()))
					if err != nil {
						log.Println("Error writing to connection: ", err.Error())
						return
					}
					continue
				}

				var resp Resp3
				switch strings.ToUpper(args[0]) {
				case "PING":
					resp = handlePing(args[1:])
				case "ECHO":
					resp = handleEcho(args[1:])
				case "SET":
					resp = handleSet(args[1:], kvStore, typeMapping)
				case "GET":
					resp = handleGet(args[1:], kvStore, typeMapping)
				case "INCR":
					resp = handleIncr(args[1:], kvStore, typeMapping)
				case "RPUSH":
					resp = handleRpush(args[1:], lStore, typeMapping)
				case "LPUSH":
					resp = handleLpush(args[1:], lStore, typeMapping)
				case "BLPOP":
					resp = handleBlpop(args[1:], lStore, typeMapping)
				case "LPOP":
					resp = handleLpop(args[1:], lStore, typeMapping)
				case "LRANGE":
					resp = handleLrange(args[1:], lStore, typeMapping)
				case "LLEN":
					resp = handleLlen(args[1:], lStore, typeMapping)
				case "XADD":
					resp = handleXadd(args[1:], streamStore, typeMapping)
				case "XRANGE":
					resp = handleXrange(args[1:], streamStore, typeMapping)
				case "XREAD":
					if len(args) >= 2 {
						switch strings.ToUpper(args[1]) {
						case "STREAMS":
							resp = handleXread(args[2:], streamStore, typeMapping)
						case "BLOCK":
							resp = handleXreadBlock(args[2:], streamStore, typeMapping)
						default:
							resp = Resp3SimpleError{ErrUnknownCommand}
						}
					} else {
						resp = Resp3SimpleError{ErrInvalidArgsNumber}
					}
				case "TYPE":
					resp = handleType(args[1:], typeMapping)
				default:
					resp = Resp3SimpleError{ErrUnknownCommand}
				}

				_, err = conn.Write([]byte(resp.Resp3String()))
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
