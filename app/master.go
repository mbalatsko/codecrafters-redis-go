package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
)

type ServerStore struct {
	TypeMapping *sync.Map
	KVStore *sync.Map
	LStore *LStore
	StreamStore *StreamStore
}

type Server struct {
	Addr             string
	Port             int
	Listener         net.Listener
	ReplicaConnections []*net.Conn
	ServerStore *ServerStore
}

func newServer(addr string, port int) *Server {
	return &Server{
		Addr: addr,
		Port: port,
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

func (s *Server) InitDataStore() {
	s.ServerStore = &ServerStore{
		TypeMapping: new(sync.Map),
		KVStore: new(sync.Map),
		LStore: newLStore(),
		StreamStore: newStreamStore(),
	}
}

func SyncWithReplica(conn *net.Conn) error {
	_, err := (*conn).Write([]byte(
		Resp3SimpleString("OK").Resp3String(),
	))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}

	r := bufio.NewReaderSize(*conn, 32*1024)
	args, err := readRequest(r)
	if err != nil {
		log.Println("Error reading from connection: ", err.Error())
		return err
	}
	if len(args) == 0 || args[0] != "REPLCONF" {
		return ErrInvalidReplicationMessage
	}

	_, err = (*conn).Write([]byte(
		Resp3SimpleString("OK").Resp3String(),
	))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}

	args, err = readRequest(r)
	if err != nil {
		log.Println("Error reading from connection: ", err.Error())
		return err
	}
	if len(args) == 0 || args[0] != "PSYNC" {
		return ErrInvalidReplicationMessage
	}

	_, err = (*conn).Write([]byte(
		Resp3SimpleString(fmt.Sprintf("FULLRESYNC %s 0", MasterReplId)).Resp3String(),
	))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}

	data, _ := rdbHexToResp3(EmptyRdbHex)
	_, err = (*conn).Write(data)
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}

	return nil
}

func ProcessReadCommand(c string, args []string, serverStore *ServerStore) (Command, bool) {
	switch strings.ToUpper(c) {
	case "PING":
		return PingCommand{args[1:]}, true
	case "ECHO":
		return EchoCommand{args[1:]}, true
	case "GET":
		return GetCommand{args[1:], serverStore.KVStore, serverStore.TypeMapping}, true
	case "LRANGE":
		return LRangeCommand{args[1:], serverStore.LStore, serverStore.TypeMapping}, true
	case "LLEN":
		return LLenCommand{args[1:], serverStore.LStore, serverStore.TypeMapping}, true
	case "TYPE":
		return TypeCommand{args[1:], serverStore.TypeMapping}, true
	case "XRANGE":
		return XRangeCommand{args[1:], serverStore.StreamStore, serverStore.TypeMapping}, true
	case "XREAD":
		if len(args) >= 2 {
			switch strings.ToUpper(args[1]) {
			case "STREAMS":
				return XReadCommand{args[2:], serverStore.StreamStore, serverStore.TypeMapping}, true
			case "BLOCK":
				return XReadBlockCommand{args[2:], serverStore.StreamStore, serverStore.TypeMapping}, true // TODO: Not allowed in TX
			default:
				return nil, false
			}
		} else {
			return nil, false
		}
	case "INFO":
		return InfoCommand{args[1:], MasterReplId, MasterReplId}, true
	}
	return nil, false
}

func ProcessWriteCommand(c string, args []string, serverStore *ServerStore) (Command, bool) {
	switch strings.ToUpper(c) {
	case "SET":
		return SetCommand{args[1:], serverStore.KVStore, serverStore.TypeMapping}, true
	case "INCR":
		return IncrCommand{args[1:], serverStore.KVStore, serverStore.TypeMapping}, true
	case "RPUSH":
		return RPushCommand{args[1:], serverStore.LStore, serverStore.TypeMapping}, true
	case "LPUSH":
		return LPushCommand{args[1:], serverStore.LStore, serverStore.TypeMapping}, true
	case "BLPOP":
		return BLPopCommand{args[1:], serverStore.LStore, serverStore.TypeMapping}, true // TODO: Not allowed in TX
	case "LPOP":
		return LPopCommand{args[1:], serverStore.LStore, serverStore.TypeMapping}, true
	case "XADD":
		return XAddCommand{args[1:], serverStore.StreamStore, serverStore.TypeMapping}, true
	}
	return nil, false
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

			var prevCommand Command
			var transaction []Command = nil

			queueOrExecute := func(c Command) Resp3 {
				if transaction != nil {
					transaction = append(transaction, c)
					return QueuedResp
				}
				prevCommand = c
				return c.Execute()
			}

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

				
				// switch strings.ToUpper(args[0]) {
				// case "REPLCONF":
				// 	switch prevCommand.(type) {
				// 	case PingCommand:
				// 		err = SyncWithReplica(&conn)
				// 	default:
				// 		resp = Resp3SimpleError{ErrInvalidReplicationMessage}
				// 	}
				// case "MULTI":
				// 	if transaction != nil {
				// 		resp = Resp3SimpleError{ErrNestedTransactionNotAllowed}
				// 	} else {
				// 		transaction = make([]Command, 0)
				// 		resp = OkResp
				// 	}
				// case "EXEC":
				// 	if transaction == nil {
				// 		resp = Resp3SimpleError{ErrExecNoMulti}
				// 	} else {
				// 		respArr := Resp3Array{}
				// 		for _, c := range transaction {
				// 			respArr = append(respArr, c.Execute())
				// 		}
				// 		resp = respArr
				// 		transaction = nil
				// 	}
				// case "DISCARD":
				// 	if transaction == nil {
				// 		resp = Resp3SimpleError{ErrDiscardNoMulti}
				// 	} else {
				// 		transaction = nil
				// 		resp = OkResp
				// 	}
				// default:
				// 	resp = Resp3SimpleError{ErrUnknownCommand}
				// }

				_, err = conn.Write([]byte(resp.Resp3String()))
				if err != nil {
					log.Println("Error writing to connection: ", err.Error())
					return
				}
			}
		}()
	}
}
