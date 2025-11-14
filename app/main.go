package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
)

var (
	ErrUnknownCommand              = errors.New("unknown command")
	ErrInvalidArgsNumber           = errors.New("invalid number of arguments")
	ErrInvalidCommandArg           = errors.New("invalid command argument")
	ErrInvalidArg                  = errors.New("invalid argument")
	ErrInvalidType                 = errors.New("invalid type")
	ErrNestedTransactionNotAllowed = errors.New("ERR MULTI calls can not be nested")
	ErrBlockingOperationNotAllowed = errors.New("ERR blocking operations are not allowed in TX")
	ErrExecNoMulti                 = errors.New("ERR EXEC without MULTI")
	ErrDiscardNoMulti              = errors.New("ERR DISCARD without MULTI")

	ErrInvalidReplicationMessage = errors.New("invalid replication message")

	TypeNone   = "none"
	TypeString = "string"
	TypeInt    = "int"
	TypeArray  = "array"
	TypeStream = "stream"

	RoleMaster = "master"
	RoleSlave  = "slave"

	MasterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"

	EmptyRdbHex = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"
)

type Server struct {
	Addr             string
	Port             int
	Role             string
	Listener         net.Listener
	MasterConnection *net.Conn
}

func newServer(addr string, port int, role string) *Server {
	return &Server{
		Addr: addr,
		Port: port,
		Role: role,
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

func (server *Server) ConnectToMaster(addr string) error {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	server.MasterConnection = &conn
	r := bufio.NewReaderSize(conn, 32*1024)

	_, err = conn.Write([]byte(Resp3Array{Resp3BulkString("PING")}.Resp3String()))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}
	resp, err := readSimpleStringResponse(r)
	if err != nil || resp != "PONG" {
		return err
	}

	_, err = conn.Write([]byte(
		Resp3Array{Resp3BulkString("REPLCONF"), Resp3BulkString("listening-port"), Resp3BulkString(fmt.Sprintf("%d", server.Port))}.Resp3String(),
	))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}

	resp, err = readSimpleStringResponse(r)
	if err != nil || resp != "OK" {
		return err
	}

	_, err = conn.Write([]byte(
		Resp3Array{Resp3BulkString("REPLCONF"), Resp3BulkString("capa"), Resp3BulkString("psync2")}.Resp3String(),
	))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}
	resp, err = readSimpleStringResponse(r)
	if err != nil || resp != "OK" {
		return err
	}

	_, err = conn.Write([]byte(
		Resp3Array{Resp3BulkString("PSYNC"), Resp3BulkString("?"), Resp3BulkString("-1")}.Resp3String(),
	))
	if err != nil {
		log.Println("Error writing to connection: ", err.Error())
		return err
	}
	_, err = readSimpleStringResponse(r)
	if err != nil {
		return err
	}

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

type PingCommand struct {
	args []string
}

func (c PingCommand) Execute() Resp3 {
	if len(c.args) != 0 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}
	return Resp3SimpleString("PONG")
}

type EchoCommand struct {
	args []string
}

func (c EchoCommand) Execute() Resp3 {
	if len(c.args) != 1 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}
	return Resp3BulkString(c.args[0])
}

type TypeCommand struct {
	args        []string
	typeMapping *sync.Map
}

func (c TypeCommand) Execute() Resp3 {
	if len(c.args) != 1 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	key := c.args[0]
	tI, ok := c.typeMapping.Load(key)
	if !ok {
		return Resp3SimpleString(TypeNone)
	}
	return Resp3SimpleString(tI.(string))
}

type InfoCommand struct {
	args []string
	role string
}

func (c InfoCommand) Execute() Resp3 {
	if len(c.args) != 1 && c.args[0] != "replication" {
		return Resp3SimpleError{ErrInvalidArg}
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("role:%s\n", c.role))
	sb.WriteString(fmt.Sprintf("master_replid:%s", MasterReplId))
	sb.WriteString("master_repl_offset:0")

	return Resp3BulkString(sb.String())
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
				switch strings.ToUpper(args[0]) {
				case "PING":
					resp = queueOrExecute(PingCommand{args[1:]})
				case "ECHO":
					resp = queueOrExecute(EchoCommand{args[1:]})
				case "REPLCONF":
					switch prevCommand.(type) {
					case PingCommand:
						err = SyncWithReplica(&conn)
					default:
						resp = Resp3SimpleError{ErrInvalidReplicationMessage}
					}
				case "SET":
					resp = queueOrExecute(SetCommand{args[1:], kvStore, typeMapping})
				case "GET":
					resp = queueOrExecute(GetCommand{args[1:], kvStore, typeMapping})
				case "INCR":
					resp = queueOrExecute(IncrCommand{args[1:], kvStore, typeMapping})
				case "RPUSH":
					resp = queueOrExecute(RPushCommand{args[1:], lStore, typeMapping})
				case "LPUSH":
					resp = queueOrExecute(LPushCommand{args[1:], lStore, typeMapping})
				case "BLPOP":
					if transaction == nil {
						resp = BLPopCommand{args[1:], lStore, typeMapping}.Execute()
					} else {
						resp = Resp3SimpleError{ErrBlockingOperationNotAllowed}
					}
				case "LPOP":
					resp = queueOrExecute(LPopCommand{args[1:], lStore, typeMapping})
				case "LRANGE":
					resp = queueOrExecute(LRangeCommand{args[1:], lStore, typeMapping})
				case "LLEN":
					resp = queueOrExecute(LLenCommand{args[1:], lStore, typeMapping})
				case "XADD":
					resp = queueOrExecute(XAddCommand{args[1:], streamStore, typeMapping})
				case "XRANGE":
					resp = queueOrExecute(XRangeCommand{args[1:], streamStore, typeMapping})
				case "XREAD":
					if len(args) >= 2 {
						switch strings.ToUpper(args[1]) {
						case "STREAMS":
							resp = queueOrExecute(XReadCommand{args[2:], streamStore, typeMapping})
						case "BLOCK":
							if transaction == nil {
								resp = XReadBlockCommand{args[2:], streamStore, typeMapping}.Execute()
							} else {
								resp = Resp3SimpleError{ErrBlockingOperationNotAllowed}
							}
						default:
							resp = Resp3SimpleError{ErrUnknownCommand}
						}
					} else {
						resp = Resp3SimpleError{ErrInvalidArgsNumber}
					}
				case "TYPE":
					resp = queueOrExecute(TypeCommand{args[1:], typeMapping})
				case "MULTI":
					if transaction != nil {
						resp = Resp3SimpleError{ErrNestedTransactionNotAllowed}
					} else {
						transaction = make([]Command, 0)
						resp = OkResp
					}
				case "EXEC":
					if transaction == nil {
						resp = Resp3SimpleError{ErrExecNoMulti}
					} else {
						respArr := Resp3Array{}
						for _, c := range transaction {
							respArr = append(respArr, c.Execute())
						}
						resp = respArr
						transaction = nil
					}
				case "DISCARD":
					if transaction == nil {
						resp = Resp3SimpleError{ErrDiscardNoMulti}
					} else {
						transaction = nil
						resp = OkResp
					}
				case "INFO":
					resp = queueOrExecute(InfoCommand{args[1:], server.Role})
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
	portPtr := flag.Int("port", 6379, "server port number")
	var replicaOf string
	flag.StringVar(&replicaOf, "replicaof", "", "address of master node")
	flag.Parse()

	addr := fmt.Sprintf("0.0.0.0:%d", *portPtr)

	role := RoleMaster
	if replicaOf != "" {
		role = RoleSlave
	}
	server := newServer(addr, *portPtr, role)

	if role == RoleSlave {
		err := server.ConnectToMaster(strings.ReplaceAll(replicaOf, " ", ":"))
		if err != nil {
			log.Println("Failed to connect to master")
			os.Exit(1)
		}
	}

	err := server.Start()
	if err != nil {
		os.Exit(1)
	}

	err = server.ServeForever()
	if err != nil {
		os.Exit(1)
	}
}
