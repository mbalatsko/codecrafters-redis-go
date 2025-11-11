package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrUnknownCommand    = errors.New("unknown command")
	ErrInvalidArgsNumber = errors.New("invalid number of arguments")
	ErrInvalidCommandArg = errors.New("invalid command argument")
	ErrInvalidArg        = errors.New("invalid argument")
	ErrInvalidType       = errors.New("invalid type")
	ErrZeroStreamId      = errors.New("ERR The ID specified in XADD must be greater than 0-0")
	ErrInvalidStreamId   = errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")

	NullBulkString = "$-1\r\n"
	NullArray      = "*-1\r\n"
	OkResp         = "+OK\r\n"

	TypeNone   = "none"
	TypeString = "string"
	TypeArray  = "array"
	TypeStream = "stream"
)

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

func toBulkStringResp(s string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len([]byte(s)), s)
}

func toIntegerResp(i int) string {
	return fmt.Sprintf(":%d\r\n", i)
}

func toArrayResp(s []string) string {
	resp := fmt.Sprintf("*%d\r\n", len(s))
	for i := range s {
		resp = fmt.Sprintf("%s%s", resp, toBulkStringResp(s[i]))
	}
	return resp
}

func toSimpleString(s string) string {
	return fmt.Sprintf("+%s\r\n", s)
}

func sendErrorResponse(conn *net.Conn, err error) error {
	_, err = (*conn).Write([]byte(fmt.Sprintf("-%s\r\n", err.Error())))
	return err
}

func isTypeAllowedForKey(t string, k string, typeMapping *sync.Map) bool {
	actualI, found := typeMapping.Load(k)
	if !found {
		return true
	}
	actual := actualI.(string)
	return t == actual
}

func storeKeyType(k string, t string, typeMapping *sync.Map) {
	typeMapping.Store(k, t)
}

func deleteKeyType(k string, typeMapping *sync.Map) {
	typeMapping.Delete(k)
}

func handlePing(conn *net.Conn, args []string) error {
	if len(args) != 0 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	_, err := (*conn).Write([]byte("+PONG\r\n"))
	return err
}

func handleEcho(conn *net.Conn, args []string) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	_, err := (*conn).Write([]byte(toBulkStringResp(args[0])))
	return err
}

func handleSet(conn *net.Conn, args []string, kvStore *sync.Map, typeMapping *sync.Map) error {
	if len(args) != 2 && len(args) != 4 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	key := args[0]
	if !isTypeAllowedForKey(TypeString, key, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	var expiry int64 = -1
	if len(args) == 4 {
		switch strings.ToUpper(args[2]) {
		case "EX":
			sec, err := strconv.Atoi(args[3])
			if err != nil {
				err = sendErrorResponse(conn, ErrInvalidArg)
				return err
			}
			expiry = time.Now().Add(time.Duration(sec) * time.Second).UnixMilli()
		case "PX":
			mili, err := strconv.Atoi(args[3])
			if err != nil {
				err = sendErrorResponse(conn, ErrInvalidArg)
				return err
			}
			expiry = time.Now().Add(time.Duration(mili) * time.Millisecond).UnixMilli()
		default:
			err := sendErrorResponse(conn, ErrInvalidCommandArg)
			return err
		}
	}

	kvStore.Store(key, &Value{args[1], expiry})
	storeKeyType(key, TypeString, typeMapping)
	_, err := (*conn).Write([]byte(OkResp))
	return err
}

func handleGet(conn *net.Conn, args []string, kvStore *sync.Map, typeMapping *sync.Map) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	key := args[0]
	if !isTypeAllowedForKey(TypeString, key, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	rawValI, found := kvStore.Load(key)

	if found {
		rawVal := rawValI.(*Value)
		if rawVal.expiry > time.Now().UnixMilli() || rawVal.expiry == -1 {
			_, err := (*conn).Write([]byte(toBulkStringResp(rawVal.val)))
			return err
		} else {
			kvStore.Delete(key)
			deleteKeyType(key, typeMapping)
			_, err := (*conn).Write([]byte(NullBulkString))
			return err
		}
	} else {
		_, err := (*conn).Write([]byte(NullBulkString))
		return err
	}
}

func handleType(conn *net.Conn, args []string, typeMapping *sync.Map) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	key := args[0]
	tI, ok := typeMapping.Load(key)
	if !ok {
		_, err := (*conn).Write([]byte(toSimpleString(TypeNone)))
		return err
	}
	_, err := (*conn).Write([]byte(toSimpleString(tI.(string))))
	return err
}

func handleRpush(conn *net.Conn, args []string, lStore *LStore, typeMapping *sync.Map) error {
	if len(args) < 2 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]
	if !isTypeAllowedForKey(TypeArray, lKey, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	lNewValues := args[1:]

	n := lStore.rpush(lKey, lNewValues...)
	storeKeyType(lKey, TypeArray, typeMapping)
	_, err := (*conn).Write([]byte(toIntegerResp(n)))
	return err
}

func handleLpush(conn *net.Conn, args []string, lStore *LStore, typeMapping *sync.Map) error {
	if len(args) < 2 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]
	if !isTypeAllowedForKey(TypeArray, lKey, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	lNewValues := args[1:]

	n := lStore.lpush(lKey, lNewValues...)
	storeKeyType(lKey, TypeArray, typeMapping)
	_, err := (*conn).Write([]byte(toIntegerResp(n)))
	return err
}

func handleBlpop(conn *net.Conn, args []string, lStore *LStore, typeMapping *sync.Map) error {
	if len(args) != 2 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]
	if !isTypeAllowedForKey(TypeArray, lKey, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	timeout, err := strconv.ParseFloat(args[1], 64)
	if err != nil {
		err = sendErrorResponse(conn, ErrInvalidArg)
		return err
	}

	storeKeyType(lKey, TypeArray, typeMapping)
	res := lStore.blpop(lKey, timeout)

	if len(res) == 0 {
		deleteKeyType(lKey, typeMapping)
		_, err := (*conn).Write([]byte(NullArray))
		return err
	}

	_, err = (*conn).Write([]byte(toArrayResp(res)))
	return err
}

func handleLpop(conn *net.Conn, args []string, lStore *LStore, typeMapping *sync.Map) error {
	if len(args) < 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]
	if !isTypeAllowedForKey(TypeArray, lKey, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	n := 1
	if len(args) == 2 {
		nArg, err := strconv.Atoi(args[1])
		n = nArg
		if err != nil {
			err = sendErrorResponse(conn, ErrInvalidArg)
			return err
		}
	}

	res, keyRemoved := lStore.lpop(lKey, n)

	if len(res) == 0 {
		_, err := (*conn).Write([]byte(NullBulkString))
		return err
	}

	if keyRemoved {
		deleteKeyType(lKey, typeMapping)
	}

	if len(args) == 1 {
		_, err := (*conn).Write([]byte(toBulkStringResp(res[0])))
		return err
	}

	_, err := (*conn).Write([]byte(toArrayResp(res)))
	return err
}

func handleLrange(conn *net.Conn, args []string, lStore *LStore, typeMapping *sync.Map) error {
	if len(args) != 3 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	lKey := args[0]
	if !isTypeAllowedForKey(TypeArray, lKey, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	start, err := strconv.Atoi(args[1])
	if err != nil {
		err = sendErrorResponse(conn, ErrInvalidArg)
		return err
	}

	stop, err := strconv.Atoi(args[2])
	if err != nil {
		err = sendErrorResponse(conn, ErrInvalidArg)
		return err
	}

	res := lStore.lrange(lKey, start, stop)
	_, err = (*conn).Write([]byte(toArrayResp(res)))
	return err
}

func handleLlen(conn *net.Conn, args []string, lStore *LStore, typeMapping *sync.Map) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	lKey := args[0]
	if !isTypeAllowedForKey(TypeArray, lKey, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	l := lStore.llen(lKey)
	_, err := (*conn).Write([]byte(toIntegerResp(l)))
	return err
}

func parseOrGenerateStreamID(idS string, stream []StreamElement) (int64, int, error) {
	generateMili := false
	generateSeqNum := false

	if len(idS) == 1 && idS == "*" {
		generateMili = true
		generateSeqNum = true
	} else if len(idS) >= 3 && idS[len(idS)-2:] == "-*" {
		generateSeqNum = true
	}

	if generateMili && generateSeqNum {
		return time.Now().UnixMilli(), 0, nil
	}

	idParts := strings.Split(idS, "-")
	if len(idParts) != 2 {
		return 0, 0, ErrInvalidStreamId
	}

	millisecondsTime, err := strconv.ParseInt(idParts[0], 10, 64)
	if err != nil {
		return 0, 0, ErrInvalidStreamId
	}

	var lastEntryMili int64 = -1
	lastEntrySeqNum := -1

	if len(stream) > 0 {
		lastEntryMili = stream[len(stream)-1].idMili
		lastEntrySeqNum = stream[len(stream)-1].idSeqNum
	}

	if generateSeqNum {
		if millisecondsTime < lastEntryMili {
			return 0, 0, ErrInvalidStreamId
		}

		if millisecondsTime == lastEntryMili {
			return millisecondsTime, lastEntrySeqNum + 1, nil
		}

		if millisecondsTime == 0 {
			return millisecondsTime, 1, nil
		}

		return millisecondsTime, 0, nil
	} else {
		sequenceNumber, err := strconv.Atoi(idParts[1])
		if err != nil {
			return 0, 0, ErrInvalidStreamId
		}

		if millisecondsTime == 0 && sequenceNumber == 0 {
			return 0, 0, ErrZeroStreamId
		}

		if millisecondsTime < lastEntryMili || (sequenceNumber <= lastEntrySeqNum && millisecondsTime == lastEntryMili) {
			return 0, 0, ErrInvalidStreamId
		}

		return millisecondsTime, sequenceNumber, nil
	}
}

type StreamElement struct {
	idMili   int64
	idSeqNum int
	entry    map[string]string
}

func handleXadd(conn *net.Conn, args []string, streamStore *sync.Map, typeMapping *sync.Map) error {
	if len(args) < 4 || len(args)%2 != 0 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	key := args[0]
	if !isTypeAllowedForKey(TypeStream, key, typeMapping) {
		err := sendErrorResponse(conn, ErrInvalidType)
		return err
	}

	stream := []StreamElement{}
	if streamI, ok := streamStore.Load(key); ok {
		stream = streamI.([]StreamElement)
	}

	entry := make(map[string]string)

	idS := args[1]

	idMili, idSeqNum, err := parseOrGenerateStreamID(idS, stream)

	if err != nil {
		err := sendErrorResponse(conn, err)
		return err
	}

	entry_parts := args[2:]
	for i := 0; i < len(entry_parts); i += 2 {
		entry[entry_parts[i]] = entry_parts[i+1]
	}

	stream = append(stream, StreamElement{idMili, idSeqNum, entry})
	streamStore.Store(key, stream)

	storeKeyType(key, TypeStream, typeMapping)
	_, err = (*conn).Write([]byte(toBulkStringResp(fmt.Sprintf("%d-%d", idMili, idSeqNum))))
	return err
}

func (server *Server) ServeForever() error {
	typeMapping := new(sync.Map)

	kvStore := new(sync.Map)
	lStore := newLStore()
	streamStore := new(sync.Map)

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

					err = sendErrorResponse(&conn, err)
					if err != nil {
						log.Println("Error writing to connection: ", err.Error())
						return
					}
					continue
				}

				switch strings.ToUpper(args[0]) {
				case "PING":
					err = handlePing(&conn, args[1:])
				case "ECHO":
					err = handleEcho(&conn, args[1:])
				case "SET":
					err = handleSet(&conn, args[1:], kvStore, typeMapping)
				case "GET":
					err = handleGet(&conn, args[1:], kvStore, typeMapping)
				case "RPUSH":
					err = handleRpush(&conn, args[1:], lStore, typeMapping)
				case "LPUSH":
					err = handleLpush(&conn, args[1:], lStore, typeMapping)
				case "BLPOP":
					err = handleBlpop(&conn, args[1:], lStore, typeMapping)
				case "LPOP":
					err = handleLpop(&conn, args[1:], lStore, typeMapping)
				case "LRANGE":
					err = handleLrange(&conn, args[1:], lStore, typeMapping)
				case "LLEN":
					err = handleLlen(&conn, args[1:], lStore, typeMapping)
				case "XADD":
					err = handleXadd(&conn, args[1:], streamStore, typeMapping)
				case "TYPE":
					err = handleType(&conn, args[1:], typeMapping)
				default:
					err = sendErrorResponse(&conn, ErrUnknownCommand)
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
