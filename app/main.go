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

	NullBulkString = "$-1\r\n"
	NullArray      = "*-1\r\n"
	OkResp         = "+OK\r\n"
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

func handleSet(conn *net.Conn, args []string, kvStore *sync.Map) error {
	if len(args) != 2 && len(args) != 4 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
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

	kvStore.Store(args[0], &Value{args[1], expiry})
	_, err := (*conn).Write([]byte(OkResp))
	return err
}

func handleGet(conn *net.Conn, args []string, kvStore *sync.Map) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	rawValI, found := kvStore.Load(args[0])

	if found {
		rawVal := rawValI.(*Value)
		if rawVal.expiry > time.Now().UnixMilli() || rawVal.expiry == -1 {
			_, err := (*conn).Write([]byte(toBulkStringResp(rawVal.val)))
			return err
		} else {
			kvStore.Delete(args[0])
			_, err := (*conn).Write([]byte(NullBulkString))
			return err
		}
	} else {
		_, err := (*conn).Write([]byte(NullBulkString))
		return err
	}
}

func handleType(conn *net.Conn, args []string, kvStore *sync.Map) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	rawValI, found := kvStore.Load(args[0])

	if found {
		rawVal := rawValI.(*Value)
		if rawVal.expiry > time.Now().UnixMilli() || rawVal.expiry == -1 {
			_, err := (*conn).Write([]byte(toSimpleString("string")))
			return err
		} else {
			_, err := (*conn).Write([]byte(toSimpleString("none")))
			return err
		}
	} else {
		_, err := (*conn).Write([]byte(toSimpleString("none")))
		return err
	}
}

func handleRpush(conn *net.Conn, args []string, lStore *LStore) error {
	if len(args) < 2 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]
	lNewValues := args[1:]

	n := lStore.rpush(lKey, lNewValues...)
	_, err := (*conn).Write([]byte(toIntegerResp(n)))
	return err
}

func handleLpush(conn *net.Conn, args []string, lStore *LStore) error {
	if len(args) < 2 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]
	lNewValues := args[1:]

	n := lStore.lpush(lKey, lNewValues...)
	_, err := (*conn).Write([]byte(toIntegerResp(n)))
	return err
}

func handleBlpop(conn *net.Conn, args []string, lStore *LStore) error {
	if len(args) != 2 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]

	timeout, err := strconv.ParseFloat(args[1], 64)
	if err != nil {
		err = sendErrorResponse(conn, ErrInvalidArg)
		return err
	}

	log.Println(lKey, timeout)
	res := lStore.blpop(lKey, timeout)

	if len(res) == 0 {
		_, err := (*conn).Write([]byte(NullArray))
		return err
	}

	_, err = (*conn).Write([]byte(toArrayResp(res)))
	return err
}

func handleLpop(conn *net.Conn, args []string, lStore *LStore) error {
	if len(args) < 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}
	lKey := args[0]

	n := 1
	if len(args) == 2 {
		nArg, err := strconv.Atoi(args[1])
		n = nArg
		if err != nil {
			err = sendErrorResponse(conn, ErrInvalidArg)
			return err
		}
	}

	res := lStore.lpop(lKey, n)

	if len(res) == 0 {
		_, err := (*conn).Write([]byte(NullBulkString))
		return err
	}

	if len(args) == 1 {
		_, err := (*conn).Write([]byte(toBulkStringResp(res[0])))
		return err
	}

	_, err := (*conn).Write([]byte(toArrayResp(res)))
	return err
}

func handleLrange(conn *net.Conn, args []string, lStore *LStore) error {
	if len(args) != 3 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	lKey := args[0]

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

func handleLlen(conn *net.Conn, args []string, lStore *LStore) error {
	if len(args) != 1 {
		err := sendErrorResponse(conn, ErrInvalidArgsNumber)
		return err
	}

	lKey := args[0]

	l := lStore.llen(lKey)
	_, err := (*conn).Write([]byte(toIntegerResp(l)))
	return err
}

func (server *Server) ServeForever() error {
	kvStore := new(sync.Map)
	lStore := newLStore()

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
					err = handleSet(&conn, args[1:], kvStore)
				case "GET":
					err = handleGet(&conn, args[1:], kvStore)
				case "RPUSH":
					err = handleRpush(&conn, args[1:], lStore)
				case "LPUSH":
					err = handleLpush(&conn, args[1:], lStore)
				case "BLPOP":
					err = handleBlpop(&conn, args[1:], lStore)
				case "LPOP":
					err = handleLpop(&conn, args[1:], lStore)
				case "LRANGE":
					err = handleLrange(&conn, args[1:], lStore)
				case "LLEN":
					err = handleLlen(&conn, args[1:], lStore)
				case "TYPE":
					err = handleType(&conn, args[1:], kvStore)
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
