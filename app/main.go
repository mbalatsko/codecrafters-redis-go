package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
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


	RoleMaster = "master"
	RoleSlave  = "slave"

	MasterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"

	EmptyRdbHex = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"
)


func (server *Server) ConnectToMaster(addr string) error {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}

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
	server := newServer(addr, *portPtr)

	server.InitDataStore()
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
