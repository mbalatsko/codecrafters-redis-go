package main

import (
	"fmt"
	"strings"
	"sync"
)

var (
	TypeNone   = "none"
	TypeString = "string"
	TypeInt    = "int"
	TypeArray  = "array"
	TypeStream = "stream"
)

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
	replId string
}

func (c InfoCommand) Execute() Resp3 {
	if len(c.args) != 1 && c.args[0] != "replication" {
		return Resp3SimpleError{ErrInvalidArg}
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("role:%s\n", c.role))
	sb.WriteString(fmt.Sprintf("master_replid:%s", c.replId))
	sb.WriteString("master_repl_offset:0")

	return Resp3BulkString(sb.String())
}
