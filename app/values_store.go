package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrNotInt = errors.New("ERR value is not an integer or out of range")
)

type StringValue struct {
	val    string
	expiry int64
}

func handleSet(args []string, kvStore *sync.Map, typeMapping *sync.Map) Resp3 {
	if len(args) != 2 && len(args) != 4 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	key := args[0]
	if !isTypeAllowedForKey(TypeString, key, typeMapping) {
		return Resp3SimpleError{ErrInvalidType}
	}

	var expiry int64 = -1
	if len(args) == 4 {
		switch strings.ToUpper(args[2]) {
		case "EX":
			sec, err := strconv.Atoi(args[3])
			if err != nil {
				return Resp3SimpleError{ErrInvalidArg}
			}
			expiry = time.Now().Add(time.Duration(sec) * time.Second).UnixMilli()
		case "PX":
			mili, err := strconv.Atoi(args[3])
			if err != nil {
				return Resp3SimpleError{ErrInvalidArg}
			}
			expiry = time.Now().Add(time.Duration(mili) * time.Millisecond).UnixMilli()
		default:
			return Resp3SimpleError{ErrInvalidCommandArg}
		}
	}

	kvStore.Store(key, &StringValue{args[1], expiry})
	storeKeyType(key, TypeString, typeMapping)
	return OkResp
}

func handleGet(args []string, kvStore *sync.Map, typeMapping *sync.Map) Resp3 {
	if len(args) != 1 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	key := args[0]
	if !isTypeAllowedForKey(TypeString, key, typeMapping) {
		return Resp3SimpleError{ErrInvalidType}
	}

	rawValI, found := kvStore.Load(key)

	if !found {
		return NullBulkStringResp
	}

	switch rawVal := rawValI.(type) {
	case *StringValue:
		if rawVal.expiry > time.Now().UnixMilli() || rawVal.expiry == -1 {
			return Resp3BulkString(rawVal.val)
		} else {
			kvStore.Delete(key)
			deleteKeyType(key, typeMapping)
			return NullBulkStringResp
		}
	case int:
		return Resp3BulkString(fmt.Sprintf("%d", rawVal))
	}
	return Resp3SimpleError{ErrInternalError}
}

func handleIncr(args []string, kvStore *sync.Map, typeMapping *sync.Map) Resp3 {
	if len(args) != 1 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}
	key := args[0]

	actualI, found := typeMapping.Load(key)
	if found && actualI.(string) != TypeInt && actualI.(string) != TypeString {
		return Resp3SimpleError{ErrInvalidType}
	}

	vI, found := kvStore.Load(key)
	if !found {
		typeMapping.Store(key, TypeInt)
		kvStore.Store(key, 1)
		return Resp3Int(1)
	}

	switch v := vI.(type) {
	case int:
		v += 1
		kvStore.Store(key, v)
		return Resp3Int(v)
	case *StringValue:
		if v.expiry < time.Now().UnixMilli() && v.expiry != -1 {
			typeMapping.Store(key, TypeInt)
			kvStore.Store(key, 1)
			return Resp3Int(1)
		}

		vParsed, err := strconv.Atoi(v.val)
		if err != nil {
			return Resp3SimpleError{ErrNotInt}
		}

		vParsed += 1
		typeMapping.Store(key, TypeInt)
		kvStore.Store(key, vParsed)
		return Resp3Int(vParsed)
	default:
		return Resp3SimpleError{ErrInternalError}
	}
}
