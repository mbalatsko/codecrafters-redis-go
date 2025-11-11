package main

import (
	"strconv"
	"strings"
	"sync"
	"time"
)

type Value struct {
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

	kvStore.Store(key, &Value{args[1], expiry})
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

	rawVal := rawValI.(*Value)
	if rawVal.expiry > time.Now().UnixMilli() || rawVal.expiry == -1 {
		return Resp3BulkString(rawVal.val)
	} else {
		kvStore.Delete(key)
		deleteKeyType(key, typeMapping)
		return NullBulkStringResp
	}
}
