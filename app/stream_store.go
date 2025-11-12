package main

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrZeroStreamId    = errors.New("ERR The ID specified in XADD must be greater than 0-0")
	ErrInvalidStreamId = errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
)

type StreamElement struct {
	idMili   int64
	idSeqNum int
	entry    []string
}

func parseStreamId(idS string) (int64, int, error) {
	idParts := strings.Split(idS, "-")
	if len(idParts) != 2 {
		return 0, 0, ErrInvalidStreamId
	}

	millisecondsTime, err := strconv.ParseInt(idParts[0], 10, 64)
	if err != nil {
		return 0, 0, ErrInvalidStreamId
	}

	sequenceNumber, err := strconv.Atoi(idParts[1])
	if err != nil {
		return 0, 0, ErrInvalidStreamId
	}
	return millisecondsTime, sequenceNumber, nil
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

func handleXadd(args []string, streamStore *sync.Map, typeMapping *sync.Map) Resp3 {
	if len(args) < 4 || len(args)%2 != 0 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	key := args[0]
	if !isTypeAllowedForKey(TypeStream, key, typeMapping) {
		return Resp3SimpleError{ErrInvalidType}
	}

	stream := []StreamElement{}
	if streamI, ok := streamStore.Load(key); ok {
		stream = streamI.([]StreamElement)
	}

	idS := args[1]

	idMili, idSeqNum, err := parseOrGenerateStreamID(idS, stream)

	if err != nil {
		return Resp3SimpleError{err}
	}

	entry := args[2:]
	stream = append(stream, StreamElement{idMili, idSeqNum, entry})
	streamStore.Store(key, stream)

	storeKeyType(key, TypeStream, typeMapping)
	return Resp3BulkString(fmt.Sprintf("%d-%d", idMili, idSeqNum))
}

func findInStream(idMili int64, idSeqNum int, stream []StreamElement) int {
	i, _ := slices.BinarySearchFunc(stream, idMili, func(s StreamElement, idMiliP int64) int {
		return int(s.idMili) - int(idMiliP)
	})

	for ; i < len(stream) && (stream[i].idMili == idMili && stream[i].idSeqNum < idSeqNum); i++ {
	}

	return i
}

func handleXrange(args []string, streamStore *sync.Map, typeMapping *sync.Map) Resp3 {
	var err error

	if len(args) != 3 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	key := args[0]

	if !isTypeAllowedForKey(TypeStream, key, typeMapping) {
		return Resp3SimpleError{ErrInvalidType}
	}

	streamI, ok := streamStore.Load(key)
	if !ok {
		return NullArrayResp
	}

	fromIdMili := int64(0)
	fromIdSeqNum := 0

	if args[1] != "-" {
		fromIdParts := strings.Split(args[1], "-")
		if len(fromIdParts) > 2 {
			return Resp3SimpleError{ErrInvalidArg}
		}

		fromIdMili, err = strconv.ParseInt(fromIdParts[0], 10, 64)
		if err != nil {
			return Resp3SimpleError{ErrInvalidArg}
		}

		if len(fromIdParts) == 2 {
			fromIdSeqNum, err = strconv.Atoi(fromIdParts[1])
			if err != nil {
				return Resp3SimpleError{ErrInvalidArg}
			}
		}
	}

	toIdMili := int64(math.MaxInt64)
	toIdSeqNum := math.MaxInt

	if args[2] != "+" {
		toIdParts := strings.Split(args[2], "-")
		if len(toIdParts) > 2 {
			return Resp3SimpleError{ErrInvalidArg}
		}

		toIdMili, err = strconv.ParseInt(toIdParts[0], 10, 64)

		if err != nil {
			return Resp3SimpleError{ErrInvalidArg}
		}

		if len(toIdParts) == 2 {
			toIdSeqNum, err = strconv.Atoi(toIdParts[1])
			if err != nil {
				return Resp3SimpleError{ErrInvalidArg}
			}
		}
	}

	stream := streamI.([]StreamElement)

	i := findInStream(fromIdMili, fromIdSeqNum, stream)

	filtered := Resp3Array{}

	for ; i < len(stream) && stream[i].idMili < toIdMili; i++ {
		filtered = append(filtered, Resp3Array{
			Resp3BulkString(fmt.Sprintf("%d-%d", stream[i].idMili, stream[i].idSeqNum)),
			mapStringsSliceToResp3(stream[i].entry),
		})
	}

	for ; i < len(stream) && stream[i].idMili == toIdMili && stream[i].idSeqNum <= toIdSeqNum; i++ {
		filtered = append(filtered, Resp3Array{
			Resp3BulkString(fmt.Sprintf("%d-%d", stream[i].idMili, stream[i].idSeqNum)),
			mapStringsSliceToResp3(stream[i].entry),
		})
	}

	return filtered
}

func handleXreadStreams(args []string, streamStore *sync.Map, typeMapping *sync.Map) Resp3 {
	if len(args) < 2 || len(args)%2 != 0 {
		return Resp3SimpleError{ErrInvalidArgsNumber}
	}

	keys := args[:len(args)/2]
	streamIds := args[len(args)/2:]

	resp := make(Resp3Array, len(keys))
	for i, key := range keys {
		if !isTypeAllowedForKey(TypeStream, key, typeMapping) {
			return Resp3SimpleError{ErrInvalidType}
		}

		idS := streamIds[i]
		idMili, idSeqNum, err := parseStreamId(idS)
		if err != nil {
			return Resp3SimpleError{ErrInvalidArg}
		}

		streamI, ok := streamStore.Load(key)
		if !ok {
			return NullArrayResp
		}

		stream := streamI.([]StreamElement)

		startI := findInStream(idMili, idSeqNum, stream)
		if startI < len(stream) && stream[startI].idMili == idMili && stream[startI].idSeqNum == idSeqNum {
			startI++
		}

		filtered := make(Resp3Array, len(stream)-startI)
		for j := startI; j < len(stream); j++ {
			filtered[j-startI] = Resp3Array(
				Resp3Array{
					Resp3BulkString(fmt.Sprintf("%d-%d", stream[j].idMili, stream[j].idSeqNum)),
					mapStringsSliceToResp3(stream[j].entry),
				},
			)
		}

		resp[i] = Resp3Array{
			Resp3BulkString(key),
			filtered,
		}
	}

	return resp
}
