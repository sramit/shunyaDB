package server

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"strconv"

	"github.com/ssg2526/shunya/config"
	constants "github.com/ssg2526/shunya/internal/constants"
	"github.com/ssg2526/shunya/internal/storage"
)

type Command int

const (
	GET Command = iota
	SET
	DEL
	RANGE
)

type CommandData struct {
	op     uint16
	key    []byte
	endKey []byte
	value  []byte
	limit  int
	params []byte
}

func Start() {
	config.InitConfig()
	storageEngine, err := storage.InitStorage()
	if err != nil {
		fmt.Println("error while initializing storage")
		panic("couldn't initialize storage")
	}
	addr := net.JoinHostPort(config.ShunyaConfigs.Host, strconv.Itoa(config.ShunyaConfigs.Port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Println("error while starting the Shunya server")
		return
	}
	fmt.Println("Shunya server started at", addr)
	for {
		conn, err := ln.Accept()
		if err != nil {
			fmt.Printf("error while accepting connection")
			continue
		}
		go handleConnection(conn, storageEngine)
	}
}

func handleConnection(conn net.Conn, storageEngine *storage.Storage) {
	defer conn.Close()

	buff := make([]byte, 1024)
	for {
		bytesRed, err := conn.Read(buff)
		if err != nil {
			fmt.Println("read error:", err)
			break
		}
		fmt.Printf("recvd: %s\n", buff[:bytesRed])
		commandData, err := parseAndValidateCommand(buff[:bytesRed])
		if err != nil {
			conn.Write([]byte("command failed"))
			continue
		}
		// var lsn constants.LsnType
		// if commandData.op != uint16(GET) {
		// 	entryType := constants.PutEntry
		// 	if commandData.op == uint16(DEL) {
		// 		entryType = constants.DelEntry
		// 	}
		// lsn = storageEngine.AppendToWal(storage.EncodeWalCommand(entryType, commandData.key, commandData.value))
		// }

		returnVal, err := executeCommand(commandData, storageEngine)
		if err != nil {
			returnVal = []byte("ERR " + err.Error())
		}
		_, errWrite := conn.Write(returnVal)
		if errWrite != nil {
			fmt.Print("error while sending ack")
		}
	}
}

func parseAndValidateCommand(inputBytes []byte) (*CommandData, error) {
	byteSplitParts := bytes.Fields(inputBytes)
	if len(byteSplitParts) == 0 {
		return nil, errors.New("empty command")
	}

	command := string(bytes.ToLower(byteSplitParts[0]))
	switch command {
	case "get":
		if len(byteSplitParts) != 2 {
			return nil, errors.New("invalid get command")
		}

		return &CommandData{
			op:     uint16(GET),
			key:    byteSplitParts[1],
			value:  nil,
			params: nil,
		}, nil

	case "set":
		if len(byteSplitParts) != 3 {
			return nil, errors.New("invalid set command")
		}

		return &CommandData{
			op:     uint16(SET),
			key:    byteSplitParts[1],
			value:  byteSplitParts[2],
			params: nil,
		}, nil

	case "del":
		if len(byteSplitParts) != 2 {
			return nil, errors.New("invalid del command")
		}

		return &CommandData{
			op:     uint16(DEL),
			key:    byteSplitParts[1],
			value:  nil,
			params: nil,
		}, nil

	case "range":
		if len(byteSplitParts) != 3 && len(byteSplitParts) != 4 {
			return nil, errors.New("invalid range command")
		}
		limit, err := strconv.Atoi(string(byteSplitParts[len(byteSplitParts)-1]))
		if err != nil || limit <= 0 {
			return nil, errors.New("invalid range limit")
		}
		var endKey []byte
		if len(byteSplitParts) == 4 {
			endKey = byteSplitParts[2]
		}

		return &CommandData{
			op:     uint16(RANGE),
			key:    byteSplitParts[1],
			endKey: endKey,
			limit:  limit,
		}, nil

	default:
		return nil, errors.New("unknown command")
	}
}

func executeCommand(commandData *CommandData, storage *storage.Storage) ([]byte, error) {
	if commandData.op == uint16(GET) {
		value, err := storage.Get(commandData.key)
		if err != nil {
			return nil, err
		}
		if value == nil {
			return []byte("(nil)"), nil
		}
		return value, nil
	} else if commandData.op == uint16(SET) {
		return []byte("OK"), storage.Put(commandData.key, commandData.value)
	} else if commandData.op == uint16(DEL) {
		return []byte("OK"), storage.Del(commandData.key)
	} else if commandData.op == uint16(RANGE) {
		resp := storage.Range(commandData.key, commandData.endKey, commandData.limit)
		if resp.Err != nil {
			return nil, resp.Err
		}
		return encodeRangeResponse(resp), nil
	}
	return []byte("Failed"), nil
}

// encodeRangeResponse writes one "key value" line per entry, then "NEXT <key>" with
// the start key for the next page, or "END" when there is nothing after this page.
func encodeRangeResponse(resp constants.RangeResponse) []byte {
	var out bytes.Buffer
	for _, d := range resp.Data {
		out.Write(d.Key)
		out.WriteByte(' ')
		out.Write(d.Value)
		out.WriteByte('\n')
	}
	if resp.ContinuationToken != nil {
		out.WriteString("NEXT ")
		out.Write(resp.ContinuationToken.Key)
		out.WriteByte('\n')
	} else {
		out.WriteString("END\n")
	}
	return out.Bytes()
}
