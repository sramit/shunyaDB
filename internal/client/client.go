package client

import (
	"bufio"
	"bytes"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"

	"github.com/ssg2526/shunya/config"
)

func Start() {

	config.InitConfig()
	addr := net.JoinHostPort(config.ShunyaConfigs.Host, strconv.Itoa(config.ShunyaConfigs.Port))
	raddr, _ := net.ResolveTCPAddr("tcp", addr)
	conn, err := net.DialTCP("tcp", nil, raddr)
	if err != nil {
		slog.Error("error connecting to server", "err", err)
	}
	handleConnection(conn)
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	buff := make([]byte, 1024)
	reader := bufio.NewReader(os.Stdin)

	for {
		fmt.Print("\n> ")
		inputBytes, errRead := reader.ReadBytes('\n')
		if errRead != nil {
			fmt.Print("error reading data", inputBytes)
			continue
		}
		inputBytes = bytes.TrimSpace(inputBytes)

		_, errWrite := conn.Write(inputBytes)
		if errWrite != nil {
			fmt.Print("error sending command", errWrite)
			continue
		}
		bytesRed, errRes := conn.Read(buff)
		if errRes != nil {
			fmt.Print("error reading command result", errRes)
			continue
		}
		fmt.Printf("%s", buff[:bytesRed])
	}
}
