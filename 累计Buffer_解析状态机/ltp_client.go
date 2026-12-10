package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
)

// 协议：[4B 大端 body 长度 N][1B type][N-1 字节 payload]
// 用法：逐行输入
//   time        → 发送 type=2，拿服务器时间
//   其他任意文本 → 发送 type=1，服务器原样回显
// Ctrl-Z 回车（或 Ctrl-D）结束

func sendFrame(conn net.Conn, typ byte, payload []byte) error {
	bodyLen := 1 + len(payload)
	frame := make([]byte, 4+bodyLen)
	binary.BigEndian.PutUint32(frame[:4], uint32(bodyLen))
	frame[4] = typ
	copy(frame[5:], payload)
	_, err := conn.Write(frame)
	return err
}

func readFrame(conn net.Conn) (byte, []byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n < 1 || n > 64*1024 {
		return 0, nil, fmt.Errorf("bad body_len %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, nil, err
	}
	return body[0], body[1:], nil
}

func main() {
	conn, err := net.Dial("tcp", "127.0.0.1:8080")
	if err != nil {
		fmt.Println("dial failed:", err)
		return
	}
	defer conn.Close()

	in := bufio.NewReader(os.Stdin)
	for {
		line, err := in.ReadString('\n')
		if err != nil && line == "" {
			break
		}
		line = strings.TrimRight(line, "\r\n")

		typ := byte(1)
		payload := []byte(line)
		if line == "time" {
			typ = 2
			payload = nil
		}

		if err := sendFrame(conn, typ, payload); err != nil {
			fmt.Println("write failed:", err)
			return
		}

		rt, rp, err := readFrame(conn)
		if err != nil {
			fmt.Println("read failed:", err)
			return
		}
		fmt.Printf("reply type=%d payload=%q\n", rt, string(rp))
	}
}
