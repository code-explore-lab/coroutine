package main

import (
	"io"
	"log"
	"net"
)

func main() {
	// 服务器只监听 IPv4，这里直接写 127.0.0.1，省掉先试 ::1 再回退的那一跳
	conn, err := net.Dial("tcp", "127.0.0.1:8080")
	if err != nil {
		log.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello asio echo server 22")
	if _, err := conn.Write(msg); err != nil {
		log.Fatalf("write failed: %v", err)
	}

	// 回显长度 == 发送长度，用 ReadFull 读满；
	// 单次 conn.Read 可能只拿到分片，n 会小于 len(msg)。
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, buf); err != nil {
		log.Fatalf("read failed: %v", err)
	}
	log.Printf("received(%d bytes): %q", len(buf), buf)
}
