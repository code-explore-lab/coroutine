package main

import (
	"encoding/binary"
	"io"
	"log"
	"net"
)

// 协议：每帧 = 4 字节大端长度 N + N 字节负载
// 必须按这个格式发，否则服务器会把前 4 个字节当成一个巨大的长度而直接断开

func main() {
	conn, err := net.Dial("tcp", "127.0.0.1:8080")
	if err != nil {
		log.Fatal("dial failed: ", err)
	}
	defer conn.Close()

	msg := []byte("hello asio echo server asyc\n")

	// 发送：先写 4 字节长度，再写负载
	frame := make([]byte, 4+len(msg))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(msg)))
	copy(frame[4:], msg)
	if _, err := conn.Write(frame); err != nil {
		log.Fatal("write failed: ", err)
	}

	// 接收：先读满 4 字节长度，再按长度读满负载
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		log.Fatal("read header failed: ", err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	body := make([]byte, n)
	if _, err := io.ReadFull(conn, body); err != nil {
		log.Fatal("read body failed: ", err)
	}
	log.Printf("received %d bytes: %q", len(body), body)
}
