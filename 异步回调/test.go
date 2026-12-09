package main

import (
	"io"
	"log"
	"net"
)

func main() {
	conn, err := net.Dial("tcp", "localhost:8080")
	if err != nil {
		log.Fatal("dial failed", err)
	}
	defer conn.Close()
	msg := []byte("hello asio echo server asyc\n")
	_, err = conn.Write(msg)
	if err != nil {
		if err != io.EOF {
			log.Fatal("write failed", err)
		}
	}
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		if err != io.EOF {
			log.Fatal("read failed", err)
		}
	}
	log.Printf("received: %s", buf[:n])
}
