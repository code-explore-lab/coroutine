package main

import (
	"fmt"
	"time"
)

func task() {
	fmt.Println("A")
	time.Sleep(time.Second)
	fmt.Println("B")
}
func main() {
	go task()
	time.Sleep(2 * time.Second)
}
