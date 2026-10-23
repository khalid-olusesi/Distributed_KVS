package main

import (
	"distributedkvs/store"
	"fmt"
)

func main() {
	s := store.NewStore()

	s.SetStore("name", "Khalid")
	value, exists := s.GetStore("name")

	if exists {
		fmt.Println(value)
	}

	s.DeleteStore("name")

	value, exists = s.GetStore("name")

	fmt.Println(value, exists)
} //map[string]string means the key must be a string also the value must be a string too
