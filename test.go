package main

import "fmt"

type Animal int

const (
	Dog Animal = iota
	Cat
	Bird
)

func (a Animal) String() string {
	switch a {
	case Dog:
		return "Dog"
	case Cat:
		return "Cat"
	case Bird:
		return "Bird"
	default:
		return "Unknown"
	}
}

func main() {
	fmt.Println("This is", Dog)
}
