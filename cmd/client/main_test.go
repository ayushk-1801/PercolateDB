package main

import "testing"

func TestNewClientIDIsNonZero(t *testing.T) {
	clientID, err := newClientID()
	if err != nil {
		t.Fatalf("newClientID: %v", err)
	}
	if clientID == 0 {
		t.Fatal("newClientID returned zero")
	}
}
