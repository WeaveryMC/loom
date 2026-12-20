package main

import "testing"

func TestCheckpointFlagValidation(t *testing.T) {
	cases := [][]string{
		{"--checkpoint-store", "/tmp/checkpoint"},
		{"--node-id", "node-a", "--allow-worker", "node-a=peer"},
		{"--node-id", "node-a", "--checkpoint-store", "/tmp/checkpoint", "--allow-worker", "bad"},
		{"--wait-for-relay", "-1s"},
		{"--authority-timeout", "0s"},
		{"--authority-timeout", "-1s"},
	}
	for _, arguments := range cases {
		if err := run(arguments); err == nil {
			t.Fatalf("invalid checkpoint arguments were accepted: %v", arguments)
		}
	}
}
