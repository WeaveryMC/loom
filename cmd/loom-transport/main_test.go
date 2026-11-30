package main

import (
	"flag"
	"testing"
)

func TestCommonFlagsRetainRepeatedAddresses(t *testing.T) {
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	common := addCommonFlags(flags)
	err := flags.Parse([]string{
		"--listen", "/ip4/0.0.0.0/udp/44001/quic-v1",
		"--listen", "/ip4/0.0.0.0/tcp/44001",
		"--advertise", "/dns4/relay.example.com/udp/44001/quic-v1",
		"--relay", "/dns4/relay.example.com/udp/44001/quic-v1/p2p/relay-id",
		"--hole-punch",
	})
	if err != nil {
		t.Fatal(err)
	}
	config := common.config()
	if len(config.ListenAddresses) != 2 {
		t.Fatalf("listen addresses were not retained: %v", config.ListenAddresses)
	}
	if len(config.AdvertiseAddresses) != 1 || len(config.StaticRelays) != 1 {
		t.Fatalf("advertise/relay addresses were not retained: %+v", config)
	}
	if !config.EnableHolePunching || !config.ForcePrivate {
		t.Fatalf("flags were not applied: %+v", config)
	}
}
