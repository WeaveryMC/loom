package w8lab

import (
	"io"
	"net"
	"os"
	"time"
)

func osStdout() io.Writer { return os.Stdout }

func netListenAddr(addr string) (net.Listener, error) { return net.Listen("tcp", addr) }

func sleepMillis(ms int) { time.Sleep(time.Duration(ms) * time.Millisecond) }
