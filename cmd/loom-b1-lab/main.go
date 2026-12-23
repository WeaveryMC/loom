package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/WeaveryMC/loom/internal/b1lab"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: loom-b1-lab init|serve --config <path>")
	}
	switch args[0] {
	case "init":
		fs := flag.NewFlagSet("loom-b1-lab init", flag.ContinueOnError)
		fs.SetOutput(stderr)
		configPath := fs.String("config", "", "lab launcher JSON config")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		cfg, err := b1lab.LoadConfig(*configPath)
		if err != nil {
			return err
		}
		info, err := b1lab.Init(cfg)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(info)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "B1_LAB_INIT %s\n", raw)
		return nil
	case "serve":
		fs := flag.NewFlagSet("loom-b1-lab serve", flag.ContinueOnError)
		fs.SetOutput(stderr)
		configPath := fs.String("config", "", "lab launcher JSON config")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		cfg, err := b1lab.LoadConfig(*configPath)
		if err != nil {
			return err
		}
		launcher, err := b1lab.Start(cfg)
		if err != nil {
			return err
		}
		defer func() { _ = launcher.Close() }()
		raw, err := json.Marshal(launcher.Ready())
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "B1_LAB_READY %s\n", raw)
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		hup := make(chan os.Signal, 1)
		signal.Notify(hup, syscall.SIGHUP)
		defer signal.Stop(hup)
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-hup:
					if err := launcher.ReloadAllowlists(); err != nil {
						fmt.Fprintf(stderr, "B1_LAB_RELOAD ok=false error=%q\n", err.Error())
					} else {
						fmt.Fprintln(stderr, "B1_LAB_RELOAD ok=true")
					}
				}
			}
		}()
		select {
		case <-ctx.Done():
			return nil
		case err := <-launcher.ServeError():
			if err != nil {
				return fmt.Errorf("b1lab control server: %w", err)
			}
			return nil
		}
	default:
		return errors.New("usage: loom-b1-lab init|serve --config <path>")
	}
}
