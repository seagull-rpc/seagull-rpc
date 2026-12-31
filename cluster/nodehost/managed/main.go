// Package managed runs a composed worker from command-line flags and its
// credential file. The application supplies a [nodehost.Plan].
package managed

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	"github.com/v-grabko1999/seagull-rpc/dev"
)

// Main runs a statically composed node until interrupted. The application
// initializes its factory for this profile before declaring optional flags.
func Main(version, profile string, plan *nodehost.Plan) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, version, profile, os.Args[1:], plan)
	cancel()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, version, profile string, args []string, plan *nodehost.Plan) (err error) {
	if plan == nil {
		return errors.New("service.NewFactory returned nil")
	}
	// Until build takes ownership, even -help or an invalid credential
	// must release any resources the application already initialized.
	release := plan.Close
	defer func() {
		if release != nil {
			err = errors.Join(err, release())
		}
	}()

	flags := flag.NewFlagSet(profile, flag.ContinueOnError)
	telemetry := &dev.Flags{}
	flags.StringVar(&telemetry.Telemetry, "telemetry", "", "Seagull telemetry mode (off, local, or otlp)")
	flags.StringVar(&telemetry.Endpoint, "otlp-endpoint", "", "OTLP/HTTP receiver address")
	flags.Float64Var(&telemetry.Sample, "dev-sample", 1, "Fraction of new traces to sample, from 0 to 1")
	base := flags.String("server", "http://127.0.0.1:8787", "Server address")
	config := flags.String("config", profile+".json", "Node credential")
	capability := flags.String("transport", "quic", "Transport profile")
	capacity := flags.Int("capacity", 8, "Node capacity (1–1024)")
	if plan.Flags != nil {
		plan.Flags(flags)
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unknown node argument %q", flags.Arg(0))
	}
	if *capacity < 1 || *capacity > 1024 {
		return errors.New("invalid node capacity")
	}
	cred, err := nodehost.Read(*config)
	if err != nil {
		return err
	}
	if cred.Profile != profile {
		return errors.New("The credential profile does not match the node")
	}
	cfg, err := cred.ClientConfig()
	if err != nil {
		return err
	}
	if plan.Client == nil {
		return errors.New("nodehost: missing client channel factory")
	}
	options, err := plan.Client(*base, *capability, cred.PublicKey)
	if err != nil {
		return err
	}
	if options.Channel == nil {
		return errors.New("nodehost: missing client channel")
	}
	cfg.Serializer, cfg.Compressor = options.Serializer, options.Compressor
	dialer := options.Channel
	runtime, err := telemetry.Start(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, runtime.Close()) }()
	ctx = runtime.Context()
	// Generated builders roll back partial construction themselves and
	// hand back a close function only on success.
	release = nil
	services, release, err := plan.Build(ctx)
	if err != nil {
		return err
	}
	worker := cluster.NewWorker(version, *capacity, services...)
	err = worker.Run(ctx, cfg, dialer, func(err error) {
		if errors.Is(err, channel.ErrServerKey) {
			return // The caller reports fatal errors once.
		}
		if err != nil {
			log.Printf("Could not connect, retrying: %v", err)
		} else {
			log.Printf("Node ready · %s · %s", profile, version)
		}
	})
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
