package main

import (
	"context"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
)

// serveUntilShutdown blocks until ctx is canceled (then drains and runs
// cleanup, returning within 15s) or Serve fails. timedOut reports that the
// shutdown deadline passed with work still running.
func serveUntilShutdown(ctx context.Context, grpcServer *grpc.Server, lis net.Listener, cleanup func()) (timedOut bool, err error) {
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- grpcServer.Serve(lis)
	}()

	select {
	case <-ctx.Done():
		log.Printf("shutdown signal received, draining...")
		return stopServerWithTimeout(grpcServer, 13*time.Second, 2*time.Second, cleanup), nil
	case err := <-serveErr:
		return false, err
	}
}

func waitForDone(ctx context.Context, done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// stopServerWithTimeout drains grpcServer, forcing Stop after gracefulTimeout,
// then runs cleanup; everything must finish within gracefulTimeout +
// hardStopTimeout. Stop and cleanup run in their own goroutines because they
// can block on a handler stuck in an external call. It returns true if the
// deadline passed first.
func stopServerWithTimeout(grpcServer *grpc.Server, gracefulTimeout, hardStopTimeout time.Duration, cleanup func()) (timedOut bool) {
	ctx, cancel := context.WithTimeout(context.Background(), gracefulTimeout+hardStopTimeout)
	defer cancel()

	gracefulDone := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(gracefulDone)
	}()

	gracefulCtx, gracefulCancel := context.WithTimeout(ctx, gracefulTimeout)
	defer gracefulCancel()
	if !waitForDone(gracefulCtx, gracefulDone) {
		log.Printf("graceful drain timed out after %s, forcing stop", gracefulTimeout)
		stopDone := make(chan struct{})
		go func() {
			grpcServer.Stop()
			close(stopDone)
		}()

		select {
		case <-stopDone:
		case <-gracefulDone:
		case <-ctx.Done():
			log.Printf("forced stop timed out after %s, exiting with handlers still running", hardStopTimeout)
			return true
		}
	}

	if cleanup == nil {
		return false
	}
	if ctx.Err() != nil {
		log.Printf("shutdown deadline passed before cleanup, forcing exit")
		return true
	}
	cleanupDone := make(chan struct{})
	go func() {
		cleanup()
		close(cleanupDone)
	}()
	if !waitForDone(ctx, cleanupDone) {
		log.Printf("cleanup timed out before shutdown deadline, forcing exit")
		return true
	}
	return false
}
