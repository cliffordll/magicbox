/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cliffordll/magicbox/platform/internal/dispatcher"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("Dispatcher stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	var listenAddress, redisAddress, redisKeyPrefix string
	var redisDB int
	var routeIdleTimeout, routeMaxLifetime, routeRenewalInterval time.Duration
	var routeProvisionTimeout, routeProvisionPollInterval, shutdownTimeout time.Duration
	flag.StringVar(&listenAddress, "listen-address", ":8080", "Address used by the Dispatcher HTTP server.")
	flag.StringVar(&redisAddress, "redis-address", "", "Standalone Redis address used for sticky route bindings.")
	flag.IntVar(&redisDB, "redis-db", 0, "Redis logical database.")
	flag.StringVar(&redisKeyPrefix, "redis-key-prefix", "mbox:", "Prefix reserved for MagicBox Registry keys.")
	flag.DurationVar(&routeIdleTimeout, "route-idle-timeout", 30*time.Minute,
		"Idle lifetime refreshed while a stream is active.")
	flag.DurationVar(&routeMaxLifetime, "route-max-lifetime", 24*time.Hour,
		"Absolute route lifetime that cannot be refreshed.")
	flag.DurationVar(&routeRenewalInterval, "route-renewal-interval", 10*time.Minute,
		"Renewal interval for an active stream.")
	flag.DurationVar(&routeProvisionTimeout, "route-provision-timeout", 30*time.Second,
		"Deprecated compatibility flag; provisioning responses now return immediately.")
	flag.DurationVar(&routeProvisionPollInterval, "route-provision-poll-interval", 500*time.Millisecond,
		"Deprecated compatibility flag; Dispatcher no longer polls Runtime readiness.")
	flag.DurationVar(&shutdownTimeout, "shutdown-timeout", 15*time.Second, "Maximum graceful shutdown duration.")
	flag.Parse()

	if redisAddress == "" {
		return fmt.Errorf("--redis-address is required")
	}
	store, err := registry.Open(registry.Options{
		Address: redisAddress, Password: os.Getenv("MBOX_REDIS_PASSWORD"), DB: redisDB,
		KeyPrefix: redisKeyPrefix, DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("open Redis Registry: %w", err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			slog.Error("Could not close Redis Registry", "error", closeErr)
		}
	}()

	startupContext, cancelStartup := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelStartup()
	if err := store.Ping(startupContext); err != nil {
		return fmt.Errorf("connect to Redis Registry: %w", err)
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	streamHandler, err := dispatcher.NewHandler(dispatcher.Options{
		Routes: store, HTTPClient: &http.Client{Transport: transport},
		RoutePolicy:           registry.RoutePolicy{IdleTimeout: routeIdleTimeout, MaxLifetime: routeMaxLifetime},
		RenewalInterval:       routeRenewalInterval,
		ProvisionTimeout:      routeProvisionTimeout,
		ProvisionPollInterval: routeProvisionPollInterval,
	})
	if err != nil {
		return fmt.Errorf("configure Dispatcher: %w", err)
	}

	server := &http.Server{
		Addr:              listenAddress,
		Handler:           newMux(streamHandler, store.Ping),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverError := make(chan error, 1)
	go func() {
		slog.Info("Starting Dispatcher", "address", listenAddress)
		serverError <- server.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancelShutdown()
		if err := server.Shutdown(shutdownContext); err != nil {
			return fmt.Errorf("shut down Dispatcher: %w", err)
		}
		err := <-serverError
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case err := <-serverError:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func newMux(streamHandler http.Handler, ready func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusOK)
		_, _ = response.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(response http.ResponseWriter, request *http.Request) {
		readyContext, cancel := context.WithTimeout(request.Context(), 2*time.Second)
		defer cancel()
		if err := ready(readyContext); err != nil {
			http.Error(response, "not ready", http.StatusServiceUnavailable)
			return
		}
		response.WriteHeader(http.StatusOK)
		_, _ = response.Write([]byte("ok"))
	})
	mux.Handle("/", streamHandler)
	return mux
}
