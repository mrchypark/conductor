package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/amp-labs/connectors/providers"
	"github.com/mrchypark/conductor/internal/callbacks"
	ampconnectors "github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/connectors/bento"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/persistence"
	"github.com/mrchypark/conductor/internal/storage"
)

func buildStarlarkHandler(record storage.StarlarkHandlerRecord) (handlers.Handler, error) {
	sourceHash := fmt.Sprintf("%x", sha256.Sum256(record.Source))
	if sourceHash != record.SourceHash {
		return nil, fmt.Errorf("starlark handler %s/%s@%s source hash mismatch", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	var manifest handlers.Manifest
	if err := json.Unmarshal(record.ManifestJSON, &manifest); err != nil {
		return nil, fmt.Errorf("starlark handler %s/%s@%s manifest: %w", record.WorkspaceID, record.HandlerKey, record.Version, err)
	}
	if manifest.Key != record.HandlerKey || manifest.Version != record.Version {
		return nil, fmt.Errorf("starlark handler %s/%s@%s manifest identity mismatch", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	handler, err := handlers.NewStarlarkHandler(handlers.StarlarkSpec{
		Manifest:   manifest,
		Source:     record.Source,
		MaxSteps:   record.MaxSteps,
		SourceHash: record.SourceHash,
	})
	if err != nil {
		return nil, fmt.Errorf("starlark handler %s/%s@%s: %w", record.WorkspaceID, record.HandlerKey, record.Version, err)
	}
	return handler, nil
}

func loadStarlarkHandlers(ctx context.Context, store *storage.Store, registry *handlers.Registry) error {
	if store == nil {
		return nil
	}
	records, err := store.ListStarlarkHandlers(ctx)
	if err != nil {
		return err
	}
	for _, record := range records {
		handler, err := buildStarlarkHandler(record)
		if err != nil {
			return err
		}
		if err := registry.RegisterScoped(record.WorkspaceID, handler); err != nil {
			return err
		}
	}
	return nil
}

func buildDJSHandler(ctx context.Context, record storage.DJSHandlerRecord, runtime *handlers.DJSRuntime) (handlers.Handler, error) {
	if runtime == nil {
		return nil, fmt.Errorf("djs runtime unavailable for %s/%s@%s", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	sourceHash := fmt.Sprintf("%x", sha256.Sum256(record.Source))
	if sourceHash != record.SourceHash {
		return nil, fmt.Errorf("djs handler %s/%s@%s source hash mismatch", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	var manifest handlers.Manifest
	if err := json.Unmarshal(record.ManifestJSON, &manifest); err != nil {
		return nil, fmt.Errorf("djs handler %s/%s@%s manifest: %w", record.WorkspaceID, record.HandlerKey, record.Version, err)
	}
	if manifest.Key != record.HandlerKey || manifest.Version != record.Version {
		return nil, fmt.Errorf("djs handler %s/%s@%s manifest identity mismatch", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	handler, err := runtime.NewHandler(ctx, handlers.DJSSpec{
		Manifest:   manifest,
		Source:     record.Source,
		MaxFuel:    record.MaxFuel,
		SourceHash: record.SourceHash,
	})
	if err != nil {
		return nil, fmt.Errorf("djs handler %s/%s@%s: %w", record.WorkspaceID, record.HandlerKey, record.Version, err)
	}
	return handler, nil
}

func loadDJSHandlers(ctx context.Context, store *storage.Store, registry *handlers.Registry, runtime *handlers.DJSRuntime) error {
	if store == nil || runtime == nil {
		return nil
	}
	records, err := store.ListDJSHandlers(ctx)
	if err != nil {
		return err
	}
	for _, record := range records {
		handler, err := buildDJSHandler(ctx, record, runtime)
		if err != nil {
			return err
		}
		if err := registry.RegisterScoped(record.WorkspaceID, handler); err != nil {
			return err
		}
	}
	return nil
}

func buildWASMHandler(record storage.WASMHandlerRecord, runtime *handlers.WASMRuntime, fetch wasmArtifactFetcher) (handlers.Handler, error) {
	if runtime == nil || fetch == nil {
		return nil, fmt.Errorf("wasm runtime unavailable for %s/%s@%s", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	if record.RuntimeABI != handlers.WASMRuntimeABI && record.RuntimeABI != handlers.WASMRuntimeABIV2 {
		return nil, fmt.Errorf("wasm handler %s/%s@%s uses unsupported ABI %q", record.WorkspaceID, record.HandlerKey, record.Version, record.RuntimeABI)
	}
	var manifest handlers.Manifest
	if err := json.Unmarshal(record.ManifestJSON, &manifest); err != nil {
		return nil, fmt.Errorf("wasm handler %s/%s@%s manifest: %w", record.WorkspaceID, record.HandlerKey, record.Version, err)
	}
	if manifest.Key != record.HandlerKey || manifest.Version != record.Version {
		return nil, fmt.Errorf("wasm handler %s/%s@%s manifest identity mismatch", record.WorkspaceID, record.HandlerKey, record.Version)
	}
	loader := func(loadCtx context.Context) ([]byte, error) {
		artifact, err := fetch(loadCtx, record.ArtifactRef)
		if err != nil {
			return nil, err
		}
		if artifact.ManifestDigest != record.ManifestDigest || artifact.BlobDigest != record.BlobDigest || artifact.Size != record.ArtifactSize {
			return nil, &handlers.Error{Class: "wasm_invalid", Message: "wasm artifact does not match registered identity"}
		}
		return artifact.Bytes, nil
	}
	handler, err := runtime.NewLazyHandler(handlers.WASMSpec{Manifest: manifest, ABI: record.RuntimeABI, Load: loader})
	if err != nil {
		return nil, fmt.Errorf("wasm handler %s/%s@%s: %w", record.WorkspaceID, record.HandlerKey, record.Version, err)
	}
	return handler, nil
}

func loadWASMHandlers(ctx context.Context, store *storage.Store, registry *handlers.Registry, runtime *handlers.WASMRuntime, fetch wasmArtifactFetcher) error {
	if store == nil || runtime == nil || fetch == nil {
		return nil
	}
	records, err := store.ListWASMHandlers(ctx)
	if err != nil {
		return err
	}
	for _, record := range records {
		handler, err := buildWASMHandler(record, runtime, fetch)
		if err != nil {
			return err
		}
		if err := registry.RegisterScoped(record.WorkspaceID, handler); err != nil {
			return err
		}
	}
	return nil
}

// scopedHandlerLoader returns a lazy DB loader for workspace-scoped dynamic
// handlers so HA follower replicas resolve handlers registered on any peer.
func scopedHandlerLoader(store *storage.Store, djsRuntime *handlers.DJSRuntime, wasmRuntime *handlers.WASMRuntime, wasmFetch wasmArtifactFetcher) handlers.ScopedLoader {
	return func(ctx context.Context, workspaceID, handlerKey, version string) (handlers.Handler, error) {
		if store == nil || workspaceID == "" {
			return nil, handlers.ErrNotFound
		}
		if rec, err := store.GetStarlarkHandler(ctx, workspaceID, handlerKey, version); err == nil {
			return buildStarlarkHandler(rec)
		} else if !errors.Is(err, storage.ErrNotFound) {
			return nil, err
		}
		if djsRuntime != nil {
			if rec, err := store.GetDJSHandler(ctx, workspaceID, handlerKey, version); err == nil {
				return buildDJSHandler(ctx, rec, djsRuntime)
			} else if !errors.Is(err, storage.ErrNotFound) {
				return nil, err
			}
		}
		if wasmRuntime != nil && wasmFetch != nil {
			if rec, err := store.GetWASMHandler(ctx, workspaceID, handlerKey, version); err == nil {
				return buildWASMHandler(rec, wasmRuntime, wasmFetch)
			} else if !errors.Is(err, storage.ErrNotFound) {
				return nil, err
			}
		}
		return nil, handlers.ErrNotFound
	}
}

// syncDynamicHandlers reconciles the local registry cache against durable
// storage, registering new versions and pruning deleted ones across HA peers.
func syncDynamicHandlers(ctx context.Context, store *storage.Store, registry *handlers.Registry, djsRuntime *handlers.DJSRuntime, wasmRuntime *handlers.WASMRuntime, wasmFetch wasmArtifactFetcher) error {
	if store == nil || registry == nil {
		return nil
	}
	live := make(map[string]bool)
	starlarks, err := store.ListStarlarkHandlers(ctx)
	if err != nil {
		return err
	}
	for _, rec := range starlarks {
		live[handlers.ScopedKey(rec.WorkspaceID, rec.HandlerKey, rec.Version)] = true
		if !registry.HasScoped(rec.WorkspaceID, rec.HandlerKey, rec.Version) {
			if h, err := buildStarlarkHandler(rec); err == nil {
				_ = registry.RegisterScoped(rec.WorkspaceID, h)
			}
		}
	}
	if djsRuntime != nil {
		djsList, err := store.ListDJSHandlers(ctx)
		if err != nil {
			return err
		}
		for _, rec := range djsList {
			live[handlers.ScopedKey(rec.WorkspaceID, rec.HandlerKey, rec.Version)] = true
			if !registry.HasScoped(rec.WorkspaceID, rec.HandlerKey, rec.Version) {
				if h, err := buildDJSHandler(ctx, rec, djsRuntime); err == nil {
					_ = registry.RegisterScoped(rec.WorkspaceID, h)
				}
			}
		}
	}
	if wasmRuntime != nil && wasmFetch != nil {
		wasmList, err := store.ListWASMHandlers(ctx)
		if err != nil {
			return err
		}
		for _, rec := range wasmList {
			live[handlers.ScopedKey(rec.WorkspaceID, rec.HandlerKey, rec.Version)] = true
			if !registry.HasScoped(rec.WorkspaceID, rec.HandlerKey, rec.Version) {
				if h, err := buildWASMHandler(rec, wasmRuntime, wasmFetch); err == nil {
					_ = registry.RegisterScoped(rec.WorkspaceID, h)
				}
			}
		}
	}
	registry.PruneScoped(live)
	return nil
}

func loadCustomConnectors(ctx context.Context, store *storage.Store, catalog *ampconnectors.Catalog, allowInsecure bool) error {
	if store == nil || catalog == nil {
		return nil
	}
	catalog.SetCustomLookup(customLookup(store), allowInsecure)
	records, err := store.ListAllCustomConnectors(ctx)
	if err != nil {
		return err
	}
	for _, record := range records {
		var info providers.ProviderInfo
		if err := json.Unmarshal(record.ProviderInfoJSON, &info); err != nil {
			return fmt.Errorf("custom connector %s/%s: %w", record.WorkspaceID, record.ProviderKey, err)
		}
		if err := catalog.RegisterCustom(record.WorkspaceID, record.ProviderKey, info, allowInsecure); err != nil {
			return fmt.Errorf("custom connector %s/%s: %w", record.WorkspaceID, record.ProviderKey, err)
		}
	}
	return nil
}

func main() {
	addr := flag.String("addr", envOr("CONDUCTOR_ADDR", ":8080"), "HTTP listen address")
	dsn := flag.String("db", envOr("CONDUCTOR_DB", "conductor.db"), "Rhiza data directory")
	flag.Parse()

	if err := run(*addr, *dsn); err != nil {
		log.Fatal(err)
	}
}

func openStore(ctx context.Context, dir string) (*storage.Store, error) {
	_, name := os.LookupEnv("RHIZA_CLUSTER_NAME")
	_, uid := os.LookupEnv("RHIZA_CLUSTER_UID")
	origin, remote := os.LookupEnv("CONDUCTOR_RHIZA_SQL_URL")
	token, credential := os.LookupEnv("CONDUCTOR_RHIZA_SQL_TOKEN")
	insecure, configured := os.LookupEnv("CONDUCTOR_RHIZA_SQL_TEST_LOOPBACK_HTTP")
	if remote || credential || configured {
		if name || uid {
			return nil, errors.New("remote Rhiza SQL and managed embedded identity are mutually exclusive")
		}
		testLoopback := false
		if configured {
			var err error
			testLoopback, err = strconv.ParseBool(insecure)
			if err != nil {
				return nil, errors.New("invalid CONDUCTOR_RHIZA_SQL_TEST_LOOPBACK_HTTP")
			}
		}
		return storage.OpenRemote(ctx, origin, token, testLoopback)
	}
	if name || uid {
		return storage.OpenManaged(ctx)
	}
	config, err := rhizaConfig(dir)
	if err != nil {
		return nil, err
	}
	return storage.Open(ctx, config)
}

func run(addr, dsn string) (err error) {
	if config, ok := os.LookupEnv("CONDUCTOR_SERVICE_CONFIG"); ok {
		return runScheduled(addr, dsn, config)
	}
	ctx := context.Background()
	store, err := openStore(ctx, dsn)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	startup, finishStartup := context.WithTimeout(ctx, 90*time.Second)
	defer finishStartup()

	registry := handlers.NewRegistry()
	wasmRuntime := handlers.NewWASMRuntime(ctx)
	defer wasmRuntime.Close(ctx)
	djsRuntime, err := handlers.NewDJSRuntime(ctx)
	if err != nil {
		return fmt.Errorf("initialize djs runtime: %w", err)
	}
	defer djsRuntime.Close(ctx)

	wasmRegistry := strings.TrimSpace(os.Getenv("CONDUCTOR_WASM_REGISTRY"))
	allowedRegistries := strings.TrimSpace(os.Getenv("CONDUCTOR_WASM_REGISTRIES"))
	if wasmRegistry != "" {
		if allowedRegistries == "" {
			allowedRegistries = wasmRegistry
		} else {
			allowedRegistries = allowedRegistries + "," + wasmRegistry
		}
	}
	regUser := os.Getenv("CONDUCTOR_WASM_REGISTRY_USERNAME")
	regPass := os.Getenv("CONDUCTOR_WASM_REGISTRY_PASSWORD")
	regToken := os.Getenv("CONDUCTOR_WASM_REGISTRY_TOKEN")
	regPlain := strings.EqualFold(os.Getenv("CONDUCTOR_WASM_REGISTRY_PLAIN_HTTP"), "true")
	wasmFetch := newOCIWASMFetcher(allowedRegistries, regUser, regPass, regToken, regPlain)
	wasmPush := newOCIWASMPusher(wasmRegistry, regUser, regPass, regToken, regPlain)

	echo, err := handlers.NewFuncHandler(handlers.Manifest{Key: "payload.echo", Version: "1", DefaultTimeout: 30, Idempotency: "pure", ResourceClass: "small"}, func(_ context.Context, request handlers.Request) (handlers.Result, error) {
		return handlers.Result{Output: append([]byte(nil), request.Input...)}, nil
	})
	if err != nil {
		return err
	}
	if err := registry.Register(echo); err != nil {
		return err
	}
	if err := bento.RegisterHandlers(registry); err != nil {
		return err
	}
	registry.SetScopedLoader(scopedHandlerLoader(store, djsRuntime, wasmRuntime, wasmFetch))
	if err := loadStarlarkHandlers(startup, store, registry); err != nil {
		return err
	}
	if err := loadDJSHandlers(startup, store, registry, djsRuntime); err != nil {
		return err
	}
	if err := loadWASMHandlers(startup, store, registry, wasmRuntime, wasmFetch); err != nil {
		return err
	}

	catalog, err := ampconnectors.LoadCatalog()
	if err != nil {
		return fmt.Errorf("load connector catalog: %w", err)
	}
	if base := os.Getenv("BUSINESS_SERVICE_BASE_URL"); base != "" {
		catalog.SetBusinessClient(&ampconnectors.BusinessClient{BaseURL: base, Token: os.Getenv("BUSINESS_SERVICE_TOKEN")})
	}
	allowInsecureCustom := strings.EqualFold(os.Getenv("CONDUCTOR_ALLOW_INSECURE_CUSTOM_CONNECTORS"), "true")
	if err := loadCustomConnectors(startup, store, catalog, allowInsecureCustom); err != nil {
		return err
	}

	ssrfClient := ampconnectors.NewSSRFSafeHTTPClient(nil, allowInsecureCustom)
	connectorHandler, err := catalog.NewInvokeHandlerScoped("2", ssrfClient, nil)
	if err != nil {
		return err
	}
	if err := registry.Register(connectorHandler); err != nil {
		return err
	}

	service, err := executions.NewService(store, registry)
	if err != nil {
		return err
	}
	service.SetCallbackTarget(os.Getenv("CONDUCTOR_CALLBACK_URL"))
	if raw, enabled := os.LookupEnv("CONDUCTOR_DELEGATED_CHECK"); enabled {
		var cfg executions.DelegatedCheckConfig
		if json.Unmarshal([]byte(raw), &cfg) != nil {
			return errors.New("delegated check requires a JSON binding")
		}
		if err := service.EnableDelegatedCheck(cfg, os.Getenv("CONDUCTOR_DELEGATED_CLIENT_SECRET"), os.Getenv("CONDUCTOR_DELEGATED_APP_KEY")); err != nil {
			return err
		}
	}

	var goauthyClient *ampconnectors.GoauthyClient
	if goauthyURL := strings.TrimSpace(os.Getenv("CONDUCTOR_GOAUTHY_BASE_URL")); goauthyURL != "" {
		goauthyClient, err = ampconnectors.NewGoauthyClient(ampconnectors.GoauthyConfig{
			BaseURL:           goauthyURL,
			Issuer:            os.Getenv("CONDUCTOR_GOAUTHY_ISSUER"),
			ClientID:          os.Getenv("CONDUCTOR_GOAUTHY_CLIENT_ID"),
			ClientSecret:      os.Getenv("CONDUCTOR_GOAUTHY_CLIENT_SECRET"),
			Resource:          os.Getenv("CONDUCTOR_GOAUTHY_RESOURCE"),
			DPoPKeyFile:       os.Getenv("CONDUCTOR_GOAUTHY_DPOP_KEY_FILE"),
			AllowInsecureHTTP: strings.EqualFold(os.Getenv("CONDUCTOR_ALLOW_INSECURE_CONNECTOR_HTTP"), "true"),
		})
		if err != nil {
			return fmt.Errorf("configure goauthy client: %w", err)
		}
		service.SetTokenExchanger(goauthyClient)
	}
	service.SetHostProxy(func(workspaceID, credentialRef, delegationToken string, expiresAt time.Time) handlers.HostConnectorFunc {
		return func(callCtx context.Context, callInput json.RawMessage) (json.RawMessage, error) {
			return catalog.ExecuteProxyCall(callCtx, workspaceID, credentialRef, delegationToken, expiresAt, goauthyClient, ssrfClient, callInput)
		}
	})

	var manifests []storage.StartupManifest
	for _, manifest := range registry.Manifests() {
		manifests = append(manifests, storage.StartupManifest{Key: manifest.Key, Version: manifest.Version, Value: manifest})
	}
	for _, provider := range catalog.Names() {
		if info, err := catalog.Info(provider); err == nil {
			manifests = append(manifests, storage.StartupManifest{Key: provider, Value: info})
		}
	}
	if err := store.SyncManifests(startup, manifests); err != nil {
		return fmt.Errorf("sync startup manifests: %w", err)
	}
	finishStartup()

	callbackDelivery := &callbacks.Delivery{Store: store, Token: os.Getenv("CONDUCTOR_CALLBACK_TOKEN")}
	workerCtx, stopWorker := context.WithCancel(ctx)
	callbackDone := make(chan struct{})
	defer func() { <-callbackDone }()
	go func() {
		defer close(callbackDone)
		var cbNotify <-chan uint64
		if ch, cancelWatch, err := store.Persistence().WatchTables("callback_deliveries"); err == nil {
			cbNotify = ch
			defer cancelWatch()
		}
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-workerCtx.Done():
				return
			case _, ok := <-cbNotify:
				if !ok {
					cbNotify = nil
					continue
				}
				if err := callbackDelivery.RunOnce(workerCtx); err != nil {
					log.Printf("callback delivery: %v", err)
				}
			case <-ticker.C:
				if err := callbackDelivery.RunOnce(workerCtx); err != nil {
					log.Printf("callback delivery: %v", err)
				}
			}
		}
	}()

	done := startExecutionProcessing(workerCtx, service, store, os.Getenv("CONDUCTOR_WORKER_ID"), 250*time.Millisecond)
	handlerSyncDone := make(chan struct{})
	defer func() { stopWorker(); <-done; <-handlerSyncDone }()
	go func() {
		defer close(handlerSyncDone)
		ch, cancelWatch, err := store.Persistence().WatchTables("starlark_handlers", "djs_handlers", "wasm_handlers")
		if err != nil {
			return
		}
		defer cancelWatch()
		for {
			select {
			case <-workerCtx.Done():
				return
			case _, ok := <-ch:
				if !ok {
					return
				}
				syncCtx, cancelSync := context.WithTimeout(workerCtx, 10*time.Second)
				if err := syncDynamicHandlers(syncCtx, store, registry, djsRuntime, wasmRuntime, wasmFetch); err != nil && workerCtx.Err() == nil {
					log.Printf("sync dynamic handlers: %v", err)
				}
				cancelSync()
			}
		}
	}()
	log.Printf("conductor listening on %s with %d connector providers", addr, len(catalog.Names()))
	srv := newServer(service, registry, catalog)
	srv.store = store
	srv.wasmRuntime = wasmRuntime
	srv.djsRuntime = djsRuntime
	srv.wasmFetch = wasmFetch
	srv.wasmPush = wasmPush
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           store.Persistence().WithGuardProbe(srv, os.Getenv("CONDUCTOR_LIVE_HANDOFF") == "true"),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	serverErr := make(chan error, 1)
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()
	select {
	case err := <-serverErr:
		if err != nil {
			return err
		}
	case <-signalCtx.Done():
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 15*time.Second)
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("http shutdown: %v", err)
		}
		cancelShutdown()
	}
	return nil
}

func startExecutionProcessing(ctx context.Context, service *executions.Service, store *storage.Store, workerID string, interval time.Duration) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		var workerDone chan struct{}
		if workerID != "" {
			workerDone = make(chan struct{})
			go func() {
				defer close(workerDone)
				if err := service.RunWorker(ctx, workerID, interval, time.Minute); err != nil && !errors.Is(err, context.Canceled) {
					log.Printf("execution worker: %v", err)
				}
			}()
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if err := store.RecoverExpiredExecutions(ctx, time.Now().UTC()); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("execution expiry sweep: %v", err)
			}
			if workerID == "" {
				if err := store.RecoverExpiredInlineLeases(ctx, time.Now().UTC()); err != nil && !errors.Is(err, context.Canceled) {
					log.Printf("inline lease expiry sweep: %v", err)
				}
			}
			select {
			case <-ctx.Done():
				if workerDone != nil {
					<-workerDone
				}
				return
			case <-ticker.C:
			}
		}
	}()
	return done
}

func rhizaConfig(dataDir string) (persistence.Config, error) {
	config := persistence.Config{
		ClusterID:            envOr("CONDUCTOR_RHIZA_CLUSTER_ID", "conductor"),
		NodeID:               envOr("CONDUCTOR_RHIZA_NODE_ID", "n1"),
		DataDir:              dataDir,
		BindAddr:             envOr("CONDUCTOR_RHIZA_BIND_ADDR", "127.0.0.1:0"),
		PeerAddr:             envOr("CONDUCTOR_RHIZA_PEER_ADDR", "127.0.0.1:0"),
		AdminToken:           os.Getenv("CONDUCTOR_RHIZA_ADMIN_TOKEN"),
		PeerToken:            os.Getenv("CONDUCTOR_RHIZA_PEER_TOKEN"),
		ObjStoreProvider:     os.Getenv("CONDUCTOR_RHIZA_S3_PROVIDER"),
		ObjStoreEndpoint:     os.Getenv("CONDUCTOR_RHIZA_S3_ENDPOINT"),
		ObjStoreBucket:       os.Getenv("CONDUCTOR_RHIZA_S3_BUCKET"),
		ObjStorePrefix:       os.Getenv("CONDUCTOR_RHIZA_S3_PREFIX"),
		ObjStoreRegion:       os.Getenv("CONDUCTOR_RHIZA_S3_REGION"),
		ObjStoreAccessKey:    os.Getenv("CONDUCTOR_RHIZA_S3_ACCESS_KEY"),
		ObjStoreSecretKey:    os.Getenv("CONDUCTOR_RHIZA_S3_SECRET_KEY"),
		ObjStoreSessionToken: os.Getenv("CONDUCTOR_RHIZA_S3_SESSION_TOKEN"),
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_S3_INSECURE"); value != "" {
		insecure, err := strconv.ParseBool(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_S3_INSECURE: %w", err)
		}
		config.ObjStoreInsecure = insecure
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_LOCAL"); value != "" {
		local, err := strconv.ParseBool(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_LOCAL: %w", err)
		}
		config.Local = local
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_DURABILITY"); value != "" {
		config.ObjStoreDurability = persistence.ObjectStoreDurability(value)
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_ARCHIVE_COMPRESSION"); value != "" {
		compress, err := strconv.ParseBool(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_ARCHIVE_COMPRESSION: %w", err)
		}
		config.ObjStoreArchiveCompression = compress
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_ARCHIVE_INLINE"); value != "" {
		inline, err := strconv.ParseBool(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_ARCHIVE_INLINE: %w", err)
		}
		config.ObjStoreArchiveInline = inline
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_GC_INTERVAL"); value != "" {
		d, err := time.ParseDuration(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_GC_INTERVAL: %w", err)
		}
		config.ObjStoreGCInterval = d
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_GC_GRACE_PERIOD"); value != "" {
		d, err := time.ParseDuration(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_GC_GRACE_PERIOD: %w", err)
		}
		config.ObjStoreGCGracePeriod = d
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_CHECKPOINT_RETAIN_COUNT"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_CHECKPOINT_RETAIN_COUNT: %w", err)
		}
		config.CheckpointRetainCount = n
	}
	if value := os.Getenv("CONDUCTOR_RHIZA_BATCH_DELAY"); value != "" {
		d, err := time.ParseDuration(value)
		if err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_BATCH_DELAY: %w", err)
		}
		config.ObjStoreBatchDelay = d
	}
	if config.ObjStoreEndpoint != "" && config.ObjStoreProvider == "" {
		config.ObjStoreProvider = "s3"
	}
	if raw := os.Getenv("CONDUCTOR_RHIZA_MEMBERS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &config.Members); err != nil {
			return persistence.Config{}, fmt.Errorf("parse CONDUCTOR_RHIZA_MEMBERS: %w", err)
		}
	}
	return config, nil
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
