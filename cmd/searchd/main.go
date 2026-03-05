// Command searchd is the gRPC server for the universal-search service.
//
// It wires together the retrieval, ranking, caching, and ingestion components
// and serves search queries over gRPC. In production, it runs as a Kubernetes
// deployment behind an Envoy sidecar that handles TLS termination and load
// balancing.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/dash-evals/universal-search/internal/cache"
	"github.com/dash-evals/universal-search/internal/index"
	"github.com/dash-evals/universal-search/internal/ranking"
)

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	port := envOrDefault("GRPC_PORT", "50051")
	esURL := envOrDefault("ELASTICSEARCH_URL", "http://localhost:9200")
	mcAddr := envOrDefault("MEMCACHED_ADDR", "localhost:11211")

	esClient, err := index.NewClient(esURL, logger)
	if err != nil {
		logger.Fatal("failed to create ES client", zap.Error(err))
	}

	ctx := context.Background()
	if err := esClient.EnsureIndex(ctx, "dash-content-2026.04"); err != nil {
		logger.Warn("index creation skipped", zap.Error(err))
	}

	scorer := ranking.NewHybridScorer(ranking.DefaultAlpha)
	resultCache := cache.NewResultCache(mcAddr, 60, logger)

	logger.Info("search components initialized",
		zap.String("es_url", esURL),
		zap.String("memcached", mcAddr),
		zap.Float64("scoring_alpha", ranking.DefaultAlpha),
	)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", port))
	if err != nil {
		logger.Fatal("failed to listen", zap.String("port", port), zap.Error(err))
	}

	grpcServer := grpc.NewServer()

	// Register the health check service for Kubernetes readiness probes.
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, healthServer)
	healthServer.SetServingStatus("search.SearchService", healthpb.HealthCheckResponse_SERVING)

	// Enable gRPC reflection for development tooling (grpcurl, etc.)
	reflection.Register(grpcServer)

	// Start the metrics flush loop in the background.
	metricsCtx, metricsCancel := context.WithCancel(context.Background())
	defer metricsCancel()

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-metricsCtx.Done():
				return
			case <-ticker.C:
				hitRate := resultCache.HitRate()
				logger.Info("cache_stats", zap.Float64("hit_rate", hitRate))
			}
		}
	}()

	// Graceful shutdown on SIGTERM/SIGINT
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		sig := <-sigCh
		logger.Info("shutting down", zap.String("signal", sig.String()))
		healthServer.SetServingStatus("search.SearchService", healthpb.HealthCheckResponse_NOT_SERVING)
		grpcServer.GracefulStop()
	}()

	logger.Info("starting gRPC server", zap.String("port", port))
	if err := grpcServer.Serve(lis); err != nil {
		logger.Fatal("gRPC server error", zap.Error(err))
	}

	_ = scorer // used in production handler wiring, omitted from this skeleton
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
