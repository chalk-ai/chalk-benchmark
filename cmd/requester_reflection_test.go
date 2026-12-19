package cmd

import (
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/grpcreflect"
	commonv1 "github.com/chalk-ai/chalk-go/gen/chalk/common/v1"
	"github.com/chalk-ai/chalk-go/gen/chalk/engine/v1/enginev1connect"
	"github.com/chalk-ai/ghz/runner"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/protobuf/proto"
)

// startQueryServer serves chalk.engine.v1.QueryService over h2c, the way
// engine-proxy does, optionally with gRPC server reflection.
func startQueryServer(t *testing.T, withReflection bool) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(enginev1connect.NewQueryServiceHandler(enginev1connect.UnimplementedQueryServiceHandler{}))
	if withReflection {
		reflector := grpcreflect.NewStaticReflector(enginev1connect.QueryServiceName)
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h2c.NewHandler(mux, &http2.Server{}), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })
	return lis.Addr().String()
}

// newOnlineQueryBulkRequester builds the requester the way cmd/root.go and
// BenchmarkQuery do.
func newOnlineQueryBulkRequester(t *testing.T, addr string) error {
	t.Helper()
	body, err := proto.Marshal(&commonv1.OnlineQueryBulkRequest{})
	if err != nil {
		t.Fatal(err)
	}
	authHeaders := map[string]string{
		"authorization":           "Bearer fake-token",
		"x-chalk-env-id":          "test-env",
		"x-chalk-deployment-type": "engine-grpc",
	}
	opts := append([]runner.Option{
		runner.WithMetadata(authHeaders),
		runner.WithReflectionMetadata(authHeaders),
		runner.WithInsecure(true),
		runner.WithTimeout(5 * time.Second),
	}, engineDescriptorOptions()...)
	opts = append(opts, runner.WithBinaryData(body), runner.WithTotalRequests(1))
	cfg, err := runner.NewConfig(
		strings.TrimPrefix(enginev1connect.QueryServiceOnlineQueryBulkProcedure, "/"),
		addr,
		opts...,
	)
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	_, err = runner.NewRequester(cfg)
	return err
}

func TestNewRequesterWithoutServerReflection(t *testing.T) {
	addr := startQueryServer(t, false)
	if err := newOnlineQueryBulkRequester(t, addr); err != nil {
		t.Fatalf("NewRequester against a server without reflection: %v", err)
	}
}

// Control: the same requester succeeds when the server offers reflection, so a
// failure above is caused by reflection alone.
func TestNewRequesterWithServerReflection(t *testing.T) {
	addr := startQueryServer(t, true)
	if err := newOnlineQueryBulkRequester(t, addr); err != nil {
		t.Fatalf("NewRequester against a server with reflection: %v", err)
	}
}
