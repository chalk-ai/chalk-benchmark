package cmd

import (
	"fmt"
	"math"
	_ "net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chalk-ai/chalk-benchmark/parse"
	"github.com/chalk-ai/chalk-benchmark/report"
	"github.com/chalk-ai/ghz/runner"
	"github.com/samber/lo"
	"github.com/spf13/pflag"

	"log/slog"

	_ "github.com/goccy/go-json"
	progress "github.com/schollz/progressbar/v3"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var version string

type PlannerOptions struct {
	UseNativeSql          bool
	StaticUnderscoreExprs bool
}

func pbar(t time.Duration, rampDuration time.Duration, wg *sync.WaitGroup, stepDescription string) {
	defer wg.Done()
	rampBar := progress.NewOptions(
		int(rampDuration.Seconds()),
		progress.OptionSetPredictTime(false),
		progress.OptionFullWidth(),
	)
	if float64(rampDuration) != 0 {
		fmt.Println("Ramping up load test...")
		for i := int64(0); i < int64(rampDuration.Seconds()); i++ {
			err := rampBar.Add(1)
			if err != nil {
				fmt.Printf("Failed to update progress bar with err: %s\n", err)
				os.Exit(1)
			}
			time.Sleep(1 * time.Second)
		}
	}
	bar := progress.NewOptions(
		int(t.Seconds()),
		progress.OptionSetPredictTime(false),
		progress.OptionFullWidth(),
	)
	fmt.Printf("\n%s\n", stepDescription)
	for i := int64(0); i < int64(t.Seconds()); i++ {
		err := bar.Add(1)
		if err != nil {
			fmt.Printf("Failed to update progress bar with err: %s\n", err)
			os.Exit(1)
		}
		time.Sleep(1 * time.Second)
	}
}

var rootCmd = &cobra.Command{
	Use:   "chalk-benchmark --client-id <client_id> --client-secret <client_secret> --rps <rps> --duration <duration> --in user.id=1 --out user.email",
	Short: "Run load test for chalk grpc",
	Long:  `This should be run on a node close to the client's sandbox`,
	Run: func(cmd *cobra.Command, args []string) {
		if versionFlag {
			fmt.Printf("Version %s\n", version)
			os.Exit(0)
		}
		if debug {
			slog.SetLogLoggerLevel(slog.LevelDebug)
		}
		if err := parse.SetInputCompression(inputCompression); err != nil {
			fmt.Printf("%s\n", err)
			os.Exit(1)
		}
		rampDurationSeconds := uint(math.Floor(float64(rampDuration / time.Second)))
		if rampDurationSeconds == 1 {
			fmt.Print("Ramp duration must either be 0 or greater than 1 second\n")
			os.Exit(1)
		}
		grpcHost, accessToken, targetEnvironment := AuthenticateUser(host, clientId, clientSecret, environment)
		slog.Debug(fmt.Sprintf("grpcHost: %s, targetEnvironment: %s", grpcHost, targetEnvironment))

		// Writes embedded protos to tmp directory
		authHeaders := map[string]string{
			"authorization":           fmt.Sprintf("Bearer %s", accessToken),
			"x-chalk-env-id":          targetEnvironment,
			"x-chalk-deployment-type": "engine-grpc",
		}
		if resourceGroup != "" {
			authHeaders["x-chalk-resource-group"] = resourceGroup
		}

		globalHeaders := []runner.Option{
			runner.WithMetadata(authHeaders),
			runner.WithReflectionMetadata(authHeaders),
			runner.WithAsync(true),
			runner.WithConnections(numConnections),
			runner.WithCPUs(uint(cpus)),
			runner.WithTimeout(timeout),
			runner.WithAsync(true),
			runner.WithConcurrency(concurrency),
			runner.WithInsecure(insecureQueryHost),
			runner.WithSkipTLSVerify(skipTLS),
			runner.WithP99_9(p99_9),
			runner.WithDataSamplingRate(dataSampleRate),
			runner.WithInitialWindowSize(int32(initialWindowSize)),
			runner.WithInitialConnWindowSize(int32(initialConnWindowSize)),
		}

		globalHeaders = append(globalHeaders, engineDescriptorOptions()...)

		if maxDetails > 0 {
			globalHeaders = append(globalHeaders, runner.WithMaxResults(maxDetails))
		}

		// Add logger if debug mode is enabled
		if debug {
			handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
				Level: slog.LevelDebug,
			})
			logger := slog.New(handler)
			globalHeaders = append(globalHeaders, runner.WithLogger(runner.NewSlogAdapter(logger)))
			slog.Debug("Debug logging enabled for runner")
		}
		slog.Debug(fmt.Sprintf("numConnections: %s, timeout: %s, concurrency: %s, insecure: %b, skipTLSVerify: %b", numConnections, timeout, concurrency, insecureQueryHost, skipTLS))

		// Warn about reservoir sampling if max-details is set
		if maxDetails > 0 {
			var estimatedTotalRequests int64
			segments, err := parse.ParseLoadSegments(rps)
			if err == nil && segments != nil {
				for _, seg := range segments {
					estimatedTotalRequests += int64(seg.RPS * seg.Duration.Seconds())
				}
			} else {
				rpsVal, err := strconv.ParseInt(rps, 10, 64)
				if err == nil {
					estimatedTotalRequests = rpsVal * int64(benchmarkDuration.Seconds())
				}
			}
			if estimatedTotalRequests > int64(maxDetails) {
				fmt.Printf("Warning: estimated total requests (~%d) exceeds --max-details limit (%d). Reservoir sampling will be used to maintain a representative sample of %d data points.\n",
					estimatedTotalRequests, maxDetails, maxDetails)
			}
		}

		var benchmarkRunner []BenchmarkFunction
		var result *runner.Report

		switch lo.Ternary(test, "test", lo.Ternary(uploadFeatures, "upload", lo.Ternary(inputFile != "", "query_file", "query"))) {
		case "test":
			benchmarkRunner = BenchmarkPing(grpcHost, globalHeaders)
		case "upload":
			benchmarkRunner = BenchmarkUploadFeatures(
				grpcHost,
				globalHeaders,
				uploadFeaturesFile,
				rps,
				benchmarkDuration,
				rampDuration,
			)
		case "query_file":
			onlineQueryContext := parse.ProcessOnlineQueryContext(useNativeSql, staticUnderscoreExprs, queryName, queryNameVersion, tags, storePlanStages)
			queryOutputs := parse.ProcessOutputs(output)

			// Create parquet input source (lazy or pre-materialized)
			var inputSource parse.InputSource
			var err error

			if filepath.Ext(inputFile) == ".json" {
				jsonBytes := parse.ProcessJSONInputs(inputFile)
				inputSource, err = parse.NewCLIInputSourceFromBytes(jsonBytes, queryOutputs, onlineQueryContext)
			} else if lazy {
				// only supported for json currently
				inputSource, err = parse.NewQueuedLazyParquetInputSource(
					inputFile,
					chunkSize,
					lazyLoadBufferSize,
					lazyLoadQueueSize,
					queryOutputs,
					onlineQueryContext,
				)
			} else {
				inputSource, err = parse.NewPreMaterializedParquetInputSource(
					inputFile,
					chunkSize,
					queryOutputs,
					onlineQueryContext,
				)
			}
			if err != nil {
				fmt.Printf("Failed to create file input source: %s\n", err)
				os.Exit(1)
			}

			benchmarkRunner = BenchmarkQuery(
				grpcHost,
				globalHeaders,
				inputSource,
				rps,
				benchmarkDuration,
				rampDuration,
				traceSampleRate,
				authHeaders,
			)
		case "query":
			// Parse inputRaw into input map
			input = parseInputArray(inputRaw)
			onlineQueryContext := parse.ProcessOnlineQueryContext(useNativeSql, staticUnderscoreExprs, queryName, queryNameVersion, tags, storePlanStages)
			queryOutputs := parse.ProcessOutputs(output)

			// Create CLI input source
			inputSource, err := parse.NewCLIInputSource(
				inputStr,
				inputNum,
				input,
				chunkSize,
				queryOutputs,
				onlineQueryContext,
			)
			if err != nil {
				fmt.Printf("Failed to create CLI input source: %s\n", err)
				os.Exit(1)
			}

			benchmarkRunner = BenchmarkQuery(
				grpcHost,
				globalHeaders,
				inputSource,
				rps,
				benchmarkDuration,
				rampDuration,
				traceSampleRate,
				authHeaders,
			)
		}

		result = RunBenchmarks(benchmarkRunner)

		report.PrintReport(result, rampDuration)
		report.SaveReport(outputFile, result, includeRequestMetadata, report.ReportTypeHTML, skipParquet)
		if jsonOutputFile != "" {
			report.SaveReport(jsonOutputFile, result, includeRequestMetadata, report.ReportTypeJSON, skipParquet)
		}
	},
}

func Execute() {
	err := rootCmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

func normalizeFlagNames(_ *pflag.FlagSet, name string) pflag.NormalizedName {
	switch name {
	case "host":
		name = "api-host"
		break
	case "insecure-query-host":
		name = "insecure"
		break
	case "batch-size":
		name = "chunk-size"
	default:
		name = strings.Replace(name, "_", "-", -1)
		break
	}
	return pflag.NormalizedName(name)
}

func parseInputArray(inputRaw []string) map[string]string {
	result := make(map[string]string)
	for _, item := range inputRaw {
		parts := strings.SplitN(item, "=", 2)
		if len(parts) == 2 {
			result[parts[0]] = parts[1]
		}
	}
	return result
}

// benchmark parameters
var test bool
var rps string
var benchmarkDuration time.Duration
var rampDuration time.Duration
var numConnections uint
var concurrency uint
var timeout time.Duration
var outputFile string
var jsonOutputFile string
var chunkSize int64

// environment & client parameters
var host string
var insecureQueryHost bool
var skipTLS bool
var queryHost string
var environment string
var clientId string
var clientSecret string
var resourceGroup string

// input & output parameters
var input map[string]string
var inputRaw []string
var inputStr map[string]string
var inputNum map[string]int64
var inputFile string
var randomSampling bool
var pkeys []string
var output []string
var tags []string
var uploadFeatures bool
var uploadFeaturesFile string
var queryName string
var queryNameVersion string
var token string

// planner options
var useNativeSql bool
var staticUnderscoreExprs bool

// other parameters
var includeRequestMetadata bool
var verbose bool
var noProgress bool
var debug bool
var versionFlag bool
var storePlanStages bool

// p50, p95, p99, p99.9 buckets
var p50 bool
var p95 bool
var p99 bool
var p99_9 bool
var percentileWindow time.Duration

// sampling rates
var traceSampleRate float64
var dataSampleRate float64

// input source options
var lazy bool
var inputCompression string
var lazyLoadBufferSize int
var lazyLoadQueueSize int

// payload capture
var capturePayloads bool

// scaling options
var cpus int
var maxDetails int
var skipParquet bool

// HTTP/2 flow control
var initialWindowSize int
var initialConnWindowSize int

func init() {
	viper.AutomaticEnv()
	flags := rootCmd.Flags()
	flags.SetNormalizeFunc(normalizeFlagNames)

	// benchmark parameters
	flags.BoolVarP(&test, "test", "t", false, "Ping the GRPC engine to make sure the benchmarking tool can reach the engine.")
	flags.StringVarP(&rps, "rps", "r", "1", "Number of requests per second. Can be a number (e.g., '1000') or a time-varying load pattern (e.g., '1h@1000,30m@2000').")
	flags.DurationVarP(&benchmarkDuration, "duration", "d", time.Duration(60.0*float64(time.Second)), "Amount of time to run the ramp up for the benchmark (only applies if the RPS>20)")
	flags.DurationVar(&rampDuration, "ramp_duration", time.Duration(0*float64(time.Second)), "Amount of time to run the benchmark (for example, '60s').")
	flags.UintVar(&numConnections, "num_connections", 16, "The number of gRPC connections used by the tool.")
	flags.UintVar(&concurrency, "concurrency", 16, "Number of workers (concurrency) for requests.")
	flags.DurationVar(&timeout, "timeout", 20*time.Second, "Timeout for requests.")
	flags.StringVar(&outputFile, "output_file", "result.html", "Output filename for the saved report.")
	flags.StringVar(&jsonOutputFile, "json_output_file", "", "If specified, save the report as an additional file in JSON format.")
	flags.StringVar(&token, "token", os.Getenv("CHALK_BENCHMARK_TOKEN"), "jwt to use for the request—if this is provided the client_id and client_secret will be ignored.")
	flags.Int64Var(&chunkSize, "chunk_size", 1, "Only matters if a parquet input file has been provided. Runs queries on chunks of the parquet data.")

	// environment & client parameters
	flags.StringVar(&host, "api-host", "https://api.chalk.ai", "API server url—in host cases, this default will work.")
	flags.StringVar(&queryHost, "query_host", "", "query server url—in host cases, this default will work.")
	flags.BoolVar(&insecureQueryHost, "insecure", false, "whether to run the client without TLS—can be useful when making requests directly to the engine.")
	flags.BoolVar(&skipTLS, "skip_tls", false, "skip tls verification for self signed cert.")
	flags.StringVar(&environment, "environment", "", "Environment for the client.")
	flags.StringVarP(&clientId, "client_id", "c", os.Getenv("CHALK_CLIENT_ID"), "client_id for your environment.")
	flags.StringVarP(&clientSecret, "client_secret", "s", os.Getenv("CHALK_CLIENT_SECRET"), "client_secret for your environment.")
	flags.StringVar(&resourceGroup, "resource-group", "", "Resource group to add as x-chalk-resource-group header.")

	// input & output parameters
	flags.StringArrayVar(&inputRaw, "in", nil, "input features to the online query, for instance: 'user.id=xwdw' or 'user.name=John'. This flag will try to convert inputs to the right type. Supports array notation like 'user.id=[1,2,3,4]' for multiple values. Can be specified multiple times. If you need to explicitly pass in a number or string, use the `in-num` or `in-str` flag.")
	flags.StringVar(&inputFile, "in_file", "", "input features to the online query through a parquet file—columns should be valid feature names")
	flags.BoolVar(&randomSampling, "random_sampling", false, "when enabled, randomly samples from the pre-encoded input list instead of cycling through sequentially")
	flags.StringVar(&inputCompression, "input_compression", string(parse.CompressionLZ4), fmt.Sprintf("Arrow IPC compression applied to query inputs before they are sent. One of %v. Defaults to lz4, matching the Chalk Python client; use 'none' to reproduce numbers from before this flag existed.", parse.CompressionValues))
	flags.BoolVar(&lazy, "lazy", false, "when enabled with parquet input, uses lazy loading with a circular buffer instead of loading all batches into memory (default: pre-materialize all batches)")
	flags.IntVar(&lazyLoadBufferSize, "lazy_load_buffer_size", 1000, "number of batches to keep in memory when using lazy loading for parquet files (higher = more memory, more headroom for high RPS)")
	flags.IntVar(&lazyLoadQueueSize, "lazy_load_queue_size", 15000, "number of pre-marshaled requests to buffer in the queue for lazy loading (default: 15000 = ~1.5s buffer at 10k QPS)")
	flags.StringToStringVar(&inputStr, "in_str", nil, "string input features to the online query, for instance: 'user.id=xwdw,user.name'John'. Supports array notation like 'user.id=[a,b,c,d]' for multiple values.")
	flags.StringToInt64Var(&inputNum, "in_num", nil, "numeric input features to the online query, for instance 'user.id=1,user.age=28'. Note that array notation is supported in the --in flag for numeric arrays.")
	flags.StringArrayVar(&output, "out", nil, "target output features for the online query, for instance: 'user.is_fraud'.")
	flags.StringArrayVar(&tags, "tag", nil, "Tags to add to the online query: e.g. '--tag test'.")
	flags.BoolVar(&uploadFeatures, "upload_features", false, "Whether to upload features to Chalk.")
	flags.StringVar(&uploadFeaturesFile, "upload_features_file", "", "File containing features to upload to Chalk.")
	flags.StringVar(&queryName, "query_name", "", "Query name for the benchmark query.")
	flags.StringVar(&queryNameVersion, "query_name_version", "", "Query name version for the benchmark query.")

	// planner options
	flags.BoolVar(&useNativeSql, "native_sql", false, "Whether to use the `use_native_sql_operators` planner option—defaults to whatever is set for environment.")
	flags.BoolVar(&staticUnderscoreExprs, "static_underscore", true, "Whether to use the `static_underscore_expressions` planner option—defaults to whatever is set for environment.")

	// other parameters
	flags.BoolVar(&includeRequestMetadata, "include_request_md", false, "Whether to include request metadata in the report: this defaults to false since a true value includes the auth token.")
	flags.BoolVar(&verbose, "verbose", false, "Whether to print verbose output.")
	flags.BoolVar(&versionFlag, "version", false, "print out the cli verison.")
	flags.BoolVar(&noProgress, "no-progress", false, "Whether to print verbose output.")
	flags.BoolVar(&debug, "debug", false, "enable debug.")
	flags.BoolVar(&storePlanStages, "store-plan-stages", false, "Whether to store the plan tags in the report—this is only useful for debugging: should never be used in an actual benchmark.")

	// p50, p95, p99, p99.9 buckets
	flags.BoolVar(&p50, "p50", false, "The amount of time to use in bucketing P50—the default is to not include P50 in the chart")
	flags.BoolVar(&p95, "p95", false, "The amount of time to use in bucketing P95—the default is to not include P95 in the chart")
	flags.BoolVar(&p99, "p99", false, "The amount of time to use in bucketing P99—the default is to not include P99 in the chart")
	// Due to the nature of using such a high percentile with rounding/truncating + time measurements, it's recommended to use this with benchmarks > 1k queries total, ideally > 10k.
	flags.BoolVar(&p99_9, "p99_9", false, "Determines whether or not to calculate p99.9 in the results. Also the amount of time to use in bucketing P99.9—the default is to not include P99.9 in the chart")
	flags.DurationVar(&percentileWindow, "percentile-window", time.Duration(5.0*float64(time.Second)), "The amount of time to use in bucketing P99—the default is to not include P99 in the chart")

	// trace sampling
	flags.Float64Var(&traceSampleRate, "trace-sample-rate", 0.0, "Sample rate for trace collection (0.0-1.0). When set, each request will randomly enable tracing based on this probability.")

	// payload capture
	flags.Float64Var(&dataSampleRate, "data-sample-rate", 0.0, "Sample request and response payloads for display in HTML report.")

	// scaling options
	flags.IntVar(&cpus, "cpus", runtime.NumCPU(), "Number of CPUs to use (sets GOMAXPROCS). Defaults to all available CPUs.")
	flags.IntVar(&maxDetails, "max-details", 0, "Maximum number of per-request data points to store in memory. 0 = use ghz default (100M). Recommended for long runs: 1000000. Uses reservoir sampling to maintain a representative sample.")
	flags.BoolVar(&skipParquet, "skip-parquet", false, "Skip writing the parquet output file. Useful for long-running benchmarks where the parquet file would be too large.")
	flags.IntVar(&initialWindowSize, "initial-window-size", 4*1024*1024, "HTTP/2 stream-level initial flow control window size in bytes. Default 4MB. Increase if seeing high response_tx_duration at high QPS.")
	flags.IntVar(&initialConnWindowSize, "initial-conn-window-size", 32*1024*1024, "HTTP/2 connection-level initial flow control window size in bytes. Default 32MB. Increase if seeing high response_tx_duration at high QPS")
}
