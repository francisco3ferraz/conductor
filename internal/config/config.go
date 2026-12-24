// Package config loads and checks the settings of the masters and workers.
package config

import (
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/spf13/viper"
	"go.uber.org/zap"
)

type Profile string

const (
	ProfileDevelopment Profile = "development"
	ProfileStaging     Profile = "staging"
	ProfileProduction  Profile = "production"
)

type Config struct {
	Profile   Profile         `mapstructure:"profile"`
	Cluster   ClusterConfig   `mapstructure:"cluster"`
	Raft      RaftConfig      `mapstructure:"raft"`
	GRPC      GRPCConfig      `mapstructure:"grpc"`
	Worker    WorkerConfig    `mapstructure:"worker"`
	Scheduler SchedulerConfig `mapstructure:"scheduler"`
	Log       LogConfig       `mapstructure:"log"`
	Security  SecurityConfig  `mapstructure:"security"`
	Metrics   MetricsConfig   `mapstructure:"metrics"`
	Webhook   WebhookConfig   `mapstructure:"webhook"`
}

type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}

type ValidationErrors []ValidationError

func (ve ValidationErrors) Error() string {
	var sb strings.Builder
	sb.WriteString("configuration validation failed:\n")
	for _, err := range ve {
		sb.WriteString(fmt.Sprintf("  - %s\n", err.Error()))
	}
	return sb.String()
}

func (ve ValidationErrors) orNil() error {
	if len(ve) == 0 {
		return nil
	}
	return ve
}

type ClusterConfig struct {
	NodeID        string `mapstructure:"node_id"`
	BindAddr      string `mapstructure:"bind_addr"`      // Raft only; the other ports listen on every interface
	AdvertiseHost string `mapstructure:"advertise_host"` // Host other nodes reach this one at; Load takes it from BindAddr if unset
	RaftDir       string `mapstructure:"raft_dir"`
	Bootstrap     bool   `mapstructure:"bootstrap"`
	JoinAddr      string `mapstructure:"join_addr"` // The leader's gRPC address, not its Raft one
	HTTPPort      int    `mapstructure:"http_port"`
}

type RaftConfig struct {
	HeartbeatTimeout  time.Duration `mapstructure:"heartbeat_timeout"`
	ElectionTimeout   time.Duration `mapstructure:"election_timeout"`
	BarrierTimeout    time.Duration `mapstructure:"barrier_timeout"`
	SnapshotInterval  time.Duration `mapstructure:"snapshot_interval"`
	SnapshotThreshold uint64        `mapstructure:"snapshot_threshold"`
	ApplyTimeout      time.Duration `mapstructure:"apply_timeout"`
}

type GRPCConfig struct {
	MasterPort int `mapstructure:"master_port"`
	WorkerPort int `mapstructure:"worker_port"`
}

type WorkerConfig struct {
	WorkerID          string        `mapstructure:"worker_id"`
	AdvertiseHost     string        `mapstructure:"advertise_host"` // Host masters reach this worker at
	MasterAddrs       []string      `mapstructure:"master_addrs"`   // Every master; the worker finds the leader among them
	HeartbeatInterval time.Duration `mapstructure:"heartbeat_interval"`
	HeartbeatTimeout  time.Duration `mapstructure:"heartbeat_timeout"` // Read by the leader, which removes workers silent for this long
	MaxConcurrentJobs int           `mapstructure:"max_concurrent_jobs"`
	ShutdownDelay     time.Duration `mapstructure:"shutdown_delay"` // How long held jobs get to finish on shutdown, before they are cancelled
	HTTPPort          int           `mapstructure:"http_port"`
}

type SchedulerConfig struct {
	SchedulingPolicy  string        `mapstructure:"scheduling_policy"`  // round-robin or least-loaded
	AssignmentTimeout time.Duration `mapstructure:"assignment_timeout"` // Bounds each push and cancel sent to a worker
	MaxAttempts       int           `mapstructure:"max_attempts"`
	MaxPendingJobs    int           `mapstructure:"max_pending_jobs"` // Submissions beyond this are refused; 0 = no limit
	JobRetention      time.Duration `mapstructure:"job_retention"`    // How long completed and cancelled jobs are kept
}

type LogConfig struct {
	Level string `mapstructure:"level"`
}

func (c LogConfig) NewLogger() (*zap.Logger, error) {
	level, err := zap.ParseAtomicLevel(c.Level)
	if err != nil {
		return nil, err
	}
	cfg := zap.NewProductionConfig()
	cfg.Level = level
	return cfg.Build()
}

type MetricsConfig struct {
	Port int `mapstructure:"port"`
}

type WebhookConfig struct {
	Receivers []Receiver `mapstructure:"receivers"` // Webhooks to any other host are refused
}

type Receiver struct {
	Host      string `mapstructure:"host"`       // As in the URL, including any port
	SecretEnv string `mapstructure:"secret_env"` // Names the variable holding its signing secret, which only workers read
}

type SecurityConfig struct {
	TLS     TLSConfig `mapstructure:"tls"` // gRPC
	JWT     JWTConfig `mapstructure:"jwt"`
	RaftTLS TLSConfig `mapstructure:"raft_tls"`
}

type TLSConfig struct {
	Enabled      bool   `mapstructure:"enabled"`
	CertFile     string `mapstructure:"cert_file"`
	KeyFile      string `mapstructure:"key_file"`
	CAFile       string `mapstructure:"ca_file"`
	ServerName   string `mapstructure:"server_name"`
	SkipVerify   bool   `mapstructure:"skip_verify"`
	AutoGenerate bool   `mapstructure:"auto_generate"` // Write a self-signed certificate if the files are missing
}

type JWTConfig struct {
	SecretKey  string `mapstructure:"secret_key"`
	Issuer     string `mapstructure:"issuer"`
	Audience   string `mapstructure:"audience"`
	SkipExpiry bool   `mapstructure:"skip_expiry"`
}

// Load reads the configuration of the profile named by CONDUCTOR_PROFILE.
// Environment variables override the config file, which overrides the
// defaults. An empty configPath means the profile's own file under ./config.
func Load(configPath string) (*Config, error) {
	v := viper.New()

	profile := Profile(os.Getenv("CONDUCTOR_PROFILE"))
	if profile == "" {
		profile = ProfileDevelopment
	}

	var profileFile string
	setCommonDefaults(v)
	switch profile {
	case ProfileDevelopment:
		profileFile = "./config/dev.yaml"
		setDevDefaults(v)
	case ProfileStaging:
		profileFile = "./config/staging.yaml"
		setDeployedDefaults(v)
		setStagingDefaults(v)
	case ProfileProduction:
		profileFile = "./config/prod.yaml"
		setDeployedDefaults(v)
		setProdDefaults(v)
	default:
		return nil, fmt.Errorf("unknown CONDUCTOR_PROFILE %q: want development, staging or production", profile)
	}
	if configPath == "" {
		configPath = profileFile
	}

	v.SetConfigFile(configPath)
	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read config file '%s': %w", configPath, err)
	}

	// Every setting but webhook.receivers can also be set as CONDUCTOR_<SECTION>_<KEY>.
	v.SetEnvPrefix("CONDUCTOR")
	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	bindEnvVars(v)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	cfg.Profile = profile
	if cfg.Cluster.AdvertiseHost == "" {
		// ValidateMaster reports a malformed bind_addr.
		if host, _, err := net.SplitHostPort(cfg.Cluster.BindAddr); err == nil && isReachableHost(host) {
			cfg.Cluster.AdvertiseHost = host
		}
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

func bindEnvVars(v *viper.Viper) {
	v.BindEnv("cluster.node_id", "NODE_ID")
	v.BindEnv("cluster.bind_addr", "BIND_ADDR")
	v.BindEnv("cluster.advertise_host", "ADVERTISE_HOST")
	v.BindEnv("cluster.http_port", "HTTP_PORT")
	v.BindEnv("cluster.raft_dir", "RAFT_DIR")
	v.BindEnv("cluster.bootstrap", "BOOTSTRAP")
	v.BindEnv("cluster.join_addr", "JOIN_ADDR")

	v.BindEnv("raft.heartbeat_timeout", "RAFT_HEARTBEAT_TIMEOUT")
	v.BindEnv("raft.election_timeout", "RAFT_ELECTION_TIMEOUT")
	v.BindEnv("raft.barrier_timeout", "RAFT_BARRIER_TIMEOUT")
	v.BindEnv("raft.snapshot_interval", "RAFT_SNAPSHOT_INTERVAL")
	v.BindEnv("raft.snapshot_threshold", "RAFT_SNAPSHOT_THRESHOLD")
	v.BindEnv("raft.apply_timeout", "RAFT_APPLY_TIMEOUT")

	v.BindEnv("grpc.master_port", "GRPC_MASTER_PORT")
	v.BindEnv("grpc.worker_port", "GRPC_WORKER_PORT")

	v.BindEnv("worker.worker_id", "WORKER_ID")
	v.BindEnv("worker.advertise_host", "WORKER_ADVERTISE_HOST")
	v.BindEnv("worker.master_addrs", "MASTER_ADDRS", "MASTER_ADDR") // comma-separated
	v.BindEnv("worker.heartbeat_interval", "WORKER_HEARTBEAT_INTERVAL")
	v.BindEnv("worker.heartbeat_timeout", "WORKER_HEARTBEAT_TIMEOUT")
	v.BindEnv("worker.max_concurrent_jobs", "WORKER_MAX_CONCURRENT_JOBS")
	v.BindEnv("worker.shutdown_delay", "WORKER_SHUTDOWN_DELAY")
	v.BindEnv("worker.http_port", "WORKER_HTTP_PORT")

	v.BindEnv("scheduler.scheduling_policy", "SCHEDULER_POLICY")
	v.BindEnv("scheduler.assignment_timeout", "SCHEDULER_ASSIGNMENT_TIMEOUT")
	v.BindEnv("scheduler.max_attempts", "SCHEDULER_MAX_ATTEMPTS")
	v.BindEnv("scheduler.max_pending_jobs", "SCHEDULER_MAX_PENDING_JOBS")
	v.BindEnv("scheduler.job_retention", "SCHEDULER_JOB_RETENTION")

	v.BindEnv("log.level", "LOG_LEVEL")

	v.BindEnv("metrics.port", "METRICS_PORT")

	v.BindEnv("security.tls.enabled", "SECURITY_TLS_ENABLED")
	v.BindEnv("security.tls.auto_generate", "SECURITY_TLS_AUTO_GENERATE")
	v.BindEnv("security.tls.skip_verify", "SECURITY_TLS_SKIP_VERIFY")
	v.BindEnv("security.tls.cert_file", "SECURITY_TLS_CERT_FILE")
	v.BindEnv("security.tls.key_file", "SECURITY_TLS_KEY_FILE")
	v.BindEnv("security.tls.ca_file", "SECURITY_TLS_CA_FILE")
	v.BindEnv("security.tls.server_name", "SECURITY_TLS_SERVER_NAME")

	v.BindEnv("security.jwt.secret_key", "JWT_SECRET_KEY")
	v.BindEnv("security.jwt.issuer", "JWT_ISSUER")
	v.BindEnv("security.jwt.audience", "JWT_AUDIENCE")
	v.BindEnv("security.jwt.skip_expiry", "JWT_SKIP_EXPIRY")

	v.BindEnv("security.raft_tls.enabled", "SECURITY_RAFT_TLS_ENABLED")
	v.BindEnv("security.raft_tls.auto_generate", "SECURITY_RAFT_TLS_AUTO_GENERATE")
	v.BindEnv("security.raft_tls.skip_verify", "SECURITY_RAFT_TLS_SKIP_VERIFY")
	v.BindEnv("security.raft_tls.cert_file", "SECURITY_RAFT_TLS_CERT_FILE")
	v.BindEnv("security.raft_tls.key_file", "SECURITY_RAFT_TLS_KEY_FILE")
	v.BindEnv("security.raft_tls.ca_file", "SECURITY_RAFT_TLS_CA_FILE")
}

func setCommonDefaults(v *viper.Viper) {
	v.SetDefault("cluster.http_port", 8080)

	v.SetDefault("grpc.master_port", 9000)
	v.SetDefault("grpc.worker_port", 9001)

	v.SetDefault("worker.heartbeat_interval", "3s")
	v.SetDefault("worker.heartbeat_timeout", "10s")
	v.SetDefault("worker.shutdown_delay", "20s")
	v.SetDefault("worker.http_port", 8081)

	v.SetDefault("scheduler.scheduling_policy", "least-loaded")
	v.SetDefault("scheduler.assignment_timeout", "5s")
	v.SetDefault("scheduler.max_attempts", 3)
	v.SetDefault("scheduler.max_pending_jobs", 10000)
	v.SetDefault("scheduler.job_retention", "24h")

	v.SetDefault("metrics.port", 9090)

	v.SetDefault("security.jwt.audience", "conductor-api")
}

// setDevDefaults describes a one-master, one-worker cluster on this machine.
func setDevDefaults(v *viper.Viper) {
	v.SetDefault("cluster.node_id", "dev-node-1")
	v.SetDefault("cluster.bind_addr", "127.0.0.1:7000")
	v.SetDefault("cluster.bootstrap", true)
	v.SetDefault("cluster.raft_dir", "/tmp/conductor/raft")

	v.SetDefault("raft.heartbeat_timeout", "500ms")
	v.SetDefault("raft.election_timeout", "1s")
	v.SetDefault("raft.barrier_timeout", "5s")
	v.SetDefault("raft.apply_timeout", "5s")
	v.SetDefault("raft.snapshot_interval", "30s")
	v.SetDefault("raft.snapshot_threshold", 100)

	v.SetDefault("worker.worker_id", "dev-worker-1")
	v.SetDefault("worker.master_addrs", []string{"localhost:9000"})
	v.SetDefault("worker.max_concurrent_jobs", 5)

	v.SetDefault("log.level", "debug")

	v.SetDefault("security.tls.skip_verify", true)
	v.SetDefault("security.tls.auto_generate", true)
	v.SetDefault("security.raft_tls.skip_verify", true)
	v.SetDefault("security.jwt.issuer", "conductor-dev")
	v.SetDefault("security.jwt.skip_expiry", true)
}

// setDeployedDefaults holds what staging and production share.
func setDeployedDefaults(v *viper.Viper) {
	v.SetDefault("cluster.raft_dir", "/var/lib/conductor/raft")

	v.SetDefault("raft.heartbeat_timeout", "1s")
	v.SetDefault("raft.apply_timeout", "10s")

	v.SetDefault("security.tls.enabled", true)
	v.SetDefault("security.tls.cert_file", "/etc/conductor/certs/server.crt")
	v.SetDefault("security.tls.key_file", "/etc/conductor/certs/server.key")
	v.SetDefault("security.tls.ca_file", "/etc/conductor/certs/ca.crt")
	v.SetDefault("security.raft_tls.enabled", true)
	v.SetDefault("security.raft_tls.cert_file", "/etc/conductor/certs/raft.crt")
	v.SetDefault("security.raft_tls.key_file", "/etc/conductor/certs/raft.key")
	v.SetDefault("security.raft_tls.ca_file", "/etc/conductor/certs/ca.crt")
}

func setStagingDefaults(v *viper.Viper) {
	v.SetDefault("raft.election_timeout", "3s")
	v.SetDefault("raft.barrier_timeout", "7s")
	v.SetDefault("raft.snapshot_interval", "120s")
	v.SetDefault("raft.snapshot_threshold", 8192)

	v.SetDefault("log.level", "info")
}

func setProdDefaults(v *viper.Viper) {
	v.SetDefault("raft.election_timeout", "5s")
	v.SetDefault("raft.barrier_timeout", "10s")
	v.SetDefault("raft.snapshot_interval", "300s")
	v.SetDefault("raft.snapshot_threshold", 16384)

	v.SetDefault("log.level", "warn")
}

// ValidateMaster checks the settings only a master needs. Load cannot, because
// workers and gentoken load the same configuration without them.
func (c *Config) ValidateMaster() error {
	var errors ValidationErrors
	if c.Cluster.NodeID == "" {
		errors = append(errors, ValidationError{"cluster.node_id", "required field is empty"})
	}
	if _, _, err := net.SplitHostPort(c.Cluster.BindAddr); err != nil {
		errors = append(errors, ValidationError{"cluster.bind_addr", fmt.Sprintf("must be host:port: %v", err)})
	}
	if !isReachableHost(c.Cluster.AdvertiseHost) {
		errors = append(errors, ValidationError{"cluster.advertise_host", fmt.Sprintf("must be the host other nodes use to reach this one, got %q; set ADVERTISE_HOST or bind to a specific host", c.Cluster.AdvertiseHost)})
	}
	if c.Cluster.RaftDir == "" {
		errors = append(errors, ValidationError{"cluster.raft_dir", "required field is empty"})
	}
	return errors.orNil()
}

func (c *Config) ValidateWorker() error {
	var errors ValidationErrors
	if c.Worker.WorkerID == "" {
		errors = append(errors, ValidationError{"worker.worker_id", "required field is empty"})
	}
	if !isReachableHost(c.Worker.AdvertiseHost) {
		errors = append(errors, ValidationError{"worker.advertise_host", fmt.Sprintf("must be the host masters use to reach this worker, got %q; set WORKER_ADVERTISE_HOST", c.Worker.AdvertiseHost)})
	}
	return errors.orNil()
}

// isReachableHost is false for an empty host and for 0.0.0.0 and ::, which
// mean "every interface" when listening but name no machine when dialing.
func isReachableHost(host string) bool {
	return host != "" && !net.ParseIP(host).IsUnspecified()
}

// Validate checks the settings that do not depend on which binary runs.
func (c *Config) Validate() error {
	var errors ValidationErrors

	if c.GRPC.MasterPort <= 0 || c.GRPC.MasterPort > 65535 {
		errors = append(errors, ValidationError{"grpc.master_port", fmt.Sprintf("must be between 1 and 65535, got %d", c.GRPC.MasterPort)})
	}
	if c.GRPC.WorkerPort <= 0 || c.GRPC.WorkerPort > 65535 {
		errors = append(errors, ValidationError{"grpc.worker_port", fmt.Sprintf("must be between 1 and 65535, got %d", c.GRPC.WorkerPort)})
	}

	if c.Worker.MaxConcurrentJobs <= 0 {
		errors = append(errors, ValidationError{"worker.max_concurrent_jobs", fmt.Sprintf("must be positive, got %d", c.Worker.MaxConcurrentJobs)})
	}
	if c.Worker.HeartbeatInterval <= 0 {
		errors = append(errors, ValidationError{"worker.heartbeat_interval", "must be positive duration"})
	}
	if c.Worker.HeartbeatTimeout <= c.Worker.HeartbeatInterval {
		errors = append(errors, ValidationError{"worker.heartbeat_timeout", "must be greater than heartbeat_interval"})
	}

	if c.Scheduler.MaxAttempts < 0 {
		errors = append(errors, ValidationError{"scheduler.max_attempts", fmt.Sprintf("must be non-negative, got %d", c.Scheduler.MaxAttempts)})
	}
	if c.Scheduler.JobRetention <= 0 {
		errors = append(errors, ValidationError{"scheduler.job_retention", "must be positive duration"})
	}
	validPolicies := map[string]bool{"round-robin": true, "least-loaded": true}
	if !validPolicies[c.Scheduler.SchedulingPolicy] {
		errors = append(errors, ValidationError{"scheduler.scheduling_policy", fmt.Sprintf("invalid policy '%s'", c.Scheduler.SchedulingPolicy)})
	}

	if c.Raft.HeartbeatTimeout <= 0 {
		errors = append(errors, ValidationError{"raft.heartbeat_timeout", "must be positive duration"})
	}
	if c.Raft.ElectionTimeout <= c.Raft.HeartbeatTimeout {
		errors = append(errors, ValidationError{"raft.election_timeout", "must be greater than heartbeat_timeout"})
	}
	if c.Raft.BarrierTimeout <= 0 {
		errors = append(errors, ValidationError{"raft.barrier_timeout", "must be positive duration"})
	}
	if c.Raft.ApplyTimeout <= 0 {
		errors = append(errors, ValidationError{"raft.apply_timeout", "must be positive duration"})
	}

	if _, err := zap.ParseAtomicLevel(c.Log.Level); err != nil {
		errors = append(errors, ValidationError{"log.level", err.Error()})
	}

	hosts := map[string]bool{}
	for i, r := range c.Webhook.Receivers {
		field := fmt.Sprintf("webhook.receivers[%d]", i)
		if r.Host == "" || r.SecretEnv == "" {
			errors = append(errors, ValidationError{field, "needs a host and a secret_env"})
		}
		if hosts[r.Host] {
			errors = append(errors, ValidationError{field, fmt.Sprintf("host %q is listed twice", r.Host)})
		}
		hosts[r.Host] = true
	}

	if c.Profile == ProfileProduction {
		if c.Security.TLS.Enabled && c.Security.TLS.AutoGenerate {
			errors = append(errors, ValidationError{"security.tls.auto_generate", "cannot be enabled in production"})
		}
		if c.Security.TLS.Enabled && c.Security.TLS.SkipVerify {
			errors = append(errors, ValidationError{"security.tls.skip_verify", "cannot be enabled in production"})
		}
		if c.Security.JWT.SkipExpiry {
			errors = append(errors, ValidationError{"security.jwt.skip_expiry", "cannot be enabled in production"})
		}
	}
	if c.Security.JWT.SecretKey == "" {
		errors = append(errors, ValidationError{"security.jwt.secret_key", "must be set via the JWT_SECRET_KEY environment variable"})
	}

	return errors.orNil()
}
