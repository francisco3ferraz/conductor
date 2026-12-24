package config

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadDefaults(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("CONDUCTOR_PROFILE", "")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	cfg, err := Load("")
	require.NoError(t, err)

	assert.Equal(t, ProfileDevelopment, cfg.Profile)
	assert.Equal(t, "dev-node-1", cfg.Cluster.NodeID)
	assert.Equal(t, "127.0.0.1:7000", cfg.Cluster.BindAddr)
	assert.Equal(t, 9000, cfg.GRPC.MasterPort)
}

func TestLoadRequiresDevelopmentFile(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("CONDUCTOR_PROFILE", "development")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	_, err := Load("")
	assert.EqualError(t, err, "failed to read config file './config/dev.yaml': open ./config/dev.yaml: no such file or directory")
}

func TestLoadFromFile(t *testing.T) {
	configContent := `
cluster:
  node_id: "test-node"
  bind_addr: "0.0.0.0:8000"
  raft_dir: "/tmp/test-raft"

grpc:
  master_port: 9999

log:
  level: "debug"
`
	tmpFile, err := os.CreateTemp("", "config-*.yaml")
	require.NoError(t, err)
	defer os.Remove(tmpFile.Name())

	_, err = tmpFile.WriteString(configContent)
	require.NoError(t, err)
	tmpFile.Close()

	t.Setenv("JWT_SECRET_KEY", "test-secret")
	cfg, err := Load(tmpFile.Name())
	require.NoError(t, err)

	assert.Equal(t, "test-node", cfg.Cluster.NodeID)
	assert.Equal(t, "0.0.0.0:8000", cfg.Cluster.BindAddr)
	assert.Equal(t, 9999, cfg.GRPC.MasterPort)
	assert.Equal(t, "debug", cfg.Log.Level)
}

func TestValidation(t *testing.T) {
	cfg := Config{
		Profile: ProfileDevelopment,
		GRPC: GRPCConfig{
			MasterPort: 9000,
			WorkerPort: 9001,
		},
		Worker: WorkerConfig{
			MaxConcurrentJobs: 10,
			HeartbeatInterval: 3 * time.Second,
			HeartbeatTimeout:  10 * time.Second,
		},
		Scheduler: SchedulerConfig{
			MaxAttempts:    3,
			FirstRetryWait: time.Second,
			MaxRetryWait:   time.Second,
			JobRetention:   24 * time.Hour,
		},
		Raft: RaftConfig{
			HeartbeatTimeout: 1 * time.Second,
			ElectionTimeout:  3 * time.Second,
			BarrierTimeout:   7 * time.Second,
			ApplyTimeout:     10 * time.Second,
		},
		Security: SecurityConfig{
			JWT: JWTConfig{SecretKey: "test-secret"},
		},
	}
	require.NoError(t, cfg.Validate())

	cfg.GRPC.MasterPort = 65536
	assert.EqualError(t, cfg.Validate(), "configuration validation failed:\n  - grpc.master_port: must be between 1 and 65535, got 65536\n")
}

// Each binary checks only its own settings: a master starts without the
// worker's, a worker without the master's.
func TestRoleValidation(t *testing.T) {
	master := Config{Cluster: ClusterConfig{NodeID: "node-1", BindAddr: "127.0.0.1:7000", AdvertiseHost: "127.0.0.1", RaftDir: "/tmp/raft"}}
	assert.NoError(t, master.ValidateMaster())
	assert.EqualError(t, master.ValidateWorker(), "configuration validation failed:\n"+
		"  - worker.worker_id: required field is empty\n"+
		"  - worker.advertise_host: must be the host masters use to reach this worker, got \"\"; set WORKER_ADVERTISE_HOST\n")

	worker := Config{Worker: WorkerConfig{WorkerID: "worker-1", AdvertiseHost: "10.0.0.9"}}
	assert.NoError(t, worker.ValidateWorker())
	assert.EqualError(t, worker.ValidateMaster(), "configuration validation failed:\n"+
		"  - cluster.node_id: required field is empty\n"+
		"  - cluster.bind_addr: must be host:port: missing port in address\n"+
		"  - cluster.advertise_host: must be the host other nodes use to reach this one, got \"\"; set ADVERTISE_HOST or bind to a specific host\n"+
		"  - cluster.raft_dir: required field is empty\n")
}

func TestMasterAdvertiseHost(t *testing.T) {
	t.Chdir("../..")
	const refused = "configuration validation failed:\n" +
		"  - cluster.advertise_host: must be the host other nodes use to reach this one, got %q; set ADVERTISE_HOST or bind to a specific host\n"
	for _, tc := range []struct {
		name, bindAddr, advertiseHost string
		want                          string
		wantErr                       string
	}{
		{name: "bind host is used when none is set", bindAddr: "10.0.0.1:7000", want: "10.0.0.1"},
		{name: "set host wins over the bind host", bindAddr: "10.0.0.1:7000", advertiseHost: "master-1.example", want: "master-1.example"},
		{name: "set host with an unspecified bind host", bindAddr: "0.0.0.0:7000", advertiseHost: "10.0.0.1", want: "10.0.0.1"},
		{name: "all IPv4 interfaces", bindAddr: "0.0.0.0:7000", wantErr: fmt.Sprintf(refused, "")},
		{name: "all IPv6 interfaces", bindAddr: "[::]:7000", wantErr: fmt.Sprintf(refused, "")},
		{name: "empty bind host", bindAddr: ":7000", wantErr: fmt.Sprintf(refused, "")},
		{name: "unspecified address set", bindAddr: "10.0.0.1:7000", advertiseHost: "0.0.0.0", wantErr: fmt.Sprintf(refused, "0.0.0.0")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JWT_SECRET_KEY", "test-secret")
			t.Setenv("BIND_ADDR", tc.bindAddr)
			t.Setenv("ADVERTISE_HOST", tc.advertiseHost)
			cfg, err := Load("")
			require.NoError(t, err)

			err = cfg.ValidateMaster()
			if tc.wantErr != "" {
				assert.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.Cluster.AdvertiseHost)
		})
	}
}

func TestWorkerAdvertiseHost(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	t.Setenv("WORKER_ID", "worker-1")
	const refused = "configuration validation failed:\n" +
		"  - worker.advertise_host: must be the host masters use to reach this worker, got %q; set WORKER_ADVERTISE_HOST\n"

	t.Run("development uses localhost", func(t *testing.T) {
		t.Setenv("CONDUCTOR_PROFILE", "development")
		cfg, err := Load("")
		require.NoError(t, err)
		require.NoError(t, cfg.ValidateWorker())
		assert.Equal(t, "localhost", cfg.Worker.AdvertiseHost)
	})
	t.Run("production requires it", func(t *testing.T) {
		t.Setenv("CONDUCTOR_PROFILE", "production")
		cfg, err := Load("")
		require.NoError(t, err)
		assert.EqualError(t, cfg.ValidateWorker(), fmt.Sprintf(refused, ""))

		t.Setenv("WORKER_ADVERTISE_HOST", "0.0.0.0")
		cfg, err = Load("")
		require.NoError(t, err)
		assert.EqualError(t, cfg.ValidateWorker(), fmt.Sprintf(refused, "0.0.0.0"))

		t.Setenv("WORKER_ADVERTISE_HOST", "10.0.0.9")
		cfg, err = Load("")
		require.NoError(t, err)
		require.NoError(t, cfg.ValidateWorker())
		assert.Equal(t, "10.0.0.9", cfg.Worker.AdvertiseHost)
	})
}

func TestRaftConfigParsing(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("CONDUCTOR_PROFILE", "development")
	t.Setenv("JWT_SECRET_KEY", "test-secret")

	cfg, err := Load("")
	require.NoError(t, err)

	assert.Equal(t, 500*time.Millisecond, cfg.Raft.HeartbeatTimeout)
	assert.Equal(t, 1*time.Second, cfg.Raft.ElectionTimeout)
	assert.Equal(t, 30*time.Second, cfg.Raft.SnapshotInterval)
	assert.Equal(t, uint64(100), cfg.Raft.SnapshotThreshold)
}

func TestProductionApplyTimeout(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("CONDUCTOR_PROFILE", "production")
	t.Setenv("JWT_SECRET_KEY", "test-secret")

	cfg, err := Load("")
	require.NoError(t, err)
	assert.Equal(t, 10*time.Second, cfg.Raft.ApplyTimeout)
}

// The IDs differ on every production node, so an unset one must stop the node
// instead of falling back to an ID another node also has.
func TestProductionRequiresNodeIDs(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("CONDUCTOR_PROFILE", "production")
	t.Setenv("JWT_SECRET_KEY", "test-secret")

	cfg, err := Load("")
	require.NoError(t, err)
	assert.ErrorContains(t, cfg.ValidateMaster(), "cluster.node_id: required field is empty")
	assert.ErrorContains(t, cfg.ValidateWorker(), "worker.worker_id: required field is empty")
}

func TestProductionJoinAddrFromEnv(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("CONDUCTOR_PROFILE", "production")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	t.Setenv("JOIN_ADDR", "master-1:9000")

	cfg, err := Load("")
	require.NoError(t, err)
	assert.Equal(t, "master-1:9000", cfg.Cluster.JoinAddr)
}

func TestLoadRejectsUnknownProfile(t *testing.T) {
	t.Setenv("CONDUCTOR_PROFILE", "prod")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	_, err := Load("")
	assert.EqualError(t, err, `unknown CONDUCTOR_PROFILE "prod": want development or production`)
}

func TestLoadRejectsUnknownLogLevel(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	t.Setenv("LOG_LEVEL", "verbose")
	_, err := Load("")
	assert.EqualError(t, err, "configuration validation failed:\n  - log.level: unrecognized level: \"verbose\"\n")
}

func TestWebhookReceivers(t *testing.T) {
	t.Setenv("CONDUCTOR_PROFILE", "development")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	load := func(receivers string) (*Config, error) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		require.NoError(t, os.WriteFile(path, []byte("webhook:\n  receivers:\n"+receivers), 0o600))
		return Load(path)
	}

	cfg, err := load("    - {host: 'a.example:8443', secret_env: SECRET_A}\n    - {host: b.example, secret_env: SECRET_B}\n")
	require.NoError(t, err)
	assert.Equal(t, []Receiver{{Host: "a.example:8443", SecretEnv: "SECRET_A"}, {Host: "b.example", SecretEnv: "SECRET_B"}}, cfg.Webhook.Receivers)

	_, err = load("    - {host: a.example}\n    - {secret_env: SECRET_B}\n    - {host: a.example, secret_env: SECRET_C}\n")
	assert.EqualError(t, err, "configuration validation failed:\n"+
		"  - webhook.receivers[0]: needs a host and a secret_env\n"+
		"  - webhook.receivers[1]: needs a host and a secret_env\n"+
		"  - webhook.receivers[2]: host \"a.example\" is listed twice\n")
}

func TestJobRetention(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	cfg, err := Load("")
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, cfg.Scheduler.JobRetention)

	t.Setenv("SCHEDULER_JOB_RETENTION", "90m")
	cfg, err = Load("")
	require.NoError(t, err)
	assert.Equal(t, 90*time.Minute, cfg.Scheduler.JobRetention)

	t.Setenv("SCHEDULER_JOB_RETENTION", "0s")
	_, err = Load("")
	assert.EqualError(t, err, "configuration validation failed:\n  - scheduler.job_retention: must be positive duration\n")
}

func TestRetrySchedule(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	for _, profile := range []string{"development", "production"} {
		t.Setenv("CONDUCTOR_PROFILE", profile)
		cfg, err := Load("")
		require.NoError(t, err)
		assert.Equal(t, 8, cfg.Scheduler.MaxAttempts, profile)
		assert.Equal(t, 5*time.Second, cfg.Scheduler.FirstRetryWait, profile)
		assert.Equal(t, time.Hour, cfg.Scheduler.MaxRetryWait, profile)
	}

	t.Setenv("SCHEDULER_FIRST_RETRY_WAIT", "100ms")
	t.Setenv("SCHEDULER_MAX_RETRY_WAIT", "99ms")
	_, err := Load("")
	assert.EqualError(t, err, "configuration validation failed:\n  - scheduler.max_retry_wait: must not be less than first_retry_wait\n")

	t.Setenv("SCHEDULER_FIRST_RETRY_WAIT", "0s")
	_, err = Load("")
	assert.EqualError(t, err, "configuration validation failed:\n  - scheduler.first_retry_wait: must be positive duration\n")
}

func TestRaftTimeoutsMustBePositive(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	for env, field := range map[string]string{
		"RAFT_APPLY_TIMEOUT":   "raft.apply_timeout",
		"RAFT_BARRIER_TIMEOUT": "raft.barrier_timeout",
	} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "0s")
			_, err := Load("")
			assert.EqualError(t, err, "configuration validation failed:\n  - "+field+": must be positive duration\n")
		})
	}
}

// Without a secret, tokens would be signed and checked with an empty key, so
// every profile refuses to start.
func TestLoadRequiresJWTSecret(t *testing.T) {
	t.Chdir("../..") // where ./config/<profile>.yaml lives
	for _, profile := range []string{"development", "production"} {
		t.Run(profile, func(t *testing.T) {
			t.Setenv("CONDUCTOR_PROFILE", profile)
			t.Setenv("JWT_SECRET_KEY", "")
			_, err := Load("")
			assert.EqualError(t, err, "configuration validation failed:\n  - security.jwt.secret_key: must be set via the JWT_SECRET_KEY environment variable\n")
		})
	}
}

func TestMasterAddrsFromEnv(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("CONDUCTOR_PROFILE", "development")
	t.Setenv("JWT_SECRET_KEY", "test-secret")
	t.Setenv("MASTER_ADDRS", "m1:9000,m2:9000,m3:9000")

	cfg, err := Load("")
	require.NoError(t, err)
	assert.Equal(t, []string{"m1:9000", "m2:9000", "m3:9000"}, cfg.Worker.MasterAddrs)
}
