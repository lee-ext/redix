//go:build redix_whitebox

package redix

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
)

// ClusterConfig is the configuration to use for servers started in
// redis-cluster mode. The value must contain a single reference to
// a string placeholder (%s), the port number.
var ClusterConfig = `
bind 127.0.0.1
port %s
cluster-enabled yes
cluster-config-file nodes.%[1]s.conf
cluster-node-timeout 5000
appendonly no
repl-diskless-sync-delay 0
repl-ping-replica-period 1
`

// Probe the local test server so older Redis and Valkey builds never receive
// unknown options. The test nodes only communicate over loopback.
func clusterConfig(t testing.TB) string {
	t.Helper()
	addr, err := DefaultServerAddr()
	check.Require.NoError(t, err)
	conn, err := dial("tcp", addr, defaultServerOptions()...)
	check.Require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	reply, err := conn.Do("CONFIG", "GET", "cluster-bus-port-protected-mode")
	check.Require.NoError(t, err)
	if reply.Len() > 0 {
		return ClusterConfig + "cluster-bus-port-protected-mode no\n"
	}
	return ClusterConfig
}

// NumClusterNodes is the number of nodes started in a test cluster.
// When a cluster is started with replicas, there is 1 replica per
// cluster node, so the total number of nodes is NumClusterNodes * 2.
const NumClusterNodes = 3

// StartServer starts a redis-server instance on a free port.
// It returns the started *exec.Cmd and the port used. The caller
// should make sure to stop the command. If the redis-server
// command is not found in the PATH, the test is skipped.
//
// If w is not nil, both stdout and stderr of the server are
// written to it. If a configuration is specified, it is supplied
// to the server via stdin.
func StartServer(t testing.TB, w io.Writer, conf string) (*exec.Cmd, string) {
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not found in $PATH")
	}

	port := getFreePort(t)
	return startServerWithConfig(t, port, w, conf), port
}

// StartClusterWithReplicas starts a redis cluster of NumClusterNodes with
// 1 replica each. It returns the cleanup function to call after use
// (typically in a defer) and the list of ports for each node,
// masters first, then replicas.
func StartClusterWithReplicas(t testing.TB, w io.Writer) (func(), []string) {
	fn, ports := StartCluster(t, w)
	mapping := getClusterNodeIDs(t, ports...)

	replicaPorts := make([]string, 0, len(ports))
	replicaCmds := make([]*exec.Cmd, 0, len(ports))
	replicaMaster := make(map[string]string)
	config := clusterConfig(t)
	for _, master := range ports {
		port := getClusterFreePort(t)
		cmd := startServerWithConfig(t, port, w, fmt.Sprintf(config, port))
		joinCluster(t, port, master)

		replicaPorts = append(replicaPorts, port)
		replicaCmds = append(replicaCmds, cmd)
		replicaMaster[port] = master
	}

	// wait for the cluster to stabilize
	check.Require.True(t, waitForCluster(t, 10*time.Second, replicaPorts...), "wait for cluster replicas")
	for _, port := range replicaPorts {
		setupReplica(t, port, mapping[replicaMaster[port]])
	}
	// Wait until the replicas are available in the slot map seen by clients.
	check.Require.True(t, waitForReplicas(t, 10*time.Second, append(ports, replicaPorts...)...), "wait for cluster replicas")

	return func() {
		for _, c := range replicaCmds {
			_ = c.Process.Kill()
		}
		fn()
	}, append(ports, replicaPorts...)
}

// StartCluster starts a redis cluster of NumClusterNodes using the
// ClusterConfig variable as configuration. If w is not nil,
// stdout and stderr of each node will be written to it.
//
// It returns a function that should be called after the test
// (typically in a defer), and the list of ports for all nodes
// in the cluster.
func StartCluster(t testing.TB, w io.Writer) (func(), []string) {
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not found in $PATH")
	}

	const hashSlots = 16384

	cmds := make([]*exec.Cmd, NumClusterNodes)
	ports := make([]string, NumClusterNodes)
	slotsPerNode := hashSlots / NumClusterNodes
	config := clusterConfig(t)

	for i := range NumClusterNodes {
		port := getClusterFreePort(t)
		cmd := startServerWithConfig(t, port, w, fmt.Sprintf(config, port))
		cmds[i], ports[i] = cmd, port

		// configure the cluster - add the slots and join
		var meetPort string
		if i > 0 {
			meetPort = ports[i-1]
		}
		countSlots := slotsPerNode
		if i == NumClusterNodes-1 {
			// add all remaining slots in the last node
			countSlots = hashSlots - (i * slotsPerNode)
		}
		setupClusterNode(t, port, i*slotsPerNode, countSlots)
		if meetPort != "" {
			joinCluster(t, port, meetPort)
		}
	}

	// wait for the cluster to catch up
	check.Require.True(t, waitForCluster(t, 10*time.Second, ports...), "wait for cluster")

	return func() {
		for _, c := range cmds {
			_ = c.Process.Kill()
		}
	}, ports
}

func joinCluster(t testing.TB, nodePort, clusterPort string) {
	conn, err := dial("tcp", ":"+nodePort)
	check.Require.NoError(t, err, "Dial to node")
	defer func() { _ = conn.Close() }()

	// join the cluster
	_, err = conn.Do("CLUSTER", "MEET", "127.0.0.1", clusterPort)
	check.Require.NoError(t, err, "CLUSTER MEET")
}

func getClusterNodeIDs(t testing.TB, ports ...string) map[string]string {
	if len(ports) == 0 {
		return nil
	}

	conn, err := dial("tcp", ":"+ports[0])
	check.Require.NoError(t, err, "Dial to node")
	defer func() { _ = conn.Close() }()

	reply, err := conn.Do("CLUSTER", "NODES")
	check.Require.NoError(t, err, "CLUSTER NODES")
	nodes, err := stringReply(reply)
	check.Require.NoError(t, err, "CLUSTER NODES")

	mapping := make(map[string]string)
	s := bufio.NewScanner(strings.NewReader(nodes))
	for s.Scan() {
		fields := strings.Fields(s.Text())
		addrField, _, _ := strings.Cut(fields[1], "@")
		for _, port := range ports {
			if addrField == "127.0.0.1:"+port {
				mapping[port] = fields[0]
				break
			}
		}
	}
	check.Require.Equal(t, len(ports), len(mapping), "Find IDs for all ports")
	return mapping
}

func setupReplica(t testing.TB, replicaPort, masterID string) {
	conn, err := dial("tcp", ":"+replicaPort)
	check.Require.NoError(t, err, "Dial to replica node")
	defer func() { _ = conn.Close() }()

	_, err = conn.Do("CLUSTER", "REPLICATE", masterID)
	check.Require.NoError(t, err, "CLUSTER REPLICATE")
}

func setupClusterNode(t testing.TB, port string, start, count int) {
	conn, err := dial("tcp", ":"+port)
	check.Require.NoError(t, err, "Dial to cluster node")
	defer func() { _ = conn.Close() }()

	args := []any{"ADDSLOTS"}
	for i := start; i < start+count; i++ {
		args = append(args, i)
	}

	_, err = conn.Do("CLUSTER", args...)
	check.Require.NoError(t, err, "CLUSTER ADDSLOTS")
}

func waitForReplicas(t testing.TB, timeout time.Duration, ports ...string) bool {
	deadline := time.Now().Add(timeout)

	for _, port := range ports {
		conn, err := dial("tcp", ":"+port)
		check.Require.NoError(t, err, "Dial")

		ready := false
		for time.Now().Before(deadline) {
			reply, err := conn.Do("CLUSTER", "SLOTS")
			check.Require.NoError(t, err, "CLUSTER SLOTS")
			slots, err := valuesReply(reply)
			check.Require.NoError(t, err, "CLUSTER SLOTS")

			withReplica := 0
			for _, slot := range slots {
				entry, err := valuesReply(slot)
				check.Require.NoError(t, err, "CLUSTER SLOTS entry")
				// Each entry has a start slot, end slot, master and replica.
				if len(entry) == 4 {
					withReplica++
				}
			}
			if len(slots) == NumClusterNodes && withReplica == len(slots) {
				ready = true
				break
			}

			time.Sleep(100 * time.Millisecond)
		}
		_ = conn.Close()

		if !ready {
			return false
		}
	}
	return true
}

func waitForCluster(t testing.TB, timeout time.Duration, ports ...string) bool {
	deadline := time.Now().Add(timeout)

	for _, port := range ports {
		conn, err := dial("tcp", ":"+port)
		check.Require.NoError(t, err, "Dial")

		for time.Now().Before(deadline) {
			reply, err := conn.Do("CLUSTER", "INFO")
			check.Require.NoError(t, err, "CLUSTER INFO")
			vals, err := bytesReply(reply)
			check.Require.NoError(t, err, "CLUSTER INFO")
			if bytes.Contains(vals, []byte("cluster_state:ok")) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		_ = conn.Close()

		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

func startServerWithConfig(t testing.TB, port string, w io.Writer, conf string) *exec.Cmd {
	var args []string
	if conf == "" {
		args = []string{"--port", port}
	} else {
		args = []string{"-"}
	}
	c := exec.Command("redis-server", args...)
	c.Dir = t.TempDir()

	if w != nil {
		c.Stderr = w
		c.Stdout = w
	}
	if conf != "" {
		c.Stdin = strings.NewReader(conf)
	}

	// start the server
	check.Require.NoError(t, c.Start(), "start redis-server")

	// wait for the server to start accepting connections
	check.Require.True(t, waitForPort(port, 10*time.Second), "wait for redis-server")

	t.Logf("redis-server started on port %s", port)
	return c
}

func waitForPort(port string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", ":"+port, time.Second)
		if err == nil {
			_ = conn.Close()
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func getClusterFreePort(t testing.TB) string {
	const maxPort = 55535

	// the port number in a redis-cluster must be below 55535 because
	// the nodes communicate with others on port p+10000. Try to get
	// lucky and subtract 10000 from the random port received if it
	// is too high.
	port := getFreePort(t)
	if n, _ := strconv.Atoi(port); n >= maxPort {
		port = strconv.Itoa(n - 10000)
	}
	return port
}

func getFreePort(t testing.TB) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check.Require.NoError(t, err, "listen on port 0")
	defer func() { _ = l.Close() }()
	_, p, err := net.SplitHostPort(l.Addr().String())
	check.Require.NoError(t, err, "parse host and port")
	return p
}
