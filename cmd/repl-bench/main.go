// Command repl-bench measures the replication behaviour of a Redis-compatible
// server: the WAIT acknowledgment latency, the replication lag of a connected
// replica and the time a replica needs to reach the "up" state.
//
// It is a helper for scripts/repl-bench.sh — a redis-benchmark cannot issue
// WAIT, and spawning a redis-cli per sample would dominate a sub-millisecond
// measurement on localhost. The helper opens one persistent connection and
// reuses internal/resp, so no third-party dependency is introduced.
package main

import (
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/amir/redis-implements/internal/resp"
)

const readTimeout = 30 * time.Second

// conn is a connection to a Redis server.
type conn struct {
	c net.Conn
	r *resp.Reader
	w *resp.Writer
}

func dial(addr string) (*conn, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	co := &conn{c: c, r: resp.NewReader(c), w: resp.NewWriter(c)}
	return co, nil
}

func (co *conn) close() { co.c.Close() }

// do sends a command and returns the decoded reply. An error reply of the
// server is returned as a Go error.
func (co *conn) do(args ...string) (resp.Value, error) {
	elems := make([]resp.Value, len(args))
	for i, a := range args {
		elems[i] = resp.NewBulkString([]byte(a))
	}
	if err := co.w.WriteValue(resp.NewArray(elems)); err != nil {
		return resp.Value{}, err
	}
	if err := co.w.Flush(); err != nil {
		return resp.Value{}, err
	}
	if err := co.c.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
		return resp.Value{}, err
	}
	v, err := co.r.ReadValue()
	if err != nil {
		return resp.Value{}, err
	}
	if v.Kind == resp.KindError {
		return v, fmt.Errorf("%s", strings.TrimSpace(string(v.Str)))
	}
	return v, nil
}

// write sends a command without reading the reply.
func (co *conn) write(args ...string) error {
	elems := make([]resp.Value, len(args))
	for i, a := range args {
		elems[i] = resp.NewBulkString([]byte(a))
	}
	if err := co.w.WriteValue(resp.NewArray(elems)); err != nil {
		return err
	}
	return co.w.Flush()
}

// read reads one reply.
func (co *conn) read() (resp.Value, error) {
	if err := co.c.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
		return resp.Value{}, err
	}
	return co.r.ReadValue()
}

// infoField pulls one "key:value" line out of an INFO reply (a bulk string).
func infoField(v resp.Value, key string) string {
	for _, line := range strings.Split(string(v.Str), "\r\n") {
		if strings.HasPrefix(line, key+":") {
			return strings.TrimPrefix(line, key+":")
		}
	}
	return ""
}

// slave0 parses the "slave0:...offset=<n>,lag=<n>" line of a master INFO.
func slave0(info string) (offset, lag int64, ok bool) {
	for _, line := range strings.Split(info, "\r\n") {
		if !strings.HasPrefix(line, "slave0:") {
			continue
		}
		ok = true
		for _, part := range strings.Split(line, ",") {
			if n, err := strconv.ParseInt(strings.TrimPrefix(part, "offset="), 10, 64); err == nil && strings.HasPrefix(part, "offset=") {
				offset = n
			}
			if n, err := strconv.ParseInt(strings.TrimPrefix(part, "lag="), 10, 64); err == nil && strings.HasPrefix(part, "lag=") {
				lag = n
			}
		}
		return
	}
	return 0, 0, false
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// cmdWait measures the WAIT acknowledgment latency: SET a key, then WAIT and
// time the WAIT round trip. The WAIT reply is the number of replicas that
// acknowledged.
func cmdWait(args []string) {
	fs := flag.NewFlagSet("wait", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:6380", "master address")
	replicas := fs.Int("replicas", 1, "number of replicas WAIT requires")
	timeout := fs.Int("timeout", 2000, "WAIT timeout in milliseconds")
	n := fs.Int("n", 20000, "number of iterations")
	value := fs.Int("value", 3, "value size in bytes for the SET")
	fs.Parse(args)

	co, err := dial(*addr)
	if err != nil {
		fatalf("dial %s: %v", *addr, err)
	}
	defer co.close()

	payload := strings.Repeat("x", *value)
	lat := make([]float64, 0, *n)
	shortAcks := 0
	for i := 0; i < *n; i++ {
		key := "__replbench:" + strconv.Itoa(i)
		if _, err := co.do("SET", key, payload); err != nil {
			fatalf("SET: %v", err)
		}
		start := time.Now()
		v, err := co.do("WAIT", strconv.Itoa(*replicas), strconv.Itoa(*timeout))
		if err != nil {
			fatalf("WAIT: %v", err)
		}
		lat = append(lat, float64(time.Since(start).Microseconds())/1000.0)
		if v.Int < int64(*replicas) {
			shortAcks++
		}
	}
	sort.Float64s(lat)
	sum := 0.0
	for _, l := range lat {
		sum += l
	}
	fmt.Printf("n=%d acked_short=%d p50=%.3fms p95=%.3fms p99=%.3fms mean=%.3fms max=%.3fms\n",
		*n, shortAcks, percentile(lat, 50), percentile(lat, 95),
		percentile(lat, 99), sum/float64(len(lat)), lat[len(lat)-1])
}

// cmdLag samples the replication lag of a master: the offset the last replica
// acknowledged against the master offset, once per interval.
func cmdLag(args []string) {
	fs := flag.NewFlagSet("lag", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:6380", "master address")
	interval := fs.Int("interval", 500, "sampling interval in milliseconds")
	n := fs.Int("n", 60, "number of samples")
	fs.Parse(args)

	co, err := dial(*addr)
	if err != nil {
		fatalf("dial %s: %v", *addr, err)
	}
	defer co.close()

	fmt.Println("elapsed_s,lag_bytes,lag_sec,acked_short")
	start := time.Now()
	for i := 0; i < *n; i++ {
		v, err := co.do("INFO", "replication")
		if err != nil {
			fatalf("INFO: %v", err)
		}
		info := string(v.Str)
		masterOff, _ := strconv.ParseInt(infoField(v, "master_repl_offset"), 10, 64)
		slaveOff, lag, ok := slave0(info)
		elapsed := time.Since(start).Seconds()
		if !ok {
			fmt.Printf("%.2f,-1,-1,true\n", elapsed)
		} else {
			lagBytes := masterOff - slaveOff
			ackedShort := slaveOff < masterOff
			fmt.Printf("%.2f,%d,%d,%t\n", elapsed, lagBytes, lag, ackedShort)
		}
		time.Sleep(time.Duration(*interval) * time.Millisecond)
	}
}

// cmdReady polls a replica until its master link is up and its offset has
// caught up with the master, printing the elapsed wall time in milliseconds.
// It tolerates connection errors while the replica is still starting.
func cmdReady(args []string) {
	fs := flag.NewFlagSet("ready", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:6381", "replica address")
	timeout := fs.Int("timeout", 60000, "overall timeout in milliseconds")
	fs.Parse(args)

	start := time.Now()
	deadline := start.Add(time.Duration(*timeout) * time.Millisecond)
	for time.Now().Before(deadline) {
		co, err := dial(*addr)
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		v, err := co.do("INFO", "replication")
		co.close()
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if infoField(v, "master_link_status") == "up" && infoField(v, "master_sync_in_progress") == "0" {
			ms := time.Since(start).Milliseconds()
			fmt.Printf("%d\n", ms)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	fatalf("replica %s did not reach the up state in %d ms", *addr, *timeout)
}

func fatalf(format string, a ...interface{}) {
	fmt.Fprintf(os.Stderr, "repl-bench: "+format+"\n", a...)
	os.Exit(1)
}

func main() {
	if len(os.Args) < 2 {
		fatalf("usage: repl-bench <wait|lag|ready> [flags]")
	}
	switch os.Args[1] {
	case "wait":
		cmdWait(os.Args[2:])
	case "lag":
		cmdLag(os.Args[2:])
	case "ready":
		cmdReady(os.Args[2:])
	default:
		fatalf("unknown subcommand %q (want wait, lag or ready)", os.Args[1])
	}
}
