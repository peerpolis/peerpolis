// Command chaos-runner is the pure-Go (CGO_ENABLED=0) verifier used by the Docker Compose
// chaos testbed. Each subcommand returns exit code 0 on success and non-zero on failure.
package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	cmd := args[0]
	args = args[1:]
	var err error
	switch cmd {
	case "wait-ready":
		err = runWaitReady(args, stdout, stderr)
	case "verify-stream":
		err = runVerifyStream(args, stdout, stderr)
	case "verify-relay":
		err = runVerifyRelay(args, stdout, stderr)
	case "verify-healing":
		err = runVerifyHealing(args, stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "chaos-runner: unknown command %q\n", cmd)
		printUsage(stderr)
		return 2
	}
	if err != nil {
		fmt.Fprintf(stderr, "chaos-runner %s: %v\n", cmd, err)
		return 1
	}
	return 0
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: chaos-runner <command> [flags]

Commands:
  wait-ready      Poll gRPC Ping/ListGroups until the group has the expected members
  verify-stream   Query the catalog, then verify HTTP 200 + 206 Range SHA-256 continuity
  verify-relay    Assert Circuit Relay v2 reservation/circuit/byte metrics are non-zero
  verify-healing  Assert surviving peers retain the group catalog and pool leases

Run "chaos-runner <command> -h" for command-specific flags.`)
}

func grpcClient(addr string) (pbv1.DaemonServiceClient, func(), error) {
	if strings.TrimSpace(addr) == "" {
		return nil, nil, errors.New("--addr is required")
	}
	target := addr
	if !strings.HasPrefix(target, "unix://") && !strings.HasPrefix(target, "passthrough:///") {
		target = "passthrough:///" + target
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, fmt.Errorf("connect %s: %w", addr, err)
	}
	return pbv1.NewDaemonServiceClient(conn), func() { _ = conn.Close() }, nil
}

func runWaitReady(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("wait-ready", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		addr    string
		groupID string
		members int
		timeout time.Duration
	)
	fs.StringVar(&addr, "addr", "127.0.0.1:17421", "peerpolisd gRPC address")
	fs.StringVar(&groupID, "group", "", "Group ID to observe")
	fs.IntVar(&members, "members", 2, "Minimum group member count")
	fs.DurationVar(&timeout, "timeout", 120*time.Second, "Readiness timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if groupID == "" {
		return errors.New("--group is required")
	}
	client, closeFn, err := grpcClient(addr)
	if err != nil {
		return err
	}
	defer closeFn()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, lerr := client.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
		cancel()
		if lerr == nil && len(resp.GetMembers()) >= members {
			fmt.Fprintf(stdout, "ready: group=%s members=%d\n", groupID, len(resp.GetMembers()))
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("timed out after %s waiting for %d members of group %s", timeout, members, groupID)
}

func runVerifyStream(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify-stream", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		addr        string
		groupID     string
		query       string
		streamURL   string
		wantHashHex string
		rangeBytes  int
		timeout     time.Duration
	)
	fs.StringVar(&addr, "addr", "127.0.0.1:17421", "peerpolisd gRPC address")
	fs.StringVar(&groupID, "group", "", "Group ID")
	fs.StringVar(&query, "query", "", "FTS5 search query used to resolve the stream URL")
	fs.StringVar(&streamURL, "url", "", "Explicit stream URL (skips catalog lookup)")
	fs.StringVar(&wantHashHex, "sha256", "", "Expected SHA-256 hex digest of the full stream")
	fs.IntVar(&rangeBytes, "range-bytes", 65536, "Number of leading bytes to verify via a 206 Range request")
	fs.DurationVar(&timeout, "timeout", 180*time.Second, "Overall verification timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if streamURL == "" && (groupID == "" || query == "") {
		return errors.New("either --url or both --group and --query are required")
	}

	deadlineCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if streamURL == "" {
		client, closeFn, err := grpcClient(addr)
		if err != nil {
			return err
		}
		defer closeFn()
		for {
			resp, serr := client.Search(deadlineCtx, &pbv1.SearchRequest{Query: query, GroupIds: []string{groupID}, Limit: 20})
			if serr == nil {
				for _, hit := range resp.GetHits() {
					if hit.GetStreamUrl() != "" {
						streamURL = hit.GetStreamUrl()
						break
					}
				}
			}
			if streamURL != "" {
				break
			}
			select {
			case <-deadlineCtx.Done():
				return fmt.Errorf("catalog did not expose a stream URL for query %q in group %s", query, groupID)
			case <-time.After(500 * time.Millisecond):
			}
		}
	}

	httpClient := &http.Client{Timeout: 90 * time.Second}
	full, status, err := httpBody(deadlineCtx, httpClient, streamURL, "")
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("full GET status=%d, want 200", status)
	}
	fullSum := sha256.Sum256(full)
	gotHex := hex.EncodeToString(fullSum[:])
	if wantHashHex != "" && !strings.EqualFold(strings.TrimSpace(wantHashHex), gotHex) {
		return fmt.Errorf("full stream SHA-256=%s, want %s", gotHex, wantHashHex)
	}

	if rangeBytes <= 0 || rangeBytes > len(full) {
		return fmt.Errorf("--range-bytes=%d is outside stream size %d", rangeBytes, len(full))
	}
	partial, status, err := httpBody(deadlineCtx, httpClient, streamURL, fmt.Sprintf("bytes=0-%d", rangeBytes-1))
	if err != nil {
		return err
	}
	if status != http.StatusPartialContent {
		return fmt.Errorf("range GET status=%d, want 206", status)
	}
	if !equalBytes(partial, full[:rangeBytes]) {
		return fmt.Errorf("range 0-%d payload differs from full stream bytes", rangeBytes-1)
	}

	tailLen := rangeBytes
	if tailLen > len(full) {
		tailLen = len(full)
	}
	tailStart := len(full) - tailLen
	tail, status, err := httpBody(deadlineCtx, httpClient, streamURL, fmt.Sprintf("bytes=%d-%d", tailStart, len(full)-1))
	if err != nil {
		return err
	}
	if status != http.StatusPartialContent || !equalBytes(tail, full[tailStart:]) {
		return fmt.Errorf("tail Range verification failed (status=%d)", status)
	}
	fmt.Fprintf(stdout, "stream-ok: url=%s bytes=%d sha256=%s range=206 tail=206\n", streamURL, len(full), gotHex)
	return nil
}

func httpBody(ctx context.Context, client *http.Client, url, rangeHeader string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, err
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return body, resp.StatusCode, nil
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func runVerifyRelay(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify-relay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		metricsURL  string
		minBytes    uint64
		minCircuits uint64
		minReserves uint64
		timeout     time.Duration
	)
	fs.StringVar(&metricsURL, "metrics-url", "http://127.0.0.1:17423/metrics", "peerpolis-relay Prometheus metrics URL")
	fs.Uint64Var(&minBytes, "min-bytes", 1, "Minimum peerpolis_relay_bytes_transferred_total")
	fs.Uint64Var(&minCircuits, "min-circuits", 1, "Minimum peerpolis_relay_circuits_total")
	fs.Uint64Var(&minReserves, "min-reservations", 1, "Minimum peerpolis_relay_reservations_total")
	fs.DurationVar(&timeout, "timeout", 60*time.Second, "Metrics scrape timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	values := map[string]uint64{}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, metricsURL, nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			scanner := bufio.NewScanner(resp.Body)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				fields := strings.Fields(line)
				if len(fields) != 2 {
					continue
				}
				if v, perr := strconv.ParseUint(fields[1], 10, 64); perr == nil {
					values[fields[0]] = v
				}
			}
			_ = resp.Body.Close()
			if values["peerpolis_relay_bytes_transferred_total"] >= minBytes &&
				values["peerpolis_relay_circuits_total"] >= minCircuits &&
				values["peerpolis_relay_reservations_total"] >= minReserves {
				fmt.Fprintf(stdout, "relay-ok: bytes=%d circuits=%d reservations=%d\n",
					values["peerpolis_relay_bytes_transferred_total"],
					values["peerpolis_relay_circuits_total"],
					values["peerpolis_relay_reservations_total"])
				return nil
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("relay metrics did not reach thresholds: bytes=%d circuits=%d reservations=%d",
		values["peerpolis_relay_bytes_transferred_total"],
		values["peerpolis_relay_circuits_total"],
		values["peerpolis_relay_reservations_total"])
}

func runVerifyHealing(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify-healing", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		addr      string
		groupID   string
		members   int
		minLeases int
		timeout   time.Duration
	)
	fs.StringVar(&addr, "addr", "127.0.0.1:17421", "Surviving peer gRPC address")
	fs.StringVar(&groupID, "group", "", "Group ID")
	fs.IntVar(&members, "members", 2, "Minimum surviving group members")
	fs.IntVar(&minLeases, "min-leases", 1, "Minimum pool leases retained after the failure")
	fs.DurationVar(&timeout, "timeout", 120*time.Second, "Healing verification timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if groupID == "" {
		return errors.New("--group is required")
	}
	client, closeFn, err := grpcClient(addr)
	if err != nil {
		return err
	}
	defer closeFn()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		memberResp, merr := client.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
		leaseResp, lerr := client.ListPoolLeases(ctx, &pbv1.ListPoolLeasesRequest{GroupId: groupID})
		cancel()
		if merr == nil && lerr == nil && len(memberResp.GetMembers()) >= members && len(leaseResp.GetLeases()) >= minLeases {
			fmt.Fprintf(stdout, "healing-ok: group=%s members=%d leases=%d pool_bytes=%d\n",
				groupID, len(memberResp.GetMembers()), len(leaseResp.GetLeases()), leaseResp.GetTotalPoolBytes())
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %d members and %d pool leases in group %s", members, minLeases, groupID)
}
