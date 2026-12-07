// Command labmanagerctl is the labmanager operator CLI (US-006): lab
// creation, node registration, capture/deploy/rollback arming, atomic lab
// switching with optional Wake-on-LAN (US-007), and status inspection
// against a labmanagerd server.
//
// Every command supports --json for machine-readable output. The server URL
// and admin token default to the LABMANAGER_SERVER / LABMANAGER_ADMIN_TOKEN
// environment variables.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"text/tabwriter"
	"time"
)

// wire shapes mirroring internal/server/admin.go.
type labJSON struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
}

type nodeJSON struct {
	MAC         string    `json:"mac"`
	LabID       string    `json:"lab_id"`
	Hostname    string    `json:"hostname"`
	TargetDevID string    `json:"target_dev_id"`
	WOLMAC      string    `json:"wol_mac"`
	State       string    `json:"state"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type revisionJSON struct {
	ID             string    `json:"id"`
	LabID          string    `json:"lab_id"`
	NodeMAC        string    `json:"node_mac"`
	Seq            int       `json:"seq"`
	SHA256Manifest string    `json:"sha256_manifest"`
	CreatedAt      time.Time `json:"created_at"`
}

type leaseJSON struct {
	Token      string    `json:"token"`
	NodeMAC    string    `json:"node_mac"`
	LabID      string    `json:"lab_id"`
	RevisionID string    `json:"revision_id,omitempty"`
	Mode       string    `json:"mode"`
	State      string    `json:"state"`
	ExpiresAt  time.Time `json:"expires_at"`
	CreatedAt  time.Time `json:"created_at"`
}

type switchNodeJSON struct {
	MAC        string `json:"mac"`
	State      string `json:"state"`
	RevisionID string `json:"revision_id"`
	LeaseToken string `json:"lease_token"`
	Woken      bool   `json:"woken"`
	WakeError  string `json:"wake_error,omitempty"`
}

type switchResponse struct {
	LabID         string           `json:"lab_id"`
	ExpiredLeases int              `json:"expired_leases"`
	Wake          bool             `json:"wake"`
	Nodes         []switchNodeJSON `json:"nodes"`
}

type statusResponse struct {
	Node         nodeJSON       `json:"node"`
	Revisions    []revisionJSON `json:"revisions"`
	PendingLease *leaseJSON     `json:"pending_lease"`
}

type leaseResponse struct {
	Lease     leaseJSON `json:"lease"`
	NodeState string    `json:"node_state"`
}

// apiError is the error envelope returned by every labmanagerd endpoint.
type apiError struct {
	Status int
	Msg    string
}

func (e *apiError) Error() string { return e.Msg }

// options carries the global flags shared by every subcommand.
type options struct {
	server string
	token  string
	asJSON bool
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "labmanagerctl:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("labmanagerctl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	opts := &options{}
	fs.StringVar(&opts.server, "server", envOr("LABMANAGER_SERVER", "http://localhost:8080"),
		"labmanagerd base URL (env LABMANAGER_SERVER)")
	fs.StringVar(&opts.token, "token", os.Getenv("LABMANAGER_ADMIN_TOKEN"),
		"admin bearer token (env LABMANAGER_ADMIN_TOKEN)")
	fs.BoolVar(&opts.asJSON, "json", false, "machine-readable JSON output")
	fs.Usage = func() { usage(stderr) }

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() == 0 {
		usage(stderr)
		return errors.New("no command given")
	}
	cmd, rest := fs.Arg(0), fs.Args()[1:]

	switch cmd {
	case "help":
		usage(stdout)
		return nil
	case "lab":
		return cmdLab(opts, stdout, rest)
	case "node":
		return cmdNode(opts, stdout, rest)
	case "capture":
		return cmdArm(opts, stdout, rest, "CAPTURE")
	case "deploy":
		return cmdArm(opts, stdout, rest, "DEPLOY")
	case "rollback":
		return cmdRollback(opts, stdout, rest)
	case "switch":
		return cmdSwitch(opts, stdout, rest)
	case "status":
		return cmdStatus(opts, stdout, rest)
	default:
		return fmt.Errorf("unknown command %q (try 'labmanagerctl help')", cmd)
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `labmanagerctl — labmanager operator CLI

Usage:
  labmanagerctl [--server URL] [--token TOKEN] [--json] <command> [args]

Commands:
  lab create <id> [--name NAME] [--description DESC]   create a lab
  node register <mac> --lab ID --hostname HOST         register a node
                --target-dev-id ID [--wol-mac MAC]
  capture <mac> [--ttl 30m]                            arm a CAPTURE lease
  deploy <mac> --revision ID [--ttl 30m]               arm a DEPLOY lease
  rollback <mac> [--to SEQ] [--ttl 30m]                redeploy a revision
                                                       (default: latest)
  switch <lab_id> [--wake] [--ttl 30m]                 atomically re-arm every
                                                       node of a lab for DEPLOY
                                                       (--wake: WoL broadcast)
  status [<mac>]                                       list labs/nodes, or
                                                       node detail + revisions

Environment:
  LABMANAGER_SERVER         default --server  (http://localhost:8080)
  LABMANAGER_ADMIN_TOKEN    default --token   (required; the admin API is
                            fail-closed when unset on the server)

Arming a lease prints a one-shot token; the node consumes it on its next
PXE boot. See PRD.json (US-006) and worker/SPEC.md for the task contract.
`)
}

// ---------------------------------------------------------------- flag plumbing

// splitFlags partitions args into flag arguments (for flag.FlagSet) and
// positional arguments, allowing flags to appear after positional
// arguments: the stdlib flag package stops parsing at the first positional,
// so "lab create lab1 --name X" would otherwise drop --name. valueFlags
// names the flags that consume the following argument as their value.
func splitFlags(args []string, valueFlags map[string]bool) (flagArgs, positional []string, err error) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if len(a) > 1 && strings.HasPrefix(a, "-") && !strings.Contains(a, "=") {
			name := strings.TrimLeft(a, "-")
			flagArgs = append(flagArgs, a)
			if valueFlags[name] {
				if i+1 >= len(args) {
					return nil, nil, fmt.Errorf("flag %s requires a value", a)
				}
				i++
				flagArgs = append(flagArgs, args[i])
			}
			continue
		}
		positional = append(positional, a)
	}
	return flagArgs, positional, nil
}

// ---------------------------------------------------------------- subcommands

func cmdLab(opts *options, stdout io.Writer, args []string) error {
	if len(args) == 0 {
		return errors.New("lab: expected a subcommand (create)")
	}
	sub, rest := args[0], args[1:]
	if sub != "create" {
		return fmt.Errorf("lab: unknown subcommand %q (want: create)", sub)
	}
	fs := flag.NewFlagSet("lab create", flag.ContinueOnError)
	fs.SetOutput(stdout)
	name := fs.String("name", "", "lab display name (required)")
	desc := fs.String("description", "", "lab description")
	fa, pos, err := splitFlags(rest, map[string]bool{"name": true, "description": true})
	if err != nil {
		return err
	}
	if err := fs.Parse(fa); err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("lab create: usage: labmanagerctl lab create <id> [--name NAME] [--description DESC]")
	}
	if *name == "" {
		return errors.New("lab create: --name is required")
	}

	var out struct {
		Lab labJSON `json:"lab"`
	}
	if err := opts.client().doJSON(context.Background(), "POST", "/api/v1/admin/labs",
		map[string]string{"id": pos[0], "name": *name, "description": *desc}, &out); err != nil {
		return err
	}
	if opts.asJSON {
		return writeJSON(stdout, out)
	}
	w := tabwriter.NewWriter(stdout, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "ID\tNAME\tDESCRIPTION\tCREATED")
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", out.Lab.ID, out.Lab.Name, dashIfEmpty(out.Lab.Description), out.Lab.CreatedAt.Local().Format(time.DateTime))
	return w.Flush()
}

func cmdNode(opts *options, stdout io.Writer, args []string) error {
	if len(args) == 0 {
		return errors.New("node: expected a subcommand (register)")
	}
	sub, rest := args[0], args[1:]
	if sub != "register" {
		return fmt.Errorf("node: unknown subcommand %q (want: register)", sub)
	}
	fs := flag.NewFlagSet("node register", flag.ContinueOnError)
	fs.SetOutput(stdout)
	lab := fs.String("lab", "", "lab id (required)")
	hostname := fs.String("hostname", "", "node hostname (required)")
	target := fs.String("target-dev-id", "", "/dev/disk/by-id name of the target disk (required)")
	wol := fs.String("wol-mac", "", "secondary NIC MAC for Wake-on-LAN (optional)")
	fa, pos, err := splitFlags(rest, map[string]bool{"lab": true, "hostname": true, "target-dev-id": true, "wol-mac": true})
	if err != nil {
		return err
	}
	if err := fs.Parse(fa); err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("node register: usage: labmanagerctl node register <mac> --lab ID --hostname HOST --target-dev-id ID [--wol-mac MAC]")
	}
	if *lab == "" || *hostname == "" || *target == "" {
		return errors.New("node register: --lab, --hostname, and --target-dev-id are required")
	}

	var out struct {
		Node nodeJSON `json:"node"`
	}
	body := map[string]string{
		"mac":           pos[0],
		"lab_id":        *lab,
		"hostname":      *hostname,
		"target_dev_id": *target,
		"wol_mac":       *wol,
	}
	if err := opts.client().doJSON(context.Background(), "POST", "/api/v1/admin/nodes", body, &out); err != nil {
		return err
	}
	if opts.asJSON {
		return writeJSON(stdout, out)
	}
	fmt.Fprintf(stdout, "Registered node %s (lab %s, state %s)\n", out.Node.MAC, out.Node.LabID, out.Node.State)
	return nil
}

// cmdArm implements capture/deploy: parse flags, POST the lease, print the
// one-shot token. mode is CAPTURE or DEPLOY.
func cmdArm(opts *options, stdout io.Writer, args []string, mode string) error {
	fs := flag.NewFlagSet(mode, flag.ContinueOnError)
	fs.SetOutput(stdout)
	revision := fs.String("revision", "", "revision id to deploy (DEPLOY only)")
	ttl := fs.Duration("ttl", 30*time.Minute, "lease TTL (e.g. 30m, 2h)")
	fa, pos, err := splitFlags(args, map[string]bool{"revision": true, "ttl": true})
	if err != nil {
		return err
	}
	if err := fs.Parse(fa); err != nil {
		return err
	}
	if len(pos) != 1 {
		if mode == "DEPLOY" {
			return errors.New("deploy: usage: labmanagerctl deploy <mac> --revision ID [--ttl 30m]")
		}
		return errors.New("capture: usage: labmanagerctl capture <mac> [--ttl 30m]")
	}
	mac := pos[0]

	revisionID := *revision
	if mode == "DEPLOY" {
		if revisionID == "" {
			return errors.New("deploy: --revision is required (see 'labmanagerctl status <mac>')")
		}
	} else if revisionID != "" {
		return errors.New("capture: takes no --revision")
	}
	secs := int(ttl.Seconds())
	if secs < 0 {
		return errors.New("ttl must not be negative")
	}

	var out leaseResponse
	body := map[string]any{
		"node_mac":    mac,
		"mode":        mode,
		"ttl_seconds": secs,
	}
	if revisionID != "" {
		body["revision_id"] = revisionID
	}
	if err := opts.client().doJSON(context.Background(), "POST", "/api/v1/admin/leases", body, &out); err != nil {
		return err
	}
	if opts.asJSON {
		return writeJSON(stdout, out)
	}
	printLeaseArmed(stdout, out)
	return nil
}

// cmdRollback resolves the target revision client-side (latest, or --to SEQ)
// and arms a DEPLOY lease for it.
func cmdRollback(opts *options, stdout io.Writer, args []string) error {
	fs := flag.NewFlagSet("rollback", flag.ContinueOnError)
	fs.SetOutput(stdout)
	to := fs.Int("to", 0, "revision seq to roll back to (default: latest)")
	ttl := fs.Duration("ttl", 30*time.Minute, "lease TTL (e.g. 30m, 2h)")
	fa, pos, err := splitFlags(args, map[string]bool{"to": true, "ttl": true})
	if err != nil {
		return err
	}
	if err := fs.Parse(fa); err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("rollback: usage: labmanagerctl rollback <mac> [--to SEQ] [--ttl 30m]")
	}
	mac := pos[0]

	var st statusResponse
	if err := opts.client().doJSON(context.Background(), "GET",
		"/api/v1/admin/nodes/"+url.PathEscape(mac), nil, &st); err != nil {
		return err
	}
	if len(st.Revisions) == 0 {
		return fmt.Errorf("node %s has no revisions to roll back to", mac)
	}
	// The server lists revisions seq-ascending; latest is the last entry.
	target := st.Revisions[len(st.Revisions)-1]
	if *to != 0 {
		found := false
		for _, r := range st.Revisions {
			if r.Seq == *to {
				target, found = r, true
				break
			}
		}
		if !found {
			return fmt.Errorf("node %s has no revision seq %d", mac, *to)
		}
	}

	var out leaseResponse
	body := map[string]any{
		"node_mac":    mac,
		"mode":        "DEPLOY",
		"revision_id": target.ID,
		"ttl_seconds": int(ttl.Seconds()),
	}
	if err := opts.client().doJSON(context.Background(), "POST", "/api/v1/admin/leases", body, &out); err != nil {
		return err
	}
	if opts.asJSON {
		return writeJSON(stdout, out)
	}
	fmt.Fprintf(stdout, "Rolling back %s to revision seq %d (%s)\n", mac, target.Seq, target.ID)
	printLeaseArmed(stdout, out)
	return nil
}

// cmdSwitch implements the lab switch (US-007): the server atomically
// expires the lab's pending leases and re-arms every member node for DEPLOY
// at its latest valid revision. --wake additionally broadcasts a WoL magic
// packet per node (wol_mac preferred when configured).
func cmdSwitch(opts *options, stdout io.Writer, args []string) error {
	fs := flag.NewFlagSet("switch", flag.ContinueOnError)
	fs.SetOutput(stdout)
	wake := fs.Bool("wake", false, "broadcast Wake-on-LAN magic packets to the lab's nodes")
	ttl := fs.Duration("ttl", 30*time.Minute, "lease TTL (e.g. 30m, 2h)")
	fa, pos, err := splitFlags(args, map[string]bool{"ttl": true})
	if err != nil {
		return err
	}
	if err := fs.Parse(fa); err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("switch: usage: labmanagerctl switch <lab_id> [--wake] [--ttl 30m]")
	}
	secs := int(ttl.Seconds())
	if secs < 0 {
		return errors.New("ttl must not be negative")
	}

	var out switchResponse
	body := map[string]any{
		"lab_id":      pos[0],
		"wake":        *wake,
		"ttl_seconds": secs,
	}
	if err := opts.client().doJSON(context.Background(), "POST", "/api/v1/admin/switch", body, &out); err != nil {
		return err
	}
	if opts.asJSON {
		return writeJSON(stdout, out)
	}

	fmt.Fprintf(stdout, "Lab %s switched — %d pending lease(s) expired, %d node(s) armed for DEPLOY\n",
		out.LabID, out.ExpiredLeases, len(out.Nodes))
	w := tabwriter.NewWriter(stdout, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "MAC\tSTATE\tREVISION\tLEASE TOKEN\tWAKE")
	for _, n := range out.Nodes {
		wakeStr := "-"
		switch {
		case !out.Wake:
		case n.Woken:
			wakeStr = "woken"
		default:
			wakeStr = "FAILED: " + n.WakeError
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", n.MAC, n.State, n.RevisionID, n.LeaseToken, wakeStr)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintln(stdout)
	fmt.Fprintln(stdout, "Nodes boot into their PXE worker, which consumes the lease once.")
	return nil
}

func cmdStatus(opts *options, stdout io.Writer, args []string) error {
	if len(args) > 1 {
		return errors.New("status: usage: labmanagerctl status [<mac>]")
	}
	if len(args) == 1 {
		return statusNode(opts, stdout, args[0])
	}

	var labWrap struct {
		Labs []labJSON `json:"labs"`
	}
	if err := opts.client().doJSON(context.Background(), "GET", "/api/v1/admin/labs", nil, &labWrap); err != nil {
		return err
	}
	var nodeWrap struct {
		Nodes []nodeJSON `json:"nodes"`
	}
	if err := opts.client().doJSON(context.Background(), "GET", "/api/v1/admin/nodes", nil, &nodeWrap); err != nil {
		return err
	}
	out := struct {
		Labs  []labJSON  `json:"labs"`
		Nodes []nodeJSON `json:"nodes"`
	}{Labs: labWrap.Labs, Nodes: nodeWrap.Nodes}

	if opts.asJSON {
		return writeJSON(stdout, out)
	}
	w := tabwriter.NewWriter(stdout, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "LABS")
	fmt.Fprintln(w, "ID\tNAME\tDESCRIPTION\tCREATED")
	if len(out.Labs) == 0 {
		fmt.Fprintln(w, "(none)")
	}
	for _, l := range out.Labs {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", l.ID, l.Name, dashIfEmpty(l.Description), l.CreatedAt.Local().Format(time.DateTime))
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "NODES")
	fmt.Fprintln(w, "MAC\tLAB\tHOSTNAME\tTARGET\tSTATE\tUPDATED")
	if len(out.Nodes) == 0 {
		fmt.Fprintln(w, "(none)")
	}
	for _, n := range out.Nodes {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n",
			n.MAC, n.LabID, n.Hostname, dashIfEmpty(n.TargetDevID), n.State, n.UpdatedAt.Local().Format(time.DateTime))
	}
	return w.Flush()
}

func statusNode(opts *options, stdout io.Writer, mac string) error {
	var st statusResponse
	if err := opts.client().doJSON(context.Background(), "GET",
		"/api/v1/admin/nodes/"+url.PathEscape(mac), nil, &st); err != nil {
		return err
	}
	if opts.asJSON {
		return writeJSON(stdout, st)
	}
	n := st.Node
	fmt.Fprintf(stdout, "NODE %s\n", n.MAC)
	fmt.Fprintf(stdout, "  lab:            %s\n", n.LabID)
	fmt.Fprintf(stdout, "  hostname:       %s\n", dashIfEmpty(n.Hostname))
	fmt.Fprintf(stdout, "  target disk:    %s\n", dashIfEmpty(n.TargetDevID))
	fmt.Fprintf(stdout, "  wol mac:        %s\n", dashIfEmpty(n.WOLMAC))
	fmt.Fprintf(stdout, "  state:          %s\n", n.State)
	fmt.Fprintf(stdout, "  updated:        %s\n", n.UpdatedAt.Local().Format(time.DateTime))
	fmt.Fprintln(stdout)

	w := tabwriter.NewWriter(stdout, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "REVISIONS")
	fmt.Fprintln(w, "SEQ\tID\tSHA256(MANIFEST)\tCREATED")
	if len(st.Revisions) == 0 {
		fmt.Fprintln(w, "(none)")
	}
	for _, r := range st.Revisions {
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", r.Seq, r.ID, shortSHA(r.SHA256Manifest), r.CreatedAt.Local().Format(time.DateTime))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintln(stdout)
	if st.PendingLease == nil {
		fmt.Fprintln(stdout, "PENDING LEASE: none")
		return nil
	}
	l := *st.PendingLease
	fmt.Fprintln(stdout, "PENDING LEASE")
	fmt.Fprintf(stdout, "  token:     %s\n", l.Token)
	fmt.Fprintf(stdout, "  mode:      %s\n", l.Mode)
	fmt.Fprintf(stdout, "  revision:  %s\n", dashIfEmpty(l.RevisionID))
	fmt.Fprintf(stdout, "  expires:   %s\n", l.ExpiresAt.Local().Format(time.DateTime))
	return nil
}

// ---------------------------------------------------------------- plumbing

type client struct {
	base  string
	token string
	http  *http.Client
}

func (o *options) client() *client {
	return &client{
		base:  strings.TrimRight(o.server, "/"),
		token: o.token,
		http:  &http.Client{Timeout: 30 * time.Second},
	}
}

// doJSON performs one API call. body may be nil (GET); out may be nil to
// discard the response. Non-2xx responses become *apiError.
func (c *client) doJSON(ctx context.Context, method, path string, body, out any) error {
	var rdr io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		rdr = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("connect to %s: %w (is labmanagerd running? check --server)", c.base, err)
	}
	defer res.Body.Close()

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		msg := strings.TrimSpace(string(data))
		var env struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &env) == nil && env.Error != "" {
			msg = env.Error
		}
		switch res.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			msg += " — check --token / LABMANAGER_ADMIN_TOKEN"
		case http.StatusServiceUnavailable:
			msg += " — start labmanagerd with LABMANAGER_ADMIN_TOKEN set"
		}
		return &apiError{Status: res.StatusCode, Msg: fmt.Sprintf("%s %s: %s", method, path, msg)}
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}

func printLeaseArmed(stdout io.Writer, out leaseResponse) {
	l := out.Lease
	rev := "(none)"
	if l.RevisionID != "" {
		rev = l.RevisionID
	}
	fmt.Fprintln(stdout, "Lease armed — boot the node; its PXE worker consumes this token once.")
	fmt.Fprintf(stdout, "  token:      %s\n", l.Token)
	fmt.Fprintf(stdout, "  mode:       %s\n", l.Mode)
	fmt.Fprintf(stdout, "  node:       %s\n", l.NodeMAC)
	fmt.Fprintf(stdout, "  revision:   %s\n", rev)
	fmt.Fprintf(stdout, "  expires:    %s\n", l.ExpiresAt.Local().Format(time.DateTime))
	fmt.Fprintf(stdout, "  node state: %s\n", out.NodeState)
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}
