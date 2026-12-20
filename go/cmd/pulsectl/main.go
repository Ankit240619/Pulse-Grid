// Command pulsectl controls the fleet simulator's fault injection.
//
//	pulsectl fault add --os 18.2 --model Phone16-Pro --metric battery_drain_pct_hr,cpu_wakeups_min --mult 1.25
//	pulsectl fault list
//	pulsectl fault clear [--id 3]
//
// SIM_URL selects the simulator control API (default http://localhost:8091).
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"pulsegrid/internal/config"
	"pulsegrid/internal/faults"
)

const usage = `pulsectl: control PulseGrid fault injection

Usage:
  pulsectl fault add   --metric <m>[,<m>...] --mult <x> [--os <ver>] [--app <ver>] [--model <name>] [--region <name>]
  pulsectl fault list
  pulsectl fault clear [--id <n>]

Metrics: ` + "battery_drain_pct_hr, cpu_wakeups_min, cold_launch_ms, ui_hang_count, thermal_state" + `
Env: SIM_URL (default http://localhost:8091)
`

var client = &http.Client{Timeout: 10 * time.Second}

func main() {
	if len(os.Args) < 3 || os.Args[1] != "fault" {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	base := strings.TrimRight(config.String("SIM_URL", "http://localhost:8091"), "/") + "/v1/faults"

	var err error
	switch os.Args[2] {
	case "add":
		err = add(base, os.Args[3:])
	case "list":
		err = list(base)
	case "clear":
		err = clear(base, os.Args[3:])
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func add(base string, args []string) error {
	fs := flag.NewFlagSet("fault add", flag.ExitOnError)
	osv := fs.String("os", "", "OS version prefix, e.g. 18.2")
	app := fs.String("app", "", "app version prefix, e.g. 4.13")
	model := fs.String("model", "", "device model, e.g. Phone16-Pro")
	region := fs.String("region", "", "region, e.g. us-east")
	metric := fs.String("metric", "", "comma-separated metrics to degrade")
	mult := fs.Float64("mult", 0, "multiplier, e.g. 1.25 for +25%")
	_ = fs.Parse(args)

	rule := faults.Rule{
		OSVersion: *osv, AppVersion: *app, Model: *model, Region: *region,
		Metrics: splitList(*metric), Multiplier: *mult,
	}
	if err := rule.Validate(); err != nil {
		return err
	}
	body, _ := json.Marshal(rule)
	var out faults.Rule
	if err := do(http.MethodPost, base, body, http.StatusCreated, &out); err != nil {
		return err
	}
	fmt.Printf("fault %d added: %s x%.2f on %s\n", out.ID, strings.Join(out.Metrics, ","), out.Multiplier, selector(out))
	return nil
}

func list(base string) error {
	var rules []faults.Rule
	if err := do(http.MethodGet, base, nil, http.StatusOK, &rules); err != nil {
		return err
	}
	if len(rules) == 0 {
		fmt.Println("no active faults")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSELECTOR\tMETRICS\tMULT\tSINCE")
	for _, r := range rules {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%.2f\t%s\n", r.ID, selector(r), strings.Join(r.Metrics, ","),
			r.Multiplier, r.CreatedAt.Local().Format(time.TimeOnly))
	}
	return tw.Flush()
}

func clear(base string, args []string) error {
	fs := flag.NewFlagSet("fault clear", flag.ExitOnError)
	id := fs.Int("id", 0, "remove only this fault")
	_ = fs.Parse(args)
	url := base
	if *id > 0 {
		url = fmt.Sprintf("%s/%d", base, *id)
	}
	if err := do(http.MethodDelete, url, nil, http.StatusNoContent, nil); err != nil {
		return err
	}
	fmt.Println("cleared")
	return nil
}

func do(method, url string, body []byte, want int, out any) error {
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("simulator unreachable at %s: %w", url, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		return fmt.Errorf("%s %s: %s: %s", method, url, resp.Status, strings.TrimSpace(string(data)))
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func selector(r faults.Rule) string {
	var parts []string
	for _, kv := range [][2]string{{"os", r.OSVersion}, {"app", r.AppVersion}, {"model", r.Model}, {"region", r.Region}} {
		if kv[1] != "" {
			parts = append(parts, kv[0]+"="+kv[1])
		}
	}
	if len(parts) == 0 {
		return "entire fleet"
	}
	return strings.Join(parts, " ")
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
