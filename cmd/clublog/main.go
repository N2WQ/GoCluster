// File role: Offline operator commands for Club Log downgrade staging and
// clearing a recorded provider hold after the documented manual checks.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"dxcluster/internal/clublog"
	"dxcluster/spot"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

const usage = `Usage:
  clublog stage-downgrade -source-users DIR -destination NEW_DIR -taxonomy FILE
  clublog clear-hold -state-dir DIR -callsign BASE -request global|world|usage|BAND/MODE

Stop GoCluster and all other writers before either command. Stage-downgrade
prepares NEW_DIR/users and private recovery material separately. Clear-hold
requires provider verification before resuming requests. MODE is cw, phone,
or data. BAND is the wavelength in meters, for example 20m/cw.
`

func run(args []string, out, errOut io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(errOut, usage)
		return errors.New("choose a Club Log command")
	}
	switch args[0] {
	case "stage-downgrade":
		return runStage(args[1:], out, errOut)
	case "clear-hold":
		return runClearHold(args[1:], out, errOut)
	case "-h", "--help", "help":
		fmt.Fprint(out, usage)
		return nil
	default:
		fmt.Fprint(errOut, usage)
		return errors.New("unknown Club Log command")
	}
}

func runStage(args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("stage-downgrade", flag.ContinueOnError)
	flags.SetOutput(errOut)
	source := flags.String("source-users", "", "current users directory, with all writers stopped")
	destination := flags.String("destination", "", "new output directory under an existing parent")
	taxonomy := flags.String("taxonomy", "", "spot taxonomy YAML used by the current node")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *source == "" || *destination == "" || *taxonomy == "" {
		return errors.New("stage-downgrade requires -source-users, -destination, and -taxonomy")
	}
	loaded, warnings, err := spot.LoadTaxonomyFileWithWarnings(*taxonomy)
	if err != nil {
		return err
	}
	for _, warning := range warnings {
		fmt.Fprintln(errOut, warning)
	}
	spot.ConfigureTaxonomy(loaded)
	summary, err := stageDowngrade(*source, *destination)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Staged %d files. Set aside %d rules in %d files. See recovery/manifest.jsonl.\n", summary.files, summary.rules, summary.affected)
	if summary.openPassBanks != 0 {
		fmt.Fprintf(out, "Removed all PASS rules from %d banks or presets. Their ordinary spots no longer require a PASS match.\n", summary.openPassBanks)
	}
	return nil
}

func runClearHold(args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("clear-hold", flag.ContinueOnError)
	flags.SetOutput(errOut)
	directory := flags.String("state-dir", "", "Club Log state directory, with the node stopped")
	callsign := flags.String("callsign", "", "authorized account base callsign")
	request := flags.String("request", "", "global, world, usage, or band/mode")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *directory == "" || *callsign == "" || *request == "" {
		return errors.New("clear-hold requires -state-dir, -callsign, and -request")
	}
	base := strings.ToUpper(strings.TrimSpace(*callsign))
	if !spot.IsValidNormalizedCallsign(base) || spot.NormalizeOwnCallsign(base) != base {
		return errors.New("clear-hold requires the authorized base callsign without a session suffix")
	}
	band, mode, err := parseHoldRequest(*request)
	if err != nil {
		return err
	}
	if err := clublog.ClearHold(*directory, base, band, mode); err != nil {
		return err
	}
	fmt.Fprintln(out, "Cleared the selected manual hold.")
	return nil
}

func parseHoldRequest(value string) (int, int, error) {
	switch value = strings.ToLower(value); value {
	case "global":
		return -1, -1, nil
	case "world":
		return 0, 0, nil
	case "usage":
		return -1, 0, nil
	}
	band, mode, ok := strings.Cut(value, "/")
	if ok {
		wavelength := map[string]int{"160m": 160, "80m": 80, "60m": 60, "40m": 40, "30m": 30, "20m": 20, "17m": 17, "15m": 15, "12m": 12, "10m": 10, "6m": 6}[band]
		modeID := map[string]int{"cw": 1, "phone": 2, "data": 3}[mode]
		if wavelength != 0 && modeID != 0 {
			return wavelength, modeID, nil
		}
	}
	return 0, 0, errors.New("invalid hold request: choose global, world, usage, or a supported band/mode such as 20m/cw")
}
