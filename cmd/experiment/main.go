// Command experiment runs the lab end to end and writes the evidence.
//
//	experiment run     produce a stream of commits on an orchestrated branch,
//	                   run the receiver and the scheduler against it, wait
//	                   until every commit is verified, and write a report
//	experiment sweep   repeat local runs over several strategies, flake
//	                   rates and seeds, and write one summary of them all
//	experiment compare write a comparison of several run reports
//
// In local mode the commits go to a scratch clone and the driver delivers
// signed push webhooks itself, and the scheduler uses the local executor.
// In github mode the commits are pushed to the repository, GitHub delivers
// the webhooks through `gh webhook forward`, and the scheduler dispatches
// GitHub Actions runs.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = runCmd(os.Args[2:])
	case "sweep":
		err = sweepCmd(os.Args[2:])
	case "compare":
		err = compareCmd(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "experiment:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: experiment run [flags] | experiment sweep [flags] | experiment compare [flags] report.json...")
	os.Exit(2)
}
