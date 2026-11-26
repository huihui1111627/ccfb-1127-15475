package main

import (
	"flag"
	"fmt"
	"os"

	"pagetable/internal/sim"
	"pagetable/internal/store"
)

func main() {
	seed := flag.Uint64("seed", 20261127, "PRNG seed")
	days := flag.Int("days", 30, "simulated days")
	updates := flag.Int("updates", 500, "updates per day")
	reports := flag.Int("reports", 200, "report queries per day")
	fill := flag.Int("fill", 70, "page fill percent")
	compactEvery := flag.Int("compact-every", 4000, "updates between compaction rounds (0 = off)")
	pageSize := flag.Int("page-size", 8192, "page size in bytes")
	verbose := flag.Bool("v", true, "print timeline samples")
	flag.Parse()

	sc := sim.DefaultScenario()
	sc.Seed = *seed
	sc.Days = *days
	sc.UpdatesPerDay = *updates
	sc.ReportReadsPerDay = *reports
	sc.FillPercent = *fill
	sc.CompactionEvery = *compactEvery

	opt := store.DefaultOptions()
	opt.PageSizeBytes = *pageSize
	opt.FillPercent = *fill

	rep := sim.Run(sc, opt, nil)
	fmt.Print(rep.Summary())
	if *verbose {
		fmt.Printf("\n%-8s %-10s %-12s %-12s %-12s %-8s %-8s\n",
			"rev", "pages", "table bytes", "naive table", "index bytes", "visible", "reclaim")
		step := len(rep.Timeline) / 12
		if step < 1 {
			step = 1
		}
		for i := 0; i < len(rep.Timeline); i += step {
			p := rep.Timeline[i]
			var ib, nb int64
			for _, v := range p.IndexBytes {
				ib += v
			}
			for _, v := range p.NaiveIndex {
				nb += v
			}
			fmt.Printf("%-8d %-10d %-12d %-12d %-12d %-8d %-8d\n",
				p.Rev, p.Pages, p.TableBytes, p.NaiveTable, ib, p.AllVisible, p.Reclaimable)
			_ = nb
		}
	}
	if rep.Mismatches > 0 {
		os.Exit(1)
	}
}
