package readcapacity

import (
	"encoding/json"
	"os"
	"sort"
	"testing"
)

type growthMode struct {
	Completed, Exact, Wrong int
	P95MS                   int64
}

func modes(r armReport) map[string]growthMode {
	out := map[string]growthMode{}
	for _, mode := range []string{"sum", "records"} {
		var m growthMode
		var lat []int64
		for _, q := range r.Queries {
			if q.Mode != mode {
				continue
			}
			m.Completed++
			if q.Exact {
				m.Exact++
			}
			if q.WrongAnswer {
				m.Wrong++
			}
			lat = append(lat, q.LatencyMS)
		}
		if len(lat) > 0 {
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			m.P95MS = lat[(95*len(lat)+99)/100-1]
		}
		out[mode] = m
	}
	return out
}

func compareGrowth(small, large armReport) (pass bool, selectiveRatio, qpsRatio float64) {
	s, l := modes(small)["records"], modes(large)["records"]
	if s.P95MS > 0 && l.Completed > 0 {
		selectiveRatio = float64(l.P95MS) / float64(s.P95MS)
	}
	if small.ExactQPS > 0 {
		qpsRatio = large.ExactQPS / small.ExactQPS
	}
	pass = small.Pass && large.Pass && small.CorpusMultiplier == 1 && large.CorpusMultiplier == 16 &&
		small.SeedAdmitted == 296 && large.SeedAdmitted == 4736 && small.Readers == 2 && large.Readers == 2 &&
		small.SetupCost != nil && small.SetupCost.Valid && small.MeasurementCost != nil && small.MeasurementCost.Valid &&
		large.SetupCost != nil && large.SetupCost.Valid && large.MeasurementCost != nil && large.MeasurementCost.Valid &&
		s.Completed > 0 && l.Completed > 0 && selectiveRatio <= 4 && qpsRatio >= .5
	return
}

func TestGrowthComparison(t *testing.T) {
	if ok, _, _ := compareGrowth(armReport{Pass: true}, armReport{Pass: true}); ok {
		t.Fatal("missing experiment accepted")
	}
	if got := modes(armReport{Queries: []queryObservation{{Mode: "records", LatencyMS: 10, Exact: true}, {Mode: "records", LatencyMS: 30, WrongAnswer: true}}})["records"]; got.P95MS != 30 || got.Exact != 1 || got.Wrong != 1 {
		t.Fatal(got)
	}
}

func TestReportGrowthPair(t *testing.T) {
	if os.Getenv("READ_CAPACITY_COMPARE") != "1" {
		t.Skip("explicit completed pair required")
	}
	read := func(path string) armReport {
		wire, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var r armReport
		if err := json.Unmarshal(wire, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	path := func(key, fallback string) string {
		if v := os.Getenv(key); v != "" {
			return v
		}
		return fallback
	}
	smallPath, largePath := path("READ_CAPACITY_SMALL_REPORT", "growth-small-2026-11-13.json"), path("READ_CAPACITY_LARGE_REPORT", "growth-large-2026-11-13.json")
	small, large := read(smallPath), read(largePath)
	pass, selective, qps := compareGrowth(small, large)
	report := struct {
		Pass                               bool
		SelectiveP95Growth, ExactQPSRatio  *float64
		SmallModes, LargeModes             map[string]growthMode
		SmallSetupError, LargeSetupError   string
		Protocol, SmallReport, LargeReport string
	}{Pass: pass, SmallModes: modes(small), LargeModes: modes(large), SmallSetupError: small.SetupError, LargeSetupError: large.SetupError, Protocol: "growth-protocol.json", SmallReport: smallPath, LargeReport: largePath}
	if len(large.Queries) > 0 && small.ExactQPS > 0 {
		report.SelectiveP95Growth, report.ExactQPSRatio = &selective, &qps
	}
	wire, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path("READ_CAPACITY_PAIR_REPORT", "growth-pair-2026-11-13.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(append(wire, '\n')); err != nil {
		t.Fatal(err)
	}
	t.Log(string(wire))
	if !pass {
		t.Error("frozen growth pair failed")
	}
}
