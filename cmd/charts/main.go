// Command charts parses results/grpc-stock.txt, results/grpc-pbfast.txt, and
// results/binary-size.txt to generate charts/grpc-comparison.svg.
package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type sample struct {
	ns     float64
	bytes  int64
	allocs int64
}

type metric struct {
	ns     float64
	bytes  int64
	allocs int64
}

func medianF(xs []float64) float64 {
	cp := append([]float64(nil), xs...)
	sort.Float64s(cp)
	n := len(cp)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return cp[n/2]
	}
	return (cp[n/2-1] + cp[n/2]) / 2
}

func medianI(xs []int64) int64 {
	cp := append([]int64(nil), xs...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	n := len(cp)
	if n == 0 {
		return 0
	}
	return cp[n/2]
}

var (
	benchRe = regexp.MustCompile(`^(Benchmark\S+)\s+\d+\s+([\d.]+)\s+ns/op(?:\s+[\d.]+\s+MB/s)?\s+(\d+)\s+B/op\s+(\d+)\s+allocs/op`)
	cpuRe   = regexp.MustCompile(`-\d+$`)
)

func parseBenchFile(path, renameStd string, out map[string]metric) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	grouped := map[string][]sample{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		m := benchRe.FindStringSubmatch(strings.TrimSpace(sc.Text()))
		if m == nil {
			continue
		}
		name := cpuRe.ReplaceAllString(m[1], "")
		if renameStd != "" && strings.HasSuffix(name, "/Std") {
			name = strings.TrimSuffix(name, "/Std") + "/" + renameStd
		}
		ns, _ := strconv.ParseFloat(m[2], 64)
		b, _ := strconv.ParseInt(m[3], 10, 64)
		a, _ := strconv.ParseInt(m[4], 10, 64)
		grouped[name] = append(grouped[name], sample{ns: ns, bytes: b, allocs: a})
	}
	if err := sc.Err(); err != nil {
		return err
	}
	for k, list := range grouped {
		nss := make([]float64, len(list))
		bs := make([]int64, len(list))
		as := make([]int64, len(list))
		for i, s := range list {
			nss[i], bs[i], as[i] = s.ns, s.bytes, s.allocs
		}
		out[k] = metric{ns: medianF(nss), bytes: medianI(bs), allocs: medianI(as)}
	}
	return nil
}

func parseBinarySizes(path string) (map[string]int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	res := map[string]int64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		fields := strings.Fields(parts[1])
		if len(fields) == 0 {
			continue
		}
		v, err := strconv.ParseInt(fields[0], 10, 64)
		if err == nil {
			res[strings.TrimSpace(parts[0])] = v
		}
	}
	return res, sc.Err()
}

func fmtUS(ns float64) string {
	us := ns / 1000.0
	if us >= 1000 {
		return fmt.Sprintf("%.2f ms", us/1000.0)
	}
	if us >= 100 {
		return fmt.Sprintf("%.0f µs", us)
	}
	if us >= 10 {
		return fmt.Sprintf("%.1f µs", us)
	}
	return fmt.Sprintf("%.2f µs", us)
}

func fmtBytes(b int64) string {
	if b >= 1024 {
		kb := float64(b) / 1024.0
		if kb >= 100 {
			return fmt.Sprintf("%.0f KiB", kb)
		}
		return fmt.Sprintf("%.1f KiB", kb)
	}
	return fmt.Sprintf("%d B", b)
}

func fmtAllocs(a int64) string {
	if a == 1 {
		return "1 alloc"
	}
	if a >= 1000 {
		return fmt.Sprintf("%d,%03d allocs", a/1000, a%1000)
	}
	return fmt.Sprintf("%d allocs", a)
}

func esc(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;")
	return r.Replace(s)
}

func main() {
	data := map[string]metric{}
	if err := parseBenchFile("results/grpc-stock.txt", "", data); err != nil {
		panic(err)
	}
	if err := parseBenchFile("results/grpc-pbfast.txt", "ProtobufFast", data); err != nil {
		panic(err)
	}
	binSizes, err := parseBinarySizes("results/binary-size.txt")
	if err != nil {
		panic(err)
	}

	const (
		colBg       = "#FFFFFF"
		colPanel    = "#F8FAFC"
		colBorder   = "#E2E8F0"
		colText     = "#0F172A"
		colSub      = "#475569"
		colMuted    = "#64748B"
		colStd      = "#64748B"
		colVT       = "#D97706"
		colPBFast   = "#2563EB"
		colStdHyper = "#0D9488"
		colHyper    = "#7C3AED"
		colGrid     = "#E2E8F0"
	)

	const W, H = 1220, 1020
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" font-family="ui-sans-serif, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif">`, W, H, W, H)
	b.WriteByte('\n')
	fmt.Fprintf(&b, `<rect width="%d" height="%d" rx="14" fill="%s"/>`+"\n", W, H, colBg)

	// Header
	fmt.Fprintf(&b, `<text x="28" y="38" font-size="22" font-weight="700" fill="%s">gRPC Microservice Protobuf Benchmark — 203-RPC Enterprise Schema</text>`+"\n", colText)
	fmt.Fprintf(&b, `<text x="28" y="60" font-size="12.5" fill="%s">Raspberry Pi 4 (ARM64 Cortex-A72, 48 KiB L1i) · Go 1.27.4 · google.golang.org/grpc v1.86.0 · 5-sample medians</text>`+"\n", colSub)

	// Legend row
	type legItem struct {
		label string
		color string
		x     int
	}
	legend := []legItem{
		{"Stock google.golang.org/protobuf", colStd, 28},
		{"vtprotobuf (2.1 MiB codegen)", colVT, 248},
		{"tillknuesting/protobuf-go (1-line replace)", colPBFast, 446},
		{"Std Client → hyperpb-rw Server", colStdHyper, 724},
		{"tillknuesting/hyperpb-go (hyperpb-rw)", colHyper, 934},
	}
	for _, it := range legend {
		fmt.Fprintf(&b, `<rect x="%d" y="75" width="12" height="12" rx="3" fill="%s"/>`+"\n", it.x, it.color)
		fmt.Fprintf(&b, `<text x="%d" y="85.5" font-size="11.5" font-weight="600" fill="%s">%s</text>`+"\n", it.x+17, colText, esc(it.label))
	}

	// =========================================================================
	// PANEL 1: Pure Server-Side Pipeline (-cpu=1) — 2x2 grid of clean cards
	// =========================================================================
	fmt.Fprintf(&b, `<rect x="24" y="102" width="1172" height="378" rx="10" fill="%s" stroke="%s" stroke-width="1"/>`+"\n", colPanel, colBorder)
	fmt.Fprintf(&b, `<text x="42" y="128" font-size="15.5" font-weight="700" fill="%s">1. Server-Side Pipeline: CodecV2.Unmarshal → Handler → CodecV2.Marshal (-cpu=1, speedup vs Stock)</text>`+"\n", colText)
	fmt.Fprintf(&b, `<text x="42" y="146" font-size="11.5" fill="%s">Isolates server CPU &amp; GC pressure directly controlled by your serialization engine (higher speedup bar = faster)</text>`+"\n", colSub)

	type workloadCard struct {
		key      string
		title    string
		subtitle string
		col, row int
	}
	cards := []workloadCard{
		{"EnrichLog", "EnrichLog (1.6 KiB)", "RMW + 20-entry map", 0, 0},
		{"IngestOrderBatch", "IngestOrderBatch (42.7 KiB)", "150 nested orders + maps", 1, 0},
		{"IngestTelemetry", "IngestTelemetry (35.2 KiB)", "6,000 packed numeric points", 0, 1},
		{"Dispatch200RPCs", "Dispatch200RPCs (200 types)", "Random 200-RPC L1i cache stress", 1, 1},
	}

	p1Engines := []struct {
		key   string
		label string
		color string
	}{
		{"Std", "Stock protobuf", colStd},
		{"VT", "vtprotobuf", colVT},
		{"ProtobufFast", "protobuf-fast", colPBFast},
		{"HyperPB_RW", "hyperpb-rw", colHyper},
	}

	for _, c := range cards {
		cx := 42 + c.col*578
		cy := 160 + c.row*156
		cw, ch := 558, 144
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", cx, cy, cw, ch, colBorder)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">%s</text>`+"\n", cx+14, cy+22, colText, esc(c.title))
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">%s</text>`+"\n", cx+cw-14, cy+22, colMuted, esc(c.subtitle))

		base := data["BenchmarkServerPipeline/"+c.key+"/Std"]
		maxSp := 1.0
		for _, e := range p1Engines {
			m := data["BenchmarkServerPipeline/"+c.key+"/"+e.key]
			if sp := base.ns / m.ns; sp > maxSp {
				maxSp = sp
			}
		}
		scaleMax := math.Ceil(maxSp*1.12*2) / 2
		if scaleMax < 2.0 {
			scaleMax = 2.0
		}

		barX := cx + 114
		barMaxW := 240.0
		for i, e := range p1Engines {
			m := data["BenchmarkServerPipeline/"+c.key+"/"+e.key]
			sp := base.ns / m.ns
			ry := cy + 38 + i*25
			bw := math.Max(4.0, (sp/scaleMax)*barMaxW)
			fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11.5" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", barX-10, ry+13, colText, esc(e.label))
			fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="17" rx="4" fill="%s"/>`+"\n", barX, ry, bw, e.color)
			stat := fmt.Sprintf("%.2f×  (%s · %s)", sp, fmtUS(m.ns), fmtAllocs(m.allocs))
			fw := "500"
			tc := colSub
			if e.key == "HyperPB_RW" || e.key == "ProtobufFast" {
				fw = "700"
				tc = colText
			}
			fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" font-size="11" font-weight="%s" fill="%s">%s</text>`+"\n", float64(barX)+bw+8, float64(ry)+12.5, fw, tc, esc(stat))
		}
	}

	// =========================================================================
	// PANEL 2: End-to-End Real HTTP/2 TCP Loopback (BenchmarkGRPCTCP)
	// =========================================================================
	fmt.Fprintf(&b, `<rect x="24" y="494" width="1172" height="260" rx="10" fill="%s" stroke="%s" stroke-width="1"/>`+"\n", colPanel, colBorder)
	fmt.Fprintf(&b, `<text x="42" y="520" font-size="15.5" font-weight="700" fill="%s">2. End-to-End Real HTTP/2 TCP Loopback (google.golang.org/grpc over 127.0.0.1)</text>`+"\n", colText)
	fmt.Fprintf(&b, `<text x="42" y="538" font-size="11.5" fill="%s">Includes full gRPC framing, flow control, and kernel TCP loopback — showing Amdahl's Law honestly across payload sizes</text>`+"\n", colSub)

	// Panel 2 Left: IngestOrderBatch TCP Latency (lower is better)
	p2lx, p2ly, p2lw, p2lh := 42, 552, 558, 186
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p2lx, p2ly, p2lw, p2lh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">IngestOrderBatch TCP Latency (lower is better)</text>`+"\n", p2lx+14, p2ly+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">42.7 KiB · 150 orders</text>`+"\n", p2lx+p2lw-14, p2ly+22, colMuted)

	tcpModes := []struct {
		key   string
		label string
		color string
	}{
		{"Std", "Stock protobuf", colStd},
		{"StdClient_HyperServer", "StdCli → HyperSrv", colStdHyper},
		{"ProtobufFast", "protobuf-fast", colPBFast},
		{"VT", "vtprotobuf", colVT},
		{"HyperPB_RW", "hyperpb-rw", colHyper},
	}
	baseTCPOrder := data["BenchmarkGRPCTCP/IngestOrderBatch/Std"]
	barX2 := p2lx + 132
	barMaxW2 := 195.0
	for i, mInfo := range tcpModes {
		m := data["BenchmarkGRPCTCP/IngestOrderBatch/"+mInfo.key]
		sp := baseTCPOrder.ns / m.ns
		ry := p2ly + 38 + i*28
		bw := math.Max(6.0, (m.ns/baseTCPOrder.ns)*barMaxW2)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11.5" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", barX2-10, ry+14, colText, esc(mInfo.label))
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="19" rx="4" fill="%s"/>`+"\n", barX2, ry, bw, mInfo.color)
		lbl := fmt.Sprintf("%s  (%.2f× · %s)", fmtUS(m.ns), sp, fmtAllocs(m.allocs))
		fw := "500"
		tc := colSub
		if mInfo.key == "HyperPB_RW" {
			fw = "700"
			tc = colText
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" font-size="11" font-weight="%s" fill="%s">%s</text>`+"\n", float64(barX2)+bw+8, float64(ry)+13.5, fw, tc, esc(lbl))
	}

	// Panel 2 Right: End-to-End TCP Speedup across all 4 RPCs (grouped vertical bars)
	p2rx, p2ry, p2rw, p2rh := 620, 552, 558, 186
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p2rx, p2ry, p2rw, p2rh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">End-to-End TCP Speedup vs Stock (all 4 RPCs)</text>`+"\n", p2rx+14, p2ry+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">higher = faster</text>`+"\n", p2rx+p2rw-14, p2ry+22, colMuted)

	chartTop := float64(p2ry + 44)
	chartBot := float64(p2ry + 150)
	chartH := chartBot - chartTop
	maxTCPSp := 2.6

	// Horizontal gridlines at 1.0x, 1.5x, 2.0x, 2.5x
	for _, gv := range []float64{1.0, 1.5, 2.0, 2.5} {
		gy := chartBot - (gv/maxTCPSp)*chartH
		dash := ` stroke-dasharray="3,3"`
		scol := colGrid
		if gv == 1.0 {
			dash = ""
			scol = "#94A3B8"
		}
		fmt.Fprintf(&b, `<line x1="%d" y1="%.1f" x2="%d" y2="%.1f" stroke="%s" stroke-width="1"%s/>`+"\n", p2rx+42, gy, p2rx+p2rw-16, gy, scol, dash)
		fmt.Fprintf(&b, `<text x="%d" y="%.1f" font-size="10" fill="%s" text-anchor="end">%.1f×</text>`+"\n", p2rx+36, gy+3.5, colMuted, gv)
	}

	tcpWorkloads := []struct {
		key   string
		label string
	}{
		{"IngestOrderBatch", "OrderBatch (43K)"},
		{"IngestTelemetry", "Telemetry (35K)"},
		{"EnrichLog", "EnrichLog (1.6K)"},
		{"Dispatch200RPCs", "200 RPCs (168B)"},
	}
	tcpBarEngines := []struct {
		key   string
		color string
	}{
		{"ProtobufFast", colPBFast},
		{"VT", colVT},
		{"HyperPB_RW", colHyper},
	}
	groupW := float64(p2rw-68) / float64(len(tcpWorkloads))
	subBarW := 28.0
	subGap := 6.0
	for gi, tw := range tcpWorkloads {
		gx := float64(p2rx+50) + float64(gi)*groupW
		base := data["BenchmarkGRPCTCP/"+tw.key+"/Std"]
		totalBarsW := float64(len(tcpBarEngines))*subBarW + float64(len(tcpBarEngines)-1)*subGap
		startX := gx + (groupW-totalBarsW)/2.0
		for bi, be := range tcpBarEngines {
			m := data["BenchmarkGRPCTCP/"+tw.key+"/"+be.key]
			sp := base.ns / m.ns
			bh := (sp / maxTCPSp) * chartH
			bx := startX + float64(bi)*(subBarW+subGap)
			by := chartBot - bh
			fmt.Fprintf(&b, `<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="3" fill="%s"/>`+"\n", bx, by, subBarW, bh, be.color)
			fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" font-size="9.5" font-weight="700" fill="%s" text-anchor="middle">%.2f×</text>`+"\n", bx+subBarW/2, by-4, colText, sp)
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%d" font-size="11" font-weight="600" fill="%s" text-anchor="middle">%s</text>`+"\n", gx+groupW/2, p2ry+170, colText, esc(tw.label))
	}

	// =========================================================================
	// PANEL 3: Compiled .text Footprint & Heap Pressure
	// =========================================================================
	fmt.Fprintf(&b, `<rect x="24" y="768" width="1172" height="226" rx="10" fill="%s" stroke="%s" stroke-width="1"/>`+"\n", colPanel, colBorder)
	fmt.Fprintf(&b, `<text x="42" y="794" font-size="15.5" font-weight="700" fill="%s">3. Binary Codegen Footprint (.text) &amp; Heap Pressure on 203-RPC Microservice</text>`+"\n", colText)

	// Panel 3 Left: .text code sizes
	p3lx, p3ly, p3lw, p3lh := 42, 808, 558, 170
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p3lx, p3ly, p3lw, p3lh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">Compiled .text Code Size (go tool nm -size)</text>`+"\n", p3lx+14, p3ly+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">O(N) bloat vs O(1) VM</text>`+"\n", p3lx+p3lw-14, p3ly+22, colMuted)

	type textRow struct {
		label string
		bytes int64
		note  string
		color string
	}
	vtFuncs := binSizes["vtproto_generated_funcs"]
	textRows := []textRow{
		{"vtprotobuf codegen", binSizes["vtproto_codegen_text"], fmt.Sprintf("%d generated funcs · O(N)", vtFuncs), colVT},
		{"hyperpb-rw VM", binSizes["hyperpb_vm_text"], "shared bytecode VM · O(1)", colHyper},
		{"protobuf runtime", binSizes["protobuf_runtime_text"], "shared table engine · O(1)", colPBFast},
		{"google.golang.org/grpc", binSizes["grpc_text"], "HTTP/2 + gRPC core", "#94A3B8"},
		{"gen/pb (std structs)", binSizes["pb_std_text"], "203 RPC descriptors", colStd},
	}
	maxText := float64(textRows[0].bytes)
	tBarX := p3lx + 150
	tBarMaxW := 150.0
	for i, tr := range textRows {
		ry := p3ly + 36 + i*25
		bw := math.Max(6.0, (float64(tr.bytes)/maxText)*tBarMaxW)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", tBarX-10, ry+13, colText, esc(tr.label))
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="16" rx="4" fill="%s"/>`+"\n", tBarX, ry, bw, tr.color)
		lbl := fmt.Sprintf("%.0f KiB  (%s)", float64(tr.bytes)/1024.0, tr.note)
		fmt.Fprintf(&b, `<text x="%.1f" y="%d" font-size="10.5" fill="%s">%s</text>`+"\n", float64(tBarX)+bw+8, ry+12, colSub, esc(lbl))
	}

	// Panel 3 Right: Heap Allocated per IngestOrderBatch TCP RPC (B/op)
	p3rx, p3ry, p3rw, p3rh := 620, 808, 558, 170
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p3rx, p3ry, p3rw, p3rh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">Heap per OrderBatch TCP RPC (lower = less GC)</text>`+"\n", p3rx+14, p3ry+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">25× less heap on hyperpb-rw</text>`+"\n", p3rx+p3rw-14, p3ry+22, colMuted)

	maxHeap := float64(baseTCPOrder.bytes)
	hBarX := p3rx + 132
	hBarMaxW := 195.0
	heapOrder := []struct {
		key   string
		label string
		color string
	}{
		{"Std", "Stock protobuf", colStd},
		{"VT", "vtprotobuf", colVT},
		{"ProtobufFast", "protobuf-fast", colPBFast},
		{"StdClient_HyperServer", "StdCli → HyperSrv", colStdHyper},
		{"HyperPB_RW", "hyperpb-rw", colHyper},
	}
	for i, ho := range heapOrder {
		m := data["BenchmarkGRPCTCP/IngestOrderBatch/"+ho.key]
		ry := p3ry + 36 + i*25
		bw := math.Max(6.0, (float64(m.bytes)/maxHeap)*hBarMaxW)
		ratio := float64(baseTCPOrder.bytes) / float64(m.bytes)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", hBarX-10, ry+13, colText, esc(ho.label))
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="16" rx="4" fill="%s"/>`+"\n", hBarX, ry, bw, ho.color)
		lbl := fmt.Sprintf("%s · %s", fmtBytes(m.bytes), fmtAllocs(m.allocs))
		if ho.key != "Std" {
			lbl = fmt.Sprintf("%s (%.1f× less · %s)", fmtBytes(m.bytes), ratio, fmtAllocs(m.allocs))
		}
		fw := "500"
		tc := colSub
		if ho.key == "HyperPB_RW" {
			fw = "700"
			tc = colText
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%d" font-size="10.5" font-weight="%s" fill="%s">%s</text>`+"\n", float64(hBarX)+bw+8, ry+12, fw, tc, esc(lbl))
	}

	// Footer
	fmt.Fprintf(&b, `<text x="28" y="1010" font-size="10.5" fill="%s">Source: github.com/tillknuesting/grpc-protobuf-perf-demo · Protobuf forks: tillknuesting/protobuf-go &amp; tillknuesting/hyperpb-go</text>`+"\n", colMuted)
	b.WriteString("</svg>\n")

	if err := os.MkdirAll("charts", 0o755); err != nil {
		panic(err)
	}
	outPath := filepath.Join("charts", "grpc-comparison.svg")
	if err := os.WriteFile(outPath, []byte(b.String()), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", outPath, b.Len())
}
