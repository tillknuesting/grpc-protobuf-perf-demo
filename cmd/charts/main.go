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
		colBg          = "#FFFFFF"
		colPanel       = "#F8FAFC"
		colBorder      = "#E2E8F0"
		colText        = "#0F172A"
		colSub         = "#475569"
		colMuted       = "#64748B"
		colStd         = "#64748B"
		colVT          = "#D97706"
		colPBFast      = "#2563EB"
		colHyperGenGC  = "#0D9488"
		colHyperPooled = "#7C3AED"
		colStdHyper    = "#0891B2"
		colGrid        = "#E2E8F0"
	)

	const W, H = 1240, 1110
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
		{"Stock protobuf", colStd, 28},
		{"vtprotobuf (codegen)", colVT, 156},
		{"tillknuesting/protobuf-go (1-line drop-in)", colPBFast, 318},
		{"hyperpb-gen (100% GC-safe)", colHyperGenGC, 608},
		{"hyperpb-gen (opt-in pooled)", colHyperPooled, 822},
		{"StdCli → HyperSrv", colStdHyper, 1034},
	}
	for _, it := range legend {
		fmt.Fprintf(&b, `<rect x="%d" y="75" width="12" height="12" rx="3" fill="%s"/>`+"\n", it.x, it.color)
		fmt.Fprintf(&b, `<text x="%d" y="85.5" font-size="11.5" font-weight="600" fill="%s">%s</text>`+"\n", it.x+17, colText, esc(it.label))
	}

	// =========================================================================
	// PANEL 1: Pure Server-Side Pipeline (-cpu=1) — 2x2 grid (5 engines each)
	// =========================================================================
	fmt.Fprintf(&b, `<rect x="24" y="102" width="1192" height="426" rx="10" fill="%s" stroke="%s" stroke-width="1"/>`+"\n", colPanel, colBorder)
	fmt.Fprintf(&b, `<text x="42" y="128" font-size="15.5" font-weight="700" fill="%s">1. Server-Side Pipeline: CodecV2.Unmarshal → Handler → CodecV2.Marshal (-cpu=1, speedup vs Stock)</text>`+"\n", colText)
	fmt.Fprintf(&b, `<text x="42" y="146" font-size="11.5" fill="%s">Isolates server CPU &amp; GC directly controlled by your serialization engine (protobuf-fast beats vtprotobuf on all 4; hyperpb-gen pooled = 0 wrapper overhead)</text>`+"\n", colSub)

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
		{"HyperGen_GCSafe", "hyperpb-gen (GC)", colHyperGenGC},
		{"HyperGen_Pooled", "hyperpb-gen (pool)", colHyperPooled},
	}

	for _, c := range cards {
		cx := 42 + c.col*588
		cy := 160 + c.row*180
		cw, ch := 568, 168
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

		barX := cx + 130
		barMaxW := 210.0
		for i, e := range p1Engines {
			m := data["BenchmarkServerPipeline/"+c.key+"/"+e.key]
			sp := base.ns / m.ns
			ry := cy + 36 + i*25
			bw := math.Max(4.0, (sp/scaleMax)*barMaxW)
			fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", barX-10, ry+13, colText, esc(e.label))
			fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="17" rx="4" fill="%s"/>`+"\n", barX, ry, bw, e.color)
			stat := fmt.Sprintf("%.2f× (%s · %s)", sp, fmtUS(m.ns), fmtAllocs(m.allocs))
			fw := "500"
			tc := colSub
			if e.key == "HyperGen_Pooled" || e.key == "ProtobufFast" {
				fw = "700"
				tc = colText
			}
			fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" font-size="10.5" font-weight="%s" fill="%s">%s</text>`+"\n", float64(barX)+bw+8, float64(ry)+12.5, fw, tc, esc(stat))
		}
	}

	// =========================================================================
	// PANEL 2: End-to-End Real HTTP/2 TCP Loopback (BenchmarkGRPCTCP)
	// =========================================================================
	fmt.Fprintf(&b, `<rect x="24" y="542" width="1192" height="284" rx="10" fill="%s" stroke="%s" stroke-width="1"/>`+"\n", colPanel, colBorder)
	fmt.Fprintf(&b, `<text x="42" y="568" font-size="15.5" font-weight="700" fill="%s">2. End-to-End Real HTTP/2 TCP Loopback (google.golang.org/grpc over 127.0.0.1)</text>`+"\n", colText)
	fmt.Fprintf(&b, `<text x="42" y="586" font-size="11.5" fill="%s">Full gRPC framing + flow control + kernel TCP loopback — hyperpb-gen (100%% GC-safe) beats vtprotobuf &amp; protobuf-fast on large payloads</text>`+"\n", colSub)

	// Panel 2 Left: IngestOrderBatch TCP Latency (lower is better, 6 modes)
	p2lx, p2ly, p2lw, p2lh := 42, 600, 568, 210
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
		{"VT", "vtprotobuf", colVT},
		{"ProtobufFast", "protobuf-fast", colPBFast},
		{"HyperGen_GCSafe", "hyperpb-gen (GC)", colHyperGenGC},
		{"HyperGen_Pooled", "hyperpb-gen (pool)", colHyperPooled},
	}
	baseTCPOrder := data["BenchmarkGRPCTCP/IngestOrderBatch/Std"]
	barX2 := p2lx + 132
	barMaxW2 := 196.0
	for i, mInfo := range tcpModes {
		m := data["BenchmarkGRPCTCP/IngestOrderBatch/"+mInfo.key]
		sp := baseTCPOrder.ns / m.ns
		ry := p2ly + 36 + i*27
		bw := math.Max(6.0, (m.ns/baseTCPOrder.ns)*barMaxW2)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", barX2-10, ry+13, colText, esc(mInfo.label))
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="18" rx="4" fill="%s"/>`+"\n", barX2, ry, bw, mInfo.color)
		lbl := fmt.Sprintf("%s (%.2f× · %s)", fmtUS(m.ns), sp, fmtAllocs(m.allocs))
		fw := "500"
		tc := colSub
		if mInfo.key == "HyperGen_Pooled" || mInfo.key == "HyperGen_GCSafe" {
			fw = "700"
			tc = colText
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" font-size="10.5" font-weight="%s" fill="%s">%s</text>`+"\n", float64(barX2)+bw+8, float64(ry)+13, fw, tc, esc(lbl))
	}

	// Panel 2 Right: End-to-End TCP Speedup across all 4 RPCs (4 bars per group)
	p2rx, p2ry, p2rw, p2rh := 630, 600, 568, 210
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p2rx, p2ry, p2rw, p2rh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">End-to-End TCP Speedup vs Stock (all 4 RPCs)</text>`+"\n", p2rx+14, p2ry+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">higher = faster</text>`+"\n", p2rx+p2rw-14, p2ry+22, colMuted)

	chartTop := float64(p2ry + 46)
	chartBot := float64(p2ry + 174)
	chartH := chartBot - chartTop
	maxTCPSp := 2.6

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
		{"VT", colVT},
		{"ProtobufFast", colPBFast},
		{"HyperGen_GCSafe", colHyperGenGC},
		{"HyperGen_Pooled", colHyperPooled},
	}
	groupW := float64(p2rw-62) / float64(len(tcpWorkloads))
	subBarW := 23.0
	subGap := 4.0
	for gi, tw := range tcpWorkloads {
		gx := float64(p2rx+46) + float64(gi)*groupW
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
			fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" font-size="8.8" font-weight="700" fill="%s" text-anchor="middle">%.2f</text>`+"\n", bx+subBarW/2, by-4, colText, sp)
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%d" font-size="11" font-weight="600" fill="%s" text-anchor="middle">%s</text>`+"\n", gx+groupW/2, p2ry+194, colText, esc(tw.label))
	}

	// =========================================================================
	// PANEL 3: L1i Hot-Path Footprint & Heap Pressure
	// =========================================================================
	fmt.Fprintf(&b, `<rect x="24" y="840" width="1192" height="240" rx="10" fill="%s" stroke="%s" stroke-width="1"/>`+"\n", colPanel, colBorder)
	fmt.Fprintf(&b, `<text x="42" y="866" font-size="15.5" font-weight="700" fill="%s">3. Hot-Path L1i Codegen Footprint &amp; Heap Pressure (203-RPC Microservice)</text>`+"\n", colText)

	// Panel 3 Left: .text footprint (highlighting hot 200-RPC working set!)
	p3lx, p3ly, p3lw, p3lh := 42, 880, 568, 184
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p3lx, p3ly, p3lw, p3lh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">Compiled .text Footprint (go tool nm -size)</text>`+"\n", p3lx+14, p3ly+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">22× smaller hot L1i vs VT</text>`+"\n", p3lx+p3lw-14, p3ly+22, colMuted)

	type textRow struct {
		label string
		bytes int64
		note  string
		color string
	}
	vtFuncs := binSizes["vtproto_generated_funcs"]
	textRows := []textRow{
		{"vtprotobuf (all hot!)", binSizes["vtproto_codegen_text"], fmt.Sprintf("%d funcs · O(N) touched", vtFuncs), colVT},
		{"hyperpb-rw VM", binSizes["hyperpb_vm_text"], "shared bytecode VM · O(1)", colHyperPooled},
		{"protobuf-fast runtime", binSizes["protobuf_runtime_text"], "shared FastVM · O(1)", colPBFast},
		{"google.golang.org/grpc", binSizes["grpc_text"], "HTTP/2 + gRPC core", "#94A3B8"},
		{"gen/pb (std structs)", binSizes["pb_std_text"], "203 RPC descriptors", colStd},
		{"hyperpb-gen 200-RPC hot", binSizes["hpb_hot200_text"], "only called getters/setters", colHyperGenGC},
	}
	maxText := float64(textRows[0].bytes)
	tBarX := p3lx + 158
	tBarMaxW := 155.0
	for i, tr := range textRows {
		ry := p3ly + 34 + i*24
		bw := math.Max(6.0, (float64(tr.bytes)/maxText)*tBarMaxW)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="10.5" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", tBarX-10, ry+12, colText, esc(tr.label))
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="15" rx="3" fill="%s"/>`+"\n", tBarX, ry, bw, tr.color)
		lbl := fmt.Sprintf("%.0f KiB (%s)", float64(tr.bytes)/1024.0, tr.note)
		fmt.Fprintf(&b, `<text x="%.1f" y="%d" font-size="10" fill="%s">%s</text>`+"\n", float64(tBarX)+bw+8, ry+11, colSub, esc(lbl))
	}

	// Panel 3 Right: Heap Allocated per IngestOrderBatch TCP RPC (B/op & allocs)
	p3rx, p3ry, p3rw, p3rh := 630, 880, 568, 184
	fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="#FFFFFF" stroke="%s" stroke-width="1"/>`+"\n", p3rx, p3ry, p3rw, p3rh, colBorder)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="13" font-weight="700" fill="%s">Heap per OrderBatch TCP RPC (lower = less GC)</text>`+"\n", p3rx+14, p3ry+22, colText)
	fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="11" fill="%s" text-anchor="end">74× fewer allocs pooled</text>`+"\n", p3rx+p3rw-14, p3ry+22, colMuted)

	maxHeap := float64(baseTCPOrder.bytes)
	hBarX := p3rx + 132
	hBarMaxW := 185.0
	heapOrder := []struct {
		key   string
		label string
		color string
	}{
		{"Std", "Stock protobuf", colStd},
		{"VT", "vtprotobuf", colVT},
		{"HyperGen_GCSafe", "hyperpb-gen (GC)", colHyperGenGC},
		{"ProtobufFast", "protobuf-fast", colPBFast},
		{"StdClient_HyperServer", "StdCli → HyperSrv", colStdHyper},
		{"HyperGen_Pooled", "hyperpb-gen (pool)", colHyperPooled},
	}
	for i, ho := range heapOrder {
		m := data["BenchmarkGRPCTCP/IngestOrderBatch/"+ho.key]
		ry := p3ry + 34 + i*24
		bw := math.Max(6.0, (float64(m.bytes)/maxHeap)*hBarMaxW)
		ratio := float64(baseTCPOrder.bytes) / float64(m.bytes)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="10.5" font-weight="600" fill="%s" text-anchor="end">%s</text>`+"\n", hBarX-10, ry+12, colText, esc(ho.label))
		fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%.1f" height="15" rx="3" fill="%s"/>`+"\n", hBarX, ry, bw, ho.color)
		lbl := fmt.Sprintf("%s · %s", fmtBytes(m.bytes), fmtAllocs(m.allocs))
		if ho.key != "Std" {
			lbl = fmt.Sprintf("%s (%.1f× less · %s)", fmtBytes(m.bytes), ratio, fmtAllocs(m.allocs))
		}
		fw := "500"
		tc := colSub
		if ho.key == "HyperGen_Pooled" || ho.key == "ProtobufFast" {
			fw = "700"
			tc = colText
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%d" font-size="10" font-weight="%s" fill="%s">%s</text>`+"\n", float64(hBarX)+bw+8, ry+11, fw, tc, esc(lbl))
	}

	// Footer
	fmt.Fprintf(&b, `<text x="28" y="1098" font-size="10.5" fill="%s">Source: github.com/tillknuesting/grpc-protobuf-perf-demo · Forks: tillknuesting/protobuf-go (1eee9b7) &amp; tillknuesting/hyperpb-go (781109b)</text>`+"\n", colMuted)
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
