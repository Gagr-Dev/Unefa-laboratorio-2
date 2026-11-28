package main

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// CDR representa un registro Call Detail Record (espejo de cdr_por_abonado_dia).
type CDR struct {
	MSISDN           string
	BucketFecha      string
	TimestampEvento  time.Time
	IDCDR            string
	TipoEvento       string
	DuracionSegundos int
	BytesConsumidos  int64
	CostoCentavos    int64
	Moneda           string
	CeldaOrigen      string
	CeldaDestino     string
	TecnologiaRed    string
	IMSI             string
	PlanCodigo       string
}

const (
	numWorkers      = 16     // W = 16 Goroutines concurrentes
	totalOperations = 50_000
	opsPerWorker    = totalOperations / numWorkers
	numAbonados     = 100
	numCeldas       = 20
)

var (
	tiposEvento    = []string{"VOZ_ENTRANTE", "VOZ_SALIENTE", "DATOS_4G", "DATOS_5G", "SMS", "ROAMING"}
	tecnologiasRed = []string{"4G_LTE", "5G_NSA", "5G_SA"}
	planesActivos  = []string{"PLAN_5G_BASICO", "PLAN_5G_PREMIUM", "PLAN_5G_ULTRA", "PLAN_4G_STANDARD"}
	monedas        = []string{"USD", "VES"}
)

func generarMSISDN(idAbonado int) string {
	return fmt.Sprintf("+5841412%05d", idAbonado)
}

func generarCeldaID(idCelda int) string {
	return fmt.Sprintf("CCS-5G-TOWER-%03d", idCelda)
}

// generarCDR crea un CDR aleatorio agrupado por (msisdn, bucket_fecha).
func generarCDR(rng *rand.Rand) CDR {
	idAbonado := rng.Intn(numAbonados)
	msisdn := generarMSISDN(idAbonado)

	ahora := time.Now()
	offsetSegundos := rng.Intn(86400)
	timestampEvento := ahora.Add(-time.Duration(offsetSegundos) * time.Second)
	bucketFecha := timestampEvento.Format("2006-01-02")

	idCDR := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		rng.Uint32(), rng.Uint32()&0xFFFF, rng.Uint32()&0xFFFF,
		rng.Uint32()&0xFFFF, rng.Int63()&0xFFFFFFFFFFFF)

	tipoEvento := tiposEvento[rng.Intn(len(tiposEvento))]

	var duracion int
	var bytes int64
	switch tipoEvento {
	case "VOZ_ENTRANTE", "VOZ_SALIENTE":
		duracion = rng.Intn(3600)
		bytes = 0
	case "DATOS_4G", "DATOS_5G":
		duracion = rng.Intn(1800)
		bytes = int64(rng.Intn(500_000_000))
	case "SMS":
		duracion = 0
		bytes = int64(rng.Intn(1024))
	case "ROAMING":
		duracion = rng.Intn(600)
		bytes = int64(rng.Intn(10_000_000))
	}

	return CDR{
		MSISDN:           msisdn,
		BucketFecha:      bucketFecha,
		TimestampEvento:  timestampEvento,
		IDCDR:            idCDR,
		TipoEvento:       tipoEvento,
		DuracionSegundos: duracion,
		BytesConsumidos:  bytes,
		CostoCentavos:    int64(rng.Intn(50000)),
		Moneda:           monedas[rng.Intn(len(monedas))],
		CeldaOrigen:      generarCeldaID(rng.Intn(numCeldas)),
		CeldaDestino:     generarCeldaID(rng.Intn(numCeldas)),
		TecnologiaRed:    tecnologiasRed[rng.Intn(len(tecnologiasRed))],
		IMSI:             fmt.Sprintf("73401%010d", idAbonado),
		PlanCodigo:       planesActivos[rng.Intn(len(planesActivos))],
	}
}

// simulateInsertCDR simula la escritura CQL con latencia realista (50µs–2ms).
// En producción se reemplaza por session.Query(...).Consistency(gocql.LocalQuorum).Exec()
func simulateInsertCDR(rng *rand.Rand, cdr CDR) time.Duration {
	start := time.Now()

	baseLatencyUs := 50 + rng.Intn(200)
	jitterUs := rng.Intn(100)
	if rng.Intn(100) < 5 { // 5% spike de red
		baseLatencyUs += 500 + rng.Intn(1500)
	}

	time.Sleep(time.Duration(baseLatencyUs+jitterUs) * time.Microsecond)
	return time.Since(start)
}

// benchmarkWorker ejecuta opsPerWorker inserciones y reporta latencias.
func benchmarkWorker(
	workerID int,
	numOps int,
	latencies chan<- time.Duration,
	opsCounter *int64,
	wg *sync.WaitGroup,
) {
	defer wg.Done()
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

	for i := 0; i < numOps; i++ {
		cdr := generarCDR(rng)
		latency := simulateInsertCDR(rng, cdr)
		latencies <- latency
		atomic.AddInt64(opsCounter, 1)
	}
}

// percentile calcula el percentil p (0–100) con interpolación lineal.
func percentile(sortedLatencies []time.Duration, p float64) time.Duration {
	if len(sortedLatencies) == 0 {
		return 0
	}
	rank := (p / 100.0) * float64(len(sortedLatencies)-1)
	lower := int(rank)
	upper := lower + 1
	if upper >= len(sortedLatencies) {
		return sortedLatencies[len(sortedLatencies)-1]
	}
	fraction := rank - float64(lower)
	return time.Duration(float64(sortedLatencies[lower]) + fraction*(float64(sortedLatencies[upper])-float64(sortedLatencies[lower])))
}

func main() {
	fmt.Println("╔══════════════════════════════════════════════════════════════════╗")
	fmt.Println("║   BENCHMARK CONCURRENTE ScyllaDB — CDR Telco 5G               ║")
	fmt.Println("║   Ejercicio 3: Ingesta masiva con Time-Bucketing              ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════════╝")
	fmt.Println()
	fmt.Printf("  Configuración del benchmark:\n")
	fmt.Printf("    ► Workers (Goroutines):      %d\n", numWorkers)
	fmt.Printf("    ► Total de operaciones:      %d\n", totalOperations)
	fmt.Printf("    ► Operaciones por worker:    %d\n", opsPerWorker)
	fmt.Printf("    ► Abonados simulados:        %d\n", numAbonados)
	fmt.Printf("    ► Celdas 5G simuladas:       %d\n", numCeldas)
	fmt.Println()

	latencies := make(chan time.Duration, totalOperations)
	var opsCompleted int64
	var wg sync.WaitGroup

	fmt.Println("  ⏳ Iniciando benchmark...")
	fmt.Println()

	startTime := time.Now()

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go benchmarkWorker(w, opsPerWorker, latencies, &opsCompleted, &wg)
	}

	// Goroutine de monitoreo de progreso
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				completed := atomic.LoadInt64(&opsCompleted)
				elapsed := time.Since(startTime).Seconds()
				progress := float64(completed) / float64(totalOperations) * 100
				fmt.Printf("    📊 Progreso: %d/%d (%.1f%%) | Throughput actual: %.0f ops/s\n",
					completed, totalOperations, progress, float64(completed)/elapsed)
			}
		}
	}()

	wg.Wait()
	close(done)
	close(latencies)
	totalDuration := time.Since(startTime)

	// Recolectar y ordenar latencias
	allLatencies := make([]time.Duration, 0, totalOperations)
	for lat := range latencies {
		allLatencies = append(allLatencies, lat)
	}
	sort.Slice(allLatencies, func(i, j int) bool { return allLatencies[i] < allLatencies[j] })

	// Estadísticas
	throughput := float64(len(allLatencies)) / totalDuration.Seconds()
	p50 := percentile(allLatencies, 50)
	p95 := percentile(allLatencies, 95)
	p99 := percentile(allLatencies, 99)
	minLat := allLatencies[0]
	maxLat := allLatencies[len(allLatencies)-1]

	var totalLat time.Duration
	for _, l := range allLatencies {
		totalLat += l
	}
	avgLat := totalLat / time.Duration(len(allLatencies))

	// Reporte
	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════════╗")
	fmt.Println("║                    RESULTADOS DEL BENCHMARK                    ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════════╣")
	fmt.Printf("║  Duración total:          %-37s ║\n", totalDuration.Round(time.Millisecond))
	fmt.Printf("║  Operaciones completadas: %-37d ║\n", len(allLatencies))
	fmt.Printf("║  Throughput:              %-37s ║\n", fmt.Sprintf("%.2f ops/s", throughput))
	fmt.Println("╠══════════════════════════════════════════════════════════════════╣")
	fmt.Println("║                   DISTRIBUCIÓN DE LATENCIAS                    ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════════╣")
	fmt.Printf("║  Mínima:                  %-37s ║\n", formatLatency(minLat))
	fmt.Printf("║  Media:                   %-37s ║\n", formatLatency(avgLat))
	fmt.Printf("║  P50 (Mediana):           %-37s ║\n", formatLatency(p50))
	fmt.Printf("║  P95:                     %-37s ║\n", formatLatency(p95))
	fmt.Printf("║  P99:                     %-37s ║\n", formatLatency(p99))
	fmt.Printf("║  Máxima:                  %-37s ║\n", formatLatency(maxLat))
	fmt.Println("╠══════════════════════════════════════════════════════════════════╣")
	fmt.Println("║                   HISTOGRAMA DE LATENCIAS                      ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════════╣")
	printHistogram(allLatencies)
	fmt.Println("╠══════════════════════════════════════════════════════════════════╣")
	fmt.Println("║  Tabla CQL destino: unefa_telco_5g.cdr_por_abonado_dia         ║")
	fmt.Println("║  Partition Key:     (msisdn, bucket_fecha)                     ║")
	fmt.Println("║  Consistencia:      LOCAL_QUORUM (R+W > N → 2+2 > 3 ✓)        ║")
	fmt.Println("║  Compactación:      TimeWindowCompactionStrategy (TWCS)        ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════════╝")
}

func formatLatency(d time.Duration) string {
	us := d.Microseconds()
	if us < 1000 {
		return fmt.Sprintf("%d µs", us)
	}
	ms := float64(us) / 1000.0
	if ms < 1000 {
		return fmt.Sprintf("%.2f ms", ms)
	}
	return fmt.Sprintf("%.2f s", ms/1000.0)
}

func printHistogram(latencies []time.Duration) {
	type bucket struct {
		label string
		maxUs int64
		count int
	}
	buckets := []bucket{
		{"    0 -  100 µs", 100, 0},
		{"  100 -  200 µs", 200, 0},
		{"  200 -  500 µs", 500, 0},
		{"  500 µs - 1 ms", 1000, 0},
		{"    1 -   2 ms ", 2000, 0},
		{"    2 -   5 ms ", 5000, 0},
		{"    5+  ms     ", 1 << 62, 0},
	}

	for _, l := range latencies {
		us := l.Microseconds()
		for i := range buckets {
			if us < buckets[i].maxUs {
				buckets[i].count++
				break
			}
		}
	}

	maxCount := 0
	for _, b := range buckets {
		if b.count > maxCount {
			maxCount = b.count
		}
	}

	barMaxLen := 30
	for _, b := range buckets {
		barLen := 0
		if maxCount > 0 {
			barLen = b.count * barMaxLen / maxCount
		}
		bar := ""
		for j := 0; j < barLen; j++ {
			bar += "█"
		}
		pct := float64(b.count) / float64(len(latencies)) * 100
		fmt.Printf("║  %s │ %-30s %5.1f%% ║\n", b.label, bar, pct)
	}
}
