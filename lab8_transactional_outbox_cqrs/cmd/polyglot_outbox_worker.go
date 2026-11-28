package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type OutboxEvent struct {
	IDEvento string
	Payload  json.RawMessage
	IdemKey  string
	Status   string
}

type CDR struct {
	MSISDN          string `json:"msisdn"`
	BucketFecha     string `json:"bucket_fecha"`
	TimestampEvento string `json:"timestamp_evento"`
	IDCDR           string `json:"id_cdr"`
	TipoEvento      string `json:"tipo_evento"`
	CostoCentavos   int64  `json:"costo_centavos"`
	Moneda          string `json:"moneda"`
	CeldaOrigen     string `json:"celda_origen"`
	TecnologiaRed   string `json:"tecnologia_red"`
}

type Abonado struct {
	ID, MSISDN string
	Saldo      int64
}

type PgSim struct {
	mu       sync.Mutex
	abonados map[string]*Abonado
	outbox   []OutboxEvent
	contador int64
}

type ScyllaSim struct {
	mu      sync.Mutex
	written map[string]bool
	total   int64
}

func newPg() *PgSim {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	abs := make(map[string]*Abonado, 100)
	for i := 1; i <= 100; i++ {
		msisdn := fmt.Sprintf("+58414%07d", i)
		abs[msisdn] = &Abonado{
			ID:     fmt.Sprintf("abon-%05d", i),
			MSISDN: msisdn,
			Saldo:  int64(5000 + rng.Intn(45000)),
		}
	}
	return &PgSim{abonados: abs}
}

// Fase 1 — tx.Begin() -> UPDATE abonados_bcnf -> INSERT transacciones_bss -> INSERT outbox_events(PENDING) -> tx.Commit()
func (pg *PgSim) transaccionACID(msisdn, tipoOp string, monto int64, payload json.RawMessage, idemKey string) error {
	pg.mu.Lock()
	defer pg.mu.Unlock()

	ab, ok := pg.abonados[msisdn]
	if !ok {
		return fmt.Errorf("abonado no existe")
	}
	if tipoOp == "RECARGA" {
		ab.Saldo += monto
	} else {
		if ab.Saldo < monto {
			return fmt.Errorf("saldo insuficiente")
		}
		ab.Saldo -= monto
	}
	time.Sleep(time.Duration(100+rand.Intn(300)) * time.Microsecond)

	id := atomic.AddInt64(&pg.contador, 1)
	pg.outbox = append(pg.outbox, OutboxEvent{
		IDEvento: fmt.Sprintf("evt-%06d", id),
		Payload:  payload,
		IdemKey:  idemKey,
		Status:   "PENDING",
	})
	return nil
}

// Fase 2 — SELECT id_evento, payload_jsonb FROM outbox_events WHERE status='PENDING' ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED
func (pg *PgSim) pollPending(limit int) []OutboxEvent {
	pg.mu.Lock()
	defer pg.mu.Unlock()
	var batch []OutboxEvent
	for i := range pg.outbox {
		if pg.outbox[i].Status == "PENDING" {
			batch = append(batch, pg.outbox[i])
			if len(batch) >= limit {
				break
			}
		}
	}
	return batch
}

func (pg *PgSim) marcar(eventID, status string) {
	pg.mu.Lock()
	defer pg.mu.Unlock()
	for i := range pg.outbox {
		if pg.outbox[i].IDEvento == eventID {
			pg.outbox[i].Status = status
			break
		}
	}
}

func (pg *PgSim) contar() (pend, pub, fail int) {
	pg.mu.Lock()
	defer pg.mu.Unlock()
	for _, e := range pg.outbox {
		switch e.Status {
		case "PENDING":
			pend++
		case "PUBLISHED":
			pub++
		case "FAILED":
			fail++
		}
	}
	return
}

// Fase 3 — INSERT INTO cdr_por_abonado_dia (...) VALUES (...) USING LOCAL_QUORUM (idempotente)
func (sc *ScyllaSim) upsertCDR(idemKey string) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	time.Sleep(time.Duration(50+rand.Intn(200)) * time.Microsecond)
	if rand.Intn(100) < 8 {
		return fmt.Errorf("timeout LOCAL_QUORUM")
	}
	if !sc.written[idemKey] {
		sc.written[idemKey] = true
		sc.total++
	}
	return nil
}

func worker(stop chan struct{}, wg *sync.WaitGroup, pg *PgSim, sc *ScyllaSim) {
	defer wg.Done()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			for _, evt := range pg.pollPending(50) {
				ok := false
				for r := 0; r < 3; r++ {
					if sc.upsertCDR(evt.IdemKey) == nil {
						ok = true
						break
					}
					time.Sleep(time.Duration(50*(r+1)) * time.Millisecond)
				}
				if ok {
					pg.marcar(evt.IDEvento, "PUBLISHED")
				} else {
					pg.marcar(evt.IDEvento, "FAILED")
				}
			}
		}
	}
}

func main() {
	fmt.Println("=== EJERCICIO 4: Transactional Outbox CQRS (PostgreSQL -> ScyllaDB) ===")
	pg := newPg()
	sc := &ScyllaSim{written: make(map[string]bool)}
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	ops := []string{"CARGO_DATOS", "RECARGA", "ROAMING_5G", "RENOVACION_PLAN"}

	// Fase 1: Transacciones ACID locales
	ok, fail := 0, 0
	for i := 0; i < 200; i++ {
		msisdn := fmt.Sprintf("+58414%07d", 1+rng.Intn(100))
		tipo := ops[rng.Intn(4)]
		monto := int64(100 + rng.Intn(3000))
		ahora := time.Now()
		payload, _ := json.Marshal(CDR{
			MSISDN: msisdn, BucketFecha: ahora.Format("2006-01-02"),
			TimestampEvento: ahora.Format(time.RFC3339),
			IDCDR:           fmt.Sprintf("%08x-%04x", rng.Uint32(), rng.Uint32()&0xFFFF),
			TipoEvento:      tipo, CostoCentavos: monto, Moneda: "USD",
			CeldaOrigen:     fmt.Sprintf("CCS-5G-TOWER-%03d", rng.Intn(20)),
			TecnologiaRed:   "5G_SA",
		})
		if pg.transaccionACID(msisdn, tipo, monto, payload, fmt.Sprintf("OUTBOX-%s-%d", msisdn, i)) == nil {
			ok++
		} else {
			fail++
		}
	}
	fmt.Printf("Fase 1 lista — Exitosas: %d | Fallidas: %d\n", ok, fail)

	// Fase 2+3: Worker Pool con SKIP LOCKED hacia ScyllaDB
	stop := make(chan struct{})
	var wg sync.WaitGroup
	t0 := time.Now()
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go worker(stop, &wg, pg, sc)
	}
	for {
		time.Sleep(1 * time.Second)
		p, pu, f := pg.contar()
		fmt.Printf("Publicados: %d | Fallidos: %d | Pendientes: %d\n", pu, f, p)
		if p == 0 {
			break
		}
	}
	close(stop)
	wg.Wait()

	_, pu, fa := pg.contar()
	fmt.Printf("\n--- RESULTADOS (%s) ---\n", time.Since(t0).Round(time.Millisecond))
	fmt.Printf("PUBLISHED (PG): %d | FAILED (PG): %d | CDRs (ScyllaDB): %d\n", pu, fa, sc.total)
	if pu == int(sc.total) {
		fmt.Println("OK: Sin Dual-Write, Idempotente (LOCAL_QUORUM) y sin contencion (SKIP LOCKED)")
	}
}
