package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"time"
)

var (
	ErrMonedaVacia          = errors.New("La moneda no puede estar vacía ni contener solo espacios")
	ErrMonedaIncompatible   = errors.New("Las monedas de ambos montos no coinciden")
	ErrSaldoNegativo        = errors.New("La operación produciría un saldo negativo, lo cual está prohibido")
	ErrMontoCargoNoPositivo = errors.New("El monto de un cargo debe ser estrictamente mayor a cero")
	ErrSuscripcionSinID     = errors.New("El identificador de la suscripción 5G es obligatorio")
	ErrSuscripcionInactiva  = errors.New("No se pueden aplicar cargos a una suscripción 5G que no está activa")
	ErrEventoSinID          = errors.New("Ll identificador del evento de dominio es obligatorio")
)

type Dinero struct {
	MontoCentavos int64
	Moneda        string
}

func NuevoDinero(montoCentavos int64, moneda string) (Dinero, error) {
	monedaNormalizada := strings.ToUpper(strings.TrimSpace(moneda))
	if monedaNormalizada == "" {
		return Dinero{}, ErrMonedaVacia
	}

	if montoCentavos < 0 {
		return Dinero{}, ErrSaldoNegativo
	}

	montoValido := Dinero{
		MontoCentavos: montoCentavos,
		Moneda:        monedaNormalizada,
	}

	return montoValido, nil
}

func (d Dinero) ValidarCompatibilidad(otro Dinero) error {
	monedaActual := strings.ToUpper(strings.TrimSpace(d.Moneda))
	if monedaActual == "" {
		return ErrMonedaVacia
	}

	monedaOtro := strings.ToUpper(strings.TrimSpace(otro.Moneda))
	if monedaOtro == "" {
		return ErrMonedaVacia
	}

	if monedaActual != monedaOtro {
		return fmt.Errorf("%w: se intentó operar %s con %s", ErrMonedaIncompatible, monedaActual, monedaOtro)
	}

	return nil
}

func (d Dinero) Sumar(sumando Dinero) (Dinero, error) {
	if err := d.ValidarCompatibilidad(sumando); err != nil {
		return Dinero{}, err
	}

	if d.MontoCentavos < 0 || sumando.MontoCentavos < 0 {
		return Dinero{}, ErrSaldoNegativo
	}

	monedaNormalizada := strings.ToUpper(strings.TrimSpace(d.Moneda))
	totalCentavos := d.MontoCentavos + sumando.MontoCentavos

	nuevoMonto := Dinero{
		MontoCentavos: totalCentavos,
		Moneda:        monedaNormalizada,
	}

	return nuevoMonto, nil
}

func (d Dinero) Restar(sustraendo Dinero) (Dinero, error) {
	if err := d.ValidarCompatibilidad(sustraendo); err != nil {
		return Dinero{}, err
	}

	if d.MontoCentavos < 0 || sustraendo.MontoCentavos < 0 {
		return Dinero{}, ErrSaldoNegativo
	}

	diferenciaCentavos := d.MontoCentavos - sustraendo.MontoCentavos
	if diferenciaCentavos < 0 {
		return Dinero{}, fmt.Errorf(
			"%w: saldo actual %d %s menos cargo %d %s daría %d %s",
			ErrSaldoNegativo,
			d.MontoCentavos,
			strings.ToUpper(strings.TrimSpace(d.Moneda)),
			sustraendo.MontoCentavos,
			strings.ToUpper(strings.TrimSpace(sustraendo.Moneda)),
			diferenciaCentavos,
			strings.ToUpper(strings.TrimSpace(d.Moneda)),
		)
	}

	monedaNormalizada := strings.ToUpper(strings.TrimSpace(d.Moneda))
	saldoResultante := Dinero{
		MontoCentavos: diferenciaCentavos,
		Moneda:        monedaNormalizada,
	}

	return saldoResultante, nil
}

func (d Dinero) EsCero() bool {
	return d.MontoCentavos == 0
}

func (d Dinero) EsPositivo() bool {
	return d.MontoCentavos > 0
}

func (d Dinero) IgualA(otro Dinero) bool {
	monedaActual := strings.TrimSpace(d.Moneda)
	monedaOtro := strings.TrimSpace(otro.Moneda)

	mismaMoneda := strings.EqualFold(monedaActual, monedaOtro)
	mismoMonto := d.MontoCentavos == otro.MontoCentavos

	return mismaMoneda && mismoMonto
}
func (d Dinero) String() string {
	monedaNormalizada := strings.ToUpper(strings.TrimSpace(d.Moneda))
	enteros := d.MontoCentavos / 100
	centavos := d.MontoCentavos % 100
	if centavos < 0 {
		centavos = -centavos
	}
	return fmt.Sprintf("%d.%02d %s (%d centavos)", enteros, centavos, monedaNormalizada, d.MontoCentavos)
}

// Circuit Breaker (closed,open, half-open)

type BreakerState int

const (
	StateClosed BreakerState = iota
	StateOpen
	StateHalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF-OPEN"
	default:
		return "UNKNOWN"
	}
}

var ErrCircuitOpen = errors.New("circuit breaker is OPEN")

type CircuitBreaker struct {
	mu               sync.Mutex
	state            BreakerState
	failureThreshold int
	successThreshold int
	openTimeout      time.Duration

	failures        int
	halfOpenSuccess int
	openedAt        time.Time
	nowFunc         func() time.Time
}

func NewCircuitBreaker(failureThreshold, successThreshold int, openTimeout time.Duration) *CircuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	if successThreshold <= 0 {
		successThreshold = 1
	}
	return &CircuitBreaker{
		state:            StateClosed,
		failureThreshold: failureThreshold,
		successThreshold: successThreshold,
		openTimeout:      openTimeout,
		nowFunc:          time.Now,
	}
}

func (cb *CircuitBreaker) State() BreakerState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.evaluateTimeoutLocked()
	return cb.state
}

func (cb *CircuitBreaker) evaluateTimeoutLocked() {
	if cb.state == StateOpen && cb.nowFunc().Sub(cb.openedAt) >= cb.openTimeout {
		cb.state = StateHalfOpen
		cb.halfOpenSuccess = 0
	}
}

// Execute envuelve la llamada a una operación protegida por el circuito.
func (cb *CircuitBreaker) Execute(ctx context.Context, op func(context.Context) error) error {
	cb.mu.Lock()
	cb.evaluateTimeoutLocked()
	currentState := cb.state
	if currentState == StateOpen {
		cb.mu.Unlock()
		return ErrCircuitOpen
	}
	cb.mu.Unlock()

	err := op(ctx)

	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.evaluateTimeoutLocked()

	if err != nil {
		cb.onFailureLocked()
		return err
	}

	cb.onSuccessLocked()
	return nil
}

func (cb *CircuitBreaker) onFailureLocked() {
	switch cb.state {
	case StateClosed:
		cb.failures++
		if cb.failures >= cb.failureThreshold {
			cb.state = StateOpen
			cb.openedAt = cb.nowFunc()
			cb.failures = 0
		}
	case StateHalfOpen:
		// Un fallo en HALF-OPEN reabre inmediatamente el circuito.
		cb.state = StateOpen
		cb.openedAt = cb.nowFunc()
		cb.halfOpenSuccess = 0
	}
}

func (cb *CircuitBreaker) onSuccessLocked() {
	switch cb.state {
	case StateClosed:
		cb.failures = 0
	case StateHalfOpen:
		cb.halfOpenSuccess++
		if cb.halfOpenSuccess >= cb.successThreshold {
			cb.state = StateClosed
			cb.failures = 0
			cb.halfOpenSuccess = 0
		}
	}
}

// ============================================================================
// 2. EXPONENTIAL BACKOFF + FULL JITTER
// T = Uniform(0, min(T_max, T_base * 2^k))
// ============================================================================

type BackoffConfig struct {
	Base time.Duration
	Max  time.Duration
	rng  *rand.Rand
	mu   sync.Mutex
}

func NewBackoffConfig(base, max time.Duration) *BackoffConfig {
	src := rand.NewSource(time.Now().UnixNano())
	return &BackoffConfig{
		Base: base,
		Max:  max,
		rng:  rand.New(src),
	}
}

// BackoffFullJitter calcula T ~ Uniform(0, min(T_max, T_base * 2^k)) para attempt >= 0.
func (b *BackoffConfig) BackoffFullJitter(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}

	// Evita desbordamiento en 2^k acotando el exponente.
	exp := float64(attempt)
	if attempt > 62 {
		exp = 62
	}

	expDuration := float64(b.Base) * math.Pow(2, exp)
	maxFloat := float64(b.Max)

	capDuration := expDuration
	if expDuration <= 0 || expDuration > maxFloat {
		capDuration = maxFloat
	}

	if capDuration <= 0 {
		return 0
	}

	b.mu.Lock()
	jittered := b.rng.Float64() * capDuration
	b.mu.Unlock()

	return time.Duration(jittered)
}

// ============================================================================
// 3. ORQUESTADOR SAGA (T1 -> T2 -> T3) CON COMPENSACIÓN E IDEMPOTENCIA
// ============================================================================

type SagaStep struct {
	Name       string
	Action     func(ctx context.Context, idempotencyKey string) error
	Compensate func(ctx context.Context, idempotencyKey string) error
}

type SagaOrchestrator struct {
	steps       []SagaStep
	breaker     *CircuitBreaker
	backoff     *BackoffConfig
	maxRetries  int
	idemMu      sync.Mutex
	executedIds map[string]bool
}

func NewSagaOrchestrator(
	steps []SagaStep,
	breaker *CircuitBreaker,
	backoff *BackoffConfig,
	maxRetries int,
) *SagaOrchestrator {
	if maxRetries < 0 {
		maxRetries = 0
	}
	return &SagaOrchestrator{
		steps:       steps,
		breaker:     breaker,
		backoff:     backoff,
		maxRetries:  maxRetries,
		executedIds: make(map[string]bool),
	}
}

// markIfNotExecuted devuelve true si la clave aún no se ha aplicado (garantía idempotente).
func (s *SagaOrchestrator) markIfNotExecuted(key string) bool {
	s.idemMu.Lock()
	defer s.idemMu.Unlock()
	if s.executedIds[key] {
		return false
	}
	s.executedIds[key] = true
	return true
}

func (s *SagaOrchestrator) executeWithRetryAndBreaker(
	ctx context.Context,
	stepName string,
	idemKey string,
	fn func(context.Context, string) error,
) error {
	var lastErr error
	for attempt := 0; attempt <= s.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := s.breaker.Execute(ctx, func(c context.Context) error {
			return fn(c, idemKey)
		})
		if err == nil {
			return nil
		}
		lastErr = err

		// Si el circuito está abierto y no quedan reintentos, aborta de inmediato.
		if attempt == s.maxRetries {
			break
		}

		delay := s.backoff.BackoffFullJitter(attempt)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("paso %s falló tras %d reintentos (%s): %w", stepName, s.maxRetries, idemKey, lastErr)
}

// Execute corre T1 -> T2 -> T3. Si un paso falla, compensa en orden inverso (C2 -> C1).
func (s *SagaOrchestrator) Execute(ctx context.Context, sagaID string) error {
	completedIndices := make([]int, 0, len(s.steps))

	for i, step := range s.steps {
		actionKey := fmt.Sprintf("%s:action:%s", sagaID, step.Name)

		err := s.executeWithRetryAndBreaker(ctx, step.Name, actionKey, func(c context.Context, key string) error {
			if !s.markIfNotExecuted(key) {
				return nil // Ya ejecutado con esta llave de idempotencia
			}
			return step.Action(c, key)
		})

		if err != nil {
			compErr := s.compensate(ctx, sagaID, completedIndices)
			if compErr != nil {
				return fmt.Errorf("%w | error en compensación: %v", err, compErr)
			}
			return err
		}

		completedIndices = append(completedIndices, i)
	}

	return nil
}

func (s *SagaOrchestrator) compensate(ctx context.Context, sagaID string, completedIndices []int) error {
	var errs []error
	for idx := len(completedIndices) - 1; idx >= 0; idx-- {
		step := s.steps[completedIndices[idx]]
		if step.Compensate == nil {
			continue
		}
		compKey := fmt.Sprintf("%s:compensate:%s", sagaID, step.Name)
		if !s.markIfNotExecuted(compKey) {
			continue // Compensación ya aplicada para esta llave
		}
		if err := step.Compensate(ctx, compKey); err != nil {
			errs = append(errs, fmt.Errorf("compensación %s (%s): %w", step.Name, compKey, err))
		}
	}
	return errors.Join(errs...)
}

// ============================================================================
// EJEMPLO DE SIMULACIÓN (FALLO EN T2 O T3)
// ============================================================================

func main() {
	ctx := context.Background()
	breaker := NewCircuitBreaker(2, 1, 200*time.Millisecond)
	backoff := NewBackoffConfig(10*time.Millisecond, 100*time.Millisecond)

	steps := []SagaStep{
		{
			Name: "T1_Debitar_Billetera",
			Action: func(_ context.Context, idemKey string) error {
				fmt.Printf("[T1] Debitando billetera | key=%s\n", idemKey)
				return nil
			},
			Compensate: func(_ context.Context, idemKey string) error {
				fmt.Printf("[C1] Reversando débito de billetera | key=%s\n", idemKey)
				return nil
			},
		},
		{
			Name: "T2_Aprovisionar_QoS_5G",
			Action: func(_ context.Context, idemKey string) error {
				fmt.Printf("[T2] Aprovisionando slice/QoS 5G | key=%s\n", idemKey)
				return errors.New("timeout en controlador RAN/UPF 5G")
			},
			Compensate: func(_ context.Context, idemKey string) error {
				fmt.Printf("[C2] Liberando perfil QoS 5G | key=%s\n", idemKey)
				return nil
			},
		},
		{
			Name: "T3_Emitir_Factura",
			Action: func(_ context.Context, idemKey string) error {
				fmt.Printf("[T3] Emitiendo factura BSS | key=%s\n", idemKey)
				return nil
			},
			Compensate: func(_ context.Context, idemKey string) error {
				fmt.Printf("[C3] Anulando factura BSS | key=%s\n", idemKey)
				return nil
			},
		},
	}

	orchestrator := NewSagaOrchestrator(steps, breaker, backoff, 1)

	fmt.Println("--- Ejecutando Saga con fallo simulado en T2 ---")
	if err := orchestrator.Execute(ctx, "SAGA-2026-001"); err != nil {
		fmt.Printf("Resultado final: %v\n", err)
	}
	fmt.Printf("Estado actual del Circuit Breaker: %s\n", breaker.State())
}
