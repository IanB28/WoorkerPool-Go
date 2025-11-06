package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Tarea a procesar
type Job struct {
	ID    int
	Value int
}

// Resultado de una tarea procesada
type Result struct {
	Job       Job
	WorkerID  int
	Output    int
	Timestamp time.Time
}

// worker que ejecuta cada trabajador
func worker(id int, ctx context.Context, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("Worker %d: Context cancelled, shutting down\n", id)
			return
		case job, ok := <-jobs:
			if !ok {
				fmt.Printf("Worker %d: No more jobs, shutting down\n", id)
				return
			}

			fmt.Printf("Worker %d started job %d\n", id, job.ID)

			select {
			case <-ctx.Done():
				fmt.Printf("Worker %d: Job %d cancelled\n", id, job.ID)
				return
			case <-time.After(time.Second):
			}

			output := job.Value * 2

			result := Result{
				Job:       job,
				WorkerID:  id,
				Output:    output,
				Timestamp: time.Now(),
			}

			select {
			case <-ctx.Done():
				return
			case results <- result:
				fmt.Printf("Worker %d finished job %d (result: %d)\n", id, job.ID, output)
			}
		}
	}
}

// processResults muestra los resultados
func processResults(results <-chan Result, numJobs int, done chan<- bool) {
	receivedResults := make([]Result, 0, numJobs)

	for i := 0; i < numJobs; i++ {
		result := <-results
		receivedResults = append(receivedResults, result)
	}

	fmt.Println("\n=== RESULTADOS FINALES ===")
	for _, r := range receivedResults {
		fmt.Printf("Job %d procesado por Worker %d: %d -> %d (timestamp: %s)\n",
			r.Job.ID, r.WorkerID, r.Job.Value, r.Output, r.Timestamp.Format("15:04:05.000"))
	}

	done <- true
}

func main() {
	fmt.Println("=== WORKER POOL IMPLEMENTATION ===\n")

	// Configuración
	const (
		numWorkers = 4
		numJobs    = 20
	)

	// Medir tiempo de ejecución
	startTime := time.Now()

	// Crear contexto con cancelación
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Crear canales
	jobs := make(chan Job, numJobs)
	results := make(chan Result, numJobs)

	// WaitGroup para esperar a que todos los workers terminen
	var wg sync.WaitGroup

	// Lanzar workers
	fmt.Printf("Lanzando %d workers...\n\n", numWorkers)
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, ctx, jobs, results, &wg)
	}

	// Enviar trabajos al canal
	fmt.Printf("Enviando %d trabajos...\n\n", numJobs)
	go func() {
		for i := 1; i <= numJobs; i++ {
			job := Job{
				ID:    i,
				Value: i * 10,
			}
			jobs <- job
		}
		close(jobs) // Cerrar el canal cuando todas las tareas estén enviadas
	}()

	// Canal para sincronizar la recolección de resultados
	done := make(chan bool)

	// Procesar resultados en una goroutine separada
	go processResults(results, numJobs, done)

	// Esperar a que todos los workers terminen
	wg.Wait()

	// Cerrar el canal de resultados después de que todos los workers terminen
	close(results)

	// Esperar a que se procesen todos los resultados
	<-done

	// Medir tiempo total
	duration := time.Since(startTime)

	fmt.Printf("\n=== ESTADÍSTICAS ===\n")
	fmt.Printf("Total de trabajos procesados: %d\n", numJobs)
	fmt.Printf("Número de workers: %d\n", numWorkers)
	fmt.Printf("Tiempo total de ejecución: %s\n", duration)
	fmt.Printf("Tiempo promedio por trabajo: %s\n", duration/numJobs)

	// Calcular el ahorro de tiempo vs ejecución secuencial
	sequentialTime := time.Second * time.Duration(numJobs)
	savings := sequentialTime - duration
	fmt.Printf("Tiempo secuencial estimado: %s\n", sequentialTime)
	fmt.Printf("Ahorro de tiempo: %s (%.2f%% más rápido)\n",
		savings, float64(savings)/float64(sequentialTime)*100)

	fmt.Println("\nAll jobs processed ✓")
}
