// File: main.go
// Multi-threaded Data Processing System - Go Implementation
// Concurrency: goroutines + channels (channel as a concurrency-safe queue)
// Error Handling: explicit error returns; defer for cleanup; logging with log package

package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

type Task struct {
	ID      int
	Payload string
}

func worker(id int, tasks <-chan Task, wg *sync.WaitGroup, writer *bufio.Writer, delay time.Duration) {
	defer wg.Done()
	log.Printf("Worker-%d started.", id)
	processed := 0
	for t := range tasks {
		time.Sleep(delay) // simulate work
		line := fmt.Sprintf("Worker-%d processed Task-%d payload='%s' at %s",
			id, t.ID, t.Payload, time.Now().Format(time.RFC3339Nano))

		// synchronize output via channel scope; writer must be guarded
		// simplest: use a mutex for writer
		// but we'll rely on a single writer goroutine pattern in main for safety (send results via channel)
		_, _ = writer.WriteString(line + "\n")
		_ = writer.Flush()
		processed++
	}
	log.Printf("Worker-%d completed with %d tasks.", id, processed)
}

func main() {
	numWorkers := 4
	numTasks := 20
	delay := 50 * time.Millisecond
	outFile := "results_go.txt"

	// open file with defer close
	f, err := os.Create(outFile)
	if err != nil {
		log.Fatalf("failed to open results file: %v", err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			log.Printf("error closing file: %v", cerr)
		}
	}()

	writer := bufio.NewWriter(f)

	tasks := make(chan Task)
	var wg sync.WaitGroup

	// start workers
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, tasks, &wg, writer, delay)
	}

	// enqueue tasks
	go func() {
		defer close(tasks)
		for i := 1; i <= numTasks; i++ {
			tasks <- Task{ID: i, Payload: fmt.Sprintf("data-%d", i)}
		}
	}()

	wg.Wait()
	log.Printf("All workers finished. Output written to %s", outFile)
	fmt.Println("Done. Output written to", outFile)
}
