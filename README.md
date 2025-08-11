# Data Processing System (Java & Go)

This repository contains two implementations of a simple **Data Processing System** where multiple worker threads/goroutines consume tasks from a shared queue and write results to a shared output.

## Structure
- `java/Main.java` — Java implementation using `ExecutorService` and a custom synchronized `TaskQueue` with `ReentrantLock` and `Condition`.
- `go/main.go` — Go implementation using goroutines and a channel as a concurrency-safe queue.

## Build & Run

### Java
```bash
cd java
javac Main.java
java Main
# Output file: results_java.txt
```

### Go
```bash
cd go
go run main.go
# Output file: results_go.txt
```

## Notes
- Both programs simulate work with a small sleep to model computational delay.
- Both handle errors (Java via `try/catch` and checked exceptions; Go via error values and `defer` for cleanup).
- Logs indicate worker lifecycle events and errors.

## Sample GitHub Link
Replace with your actual repo once you upload these files:
https://github.com/your-username/dps-java-go
