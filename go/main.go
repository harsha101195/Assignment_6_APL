package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

type Task struct {
	ID      int
	Payload string
}

func worker(ctx context.Context, id int, tasks <-chan Task, results chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()
	log.Printf("worker %d started", id)
	rand.Seed(time.Now().UnixNano() + int64(id))

	for {
		select {
		case <-ctx.Done():
			log.Printf("worker %d context canceled: %v", id, ctx.Err())
			return
		case t, ok := <-tasks:
			if !ok {
				log.Printf("worker %d: task channel closed, exiting", id)
				return
			}
			if t.ID == -1 {
				log.Printf("worker %d received poison pill, exiting", id)
				return
			}
			time.Sleep(time.Duration(100+rand.Intn(300)) * time.Millisecond)

			runes := []rune(t.Payload)
			for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
				runes[i], runes[j] = runes[j], runes[i]
			}
			result := fmt.Sprintf("Worker %d processed Task#%d payload=%q -> %q", id, t.ID, t.Payload, string(runes))

			select {
			case results <- result:
				log.Printf("worker %d completed Task#%d", id, t.ID)
			case <-ctx.Done():
				log.Printf("worker %d context canceled while sending result: %v", id, ctx.Err())
				return
			}
		}
	}
}

func writer(results <-chan string, done chan<- struct{}) {
	f, err := os.Create("go_output.txt")
	if err != nil {
		log.Printf("writer failed to create file: %v", err)
		close(done)
		return
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Printf("error closing file: %v", err)
		}
	}()

	w := bufio.NewWriter(f)
	for res := range results {
		if _, err := w.WriteString(res + "\n"); err != nil {
			log.Printf("writer error: %v", err)
			break
		}
	}
	if err := w.Flush(); err != nil {
		log.Printf("flush error: %v", err)
	}
	log.Printf("results written to go_output.txt")
	close(done)
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	const numTasks = 30
	const numWorkers = 4

	tasks := make(chan Task, 20)
	results := make(chan string, 20)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go writer(results, done)

	var wg sync.WaitGroup
	wg.Add(numWorkers)
	for i := 1; i <= numWorkers; i++ {
		go worker(ctx, i, tasks, results, &wg)
	}

	for i := 1; i <= numTasks; i++ {
		tasks <- Task{ID: i, Payload: fmt.Sprintf("payload_%d", i)}
	}
	for i := 0; i < numWorkers; i++ {
		tasks <- Task{ID: -1, Payload: "POISON"}
	}
	close(tasks)

	wg.Wait()
	close(results)
	<-done
}
