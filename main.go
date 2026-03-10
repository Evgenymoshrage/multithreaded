package main

import (
	"fmt"
	"math/rand" // для имитации HTTP-запроса
	"sync"      // для WaitGroup, чтобы дождаться завершения всех горутин
	"time"      // для измерения длительности обработки
)

type Job struct {
	ID  int    // номер задачи
	URL string // адрес сайта
}

type Result struct {
	Job      Job           // исходная задача
	Status   string        // строка "processed" после обработки
	Duration time.Duration // сколько времени заняла обработка
}

// Шаг 2:  функция-воркер
// jobs — канал задач для чтения, results — канал для отправки результатов, wg — для синхронизации завершения всех воркеров
func worker(jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done() // откладываем завершение

	for job := range jobs {
		start := time.Now() // время начала обработки задачи

		// имитация HTTP-запроса
		delay := time.Duration(rand.Intn(2000)+500) * time.Millisecond
		time.Sleep(delay) // время кончала обработки задачи

		duration := time.Since(start)

		results <- Result{ // oтправляем результат в канал results
			Job:      job,
			Status:   "processed",
			Duration: duration,
		}
	}
}

func main() {

	urls := []string{ // Список URL для обработки
		"https://google.com",
		"https://yandex.ru",
		"https://vk.com",
		"https://github.com",
		"https://golang.org",
		"https://example.com",
		"https://microsoft.com",
		"https://www.tbank.ru",
		"https://sber.ru",
	}

	numWorkers := 5 // Количество одновременно работающих воркеров

	jobs := make(chan Job, len(urls))
	results := make(chan Result, len(urls))

	var wg sync.WaitGroup

	startProgram := time.Now() // время начала работы всей программы

	// запуск воркеров (Fan-out + Worker Pool)
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go worker(jobs, results, &wg)
	}

	// отправляем задания
	for i, url := range urls {
		jobs <- Job{
			ID:  i + 1,
			URL: url,
		}
	}

	close(jobs)

	// сбор результатов (Fan-in: закрываем results после завершения воркеров)
	go func() {
		wg.Wait()
		close(results)
	}()

	var allResults []Result
	var totalDuration time.Duration
	var maxDuration time.Duration
	var minDuration time.Duration

	first := true

	// Вычисление максимального и минимального времени запроса
	for res := range results {
		allResults = append(allResults, res)
		totalDuration += res.Duration

		if first || res.Duration > maxDuration {
			maxDuration = res.Duration
		}
		if first || res.Duration < minDuration {
			minDuration = res.Duration
		}
		first = false

		fmt.Printf("URL: %s | Status: %s | Time: %v\n",
			res.Job.URL,
			res.Status,
			res.Duration)
	}

	totalProgram := time.Since(startProgram) // время кончала работы всей программы

	// Красивая итоговая статистика
	fmt.Println("\n--- Summary ---")
	fmt.Println("Total processed:", len(allResults))
	if len(allResults) > 0 {
		avg := totalDuration / time.Duration(len(allResults))
		fmt.Println("Average duration:", avg)
		fmt.Println("Max duration:", maxDuration)
		fmt.Println("Min duration:", minDuration)
	}
	fmt.Println("Total program time:", totalProgram)
}
