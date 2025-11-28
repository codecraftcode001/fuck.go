package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type Result struct {
	Success     bool
	StatusCode  int
	Duration    time.Duration
	Error       error
	BodyPreview string
}

type Metrics struct {
	TotalRequests   int64
	SuccessCount    int64
	ErrorCount      int64
	TotalDuration   time.Duration
	FastestRequest  time.Duration
	SlowestRequest  time.Duration
}

func main() {
	// Konfigurimi
	url := "https://httpbin.org/get" // Ndrysho këtë URL sipas nevojës
	totalRequests := 1000
	concurrencyLimit := 100 // Kërkesa njëkohësisht
	timeout := 5 * time.Second

	fmt.Printf("Duke dërguar %d kërkesa në: %s\n", totalRequests, url)
	fmt.Printf("Konkurrenca: %d, Timeout: %v\n\n", concurrencyLimit, timeout)

	// Ekzekutimi
	startTime := time.Now()
	results := executeRequests(url, totalRequests, concurrencyLimit, timeout)
	totalTime := time.Since(startTime)

	// Procesimi i rezultateve
	metrics := calculateMetrics(results)

	// Printimi i rezultateve
	printResults(metrics, totalTime, results)
}

func executeRequests(url string, totalRequests, concurrencyLimit int, timeout time.Duration) []Result {
	results := make([]Result, totalRequests)
	semaphore := make(chan struct{}, concurrencyLimit)
	var wg sync.WaitGroup
	var mu sync.Mutex

	// Krijimi i HTTP client të optimizuar
	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			MaxIdleConns:          concurrencyLimit * 2,
			MaxIdleConnsPerHost:   concurrencyLimit * 2,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   3 * time.Second,
			ResponseHeaderTimeout: 3 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			DisableKeepAlives:     false, // Keep-alive është i rëndësishëm për shpejtësi
		},
	}

	for i := 0; i < totalRequests; i++ {
		wg.Add(1)
		semaphore <- struct{}{} // Kufizimi i konkurrencës

		go func(index int) {
			defer wg.Done()
			defer func() { <-semaphore }()

			start := time.Now()
			result := makeRequest(client, url)
			duration := time.Since(start)

			mu.Lock()
			results[index] = Result{
				Success:     result.Error == nil && result.StatusCode == 200,
				StatusCode:  result.StatusCode,
				Duration:    duration,
				Error:       result.Error,
				BodyPreview: result.BodyPreview,
			}
			mu.Unlock()
		}(i)
	}

	wg.Wait()
	return results
}

func makeRequest(client *http.Client, url string) Result {
	// Krijo kërkesën
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return Result{Error: err, StatusCode: 0}
	}

	// Headers për optimizim
	req.Header.Set("User-Agent", "Go-UltraFast-Client/1.0")
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Connection", "keep-alive")

	// Ekzekuto kërkesën
	resp, err := client.Do(req)
	if err != nil {
		return Result{Error: err, StatusCode: 0}
	}
	defer resp.Body.Close()

	// Lexo trupin e përgjigjes (vetëm pjesën e parë për preview)
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 100))
	bodyPreview := ""
	if err == nil {
		bodyPreview = string(bodyBytes)
	}

	return Result{
		StatusCode:  resp.StatusCode,
		BodyPreview: bodyPreview,
		Error:       nil,
	}
}

func calculateMetrics(results []Result) Metrics {
	var metrics Metrics
	metrics.TotalRequests = int64(len(results))
	metrics.FastestRequest = time.Hour
	metrics.SlowestRequest = 0

	for _, result := range results {
		metrics.TotalDuration += result.Duration

		if result.Success {
			atomic.AddInt64(&metrics.SuccessCount, 1)
		} else {
			atomic.AddInt64(&metrics.ErrorCount, 1)
		}

		if result.Duration < metrics.FastestRequest {
			metrics.FastestRequest = result.Duration
		}
		if result.Duration > metrics.SlowestRequest {
			metrics.SlowestRequest = result.Duration
		}
	}

	return metrics
}

func printResults(metrics Metrics, totalTime time.Duration, results []Result) {
	fmt.Printf("═══════════════════════════════════════════════════════════════\n")
	fmt.Printf("🥇 REZULTATET E PERFORMANCËS\n")
	fmt.Printf("═══════════════════════════════════════════════════════════════\n")
	fmt.Printf("Koha totale:                 %v\n", totalTime)
	fmt.Printf("Numri i kërkesave:           %d\n", metrics.TotalRequests)
	fmt.Printf("Kërkesa të suksesshme:       %d (%.1f%%)\n", 
		metrics.SuccessCount, 
		float64(metrics.SuccessCount)/float64(metrics.TotalRequests)*100)
	fmt.Printf("Kërkesa me gabim:           %d (%.1f%%)\n", 
		metrics.ErrorCount, 
		float64(metrics.ErrorCount)/float64(metrics.TotalRequests)*100)
	
	if metrics.SuccessCount > 0 {
		averageTime := metrics.TotalDuration / time.Duration(metrics.SuccessCount)
		fmt.Printf("Koha mesatare:              %v\n", averageTime)
		fmt.Printf("Kërkesa më e shpejtë:        %v\n", metrics.FastestRequest)
		fmt.Printf("Kërkesa më e ngadaltë:       %v\n", metrics.SlowestRequest)
		fmt.Printf("Kërkesa për sekondë:        %.1f\n", 
			float64(metrics.SuccessCount)/totalTime.Seconds())
	}

	fmt.Printf("\n═══════════════════════════════════════════════════════════════\n")
	fmt.Printf("📊 DETAJET E PARË 5 KËRKESAVE\n")
	fmt.Printf("═══════════════════════════════════════════════════════════════\n")

	// Shfaq detajet e 5 kërkesave të para
	for i := 0; i < len(results) && i < 5; i++ {
		result := results[i]
		status := "✅ SUKSES"
		if !result.Success {
			status = "❌ GABIM"
		}
		fmt.Printf("Kërkesa %d: %s | Status: %d | Koha: %v\n", 
			i+1, status, result.StatusCode, result.Duration)
		
		if result.Error != nil {
			fmt.Printf("   Gabim: %v\n", result.Error)
		}
	}

	// Shfaq disa statistika të avancuara
	fmt.Printf("\n═══════════════════════════════════════════════════════════════\n")
	fmt.Printf("📈 STATISTIKA TË AVANCUARA\n")
	fmt.Printf("═══════════════════════════════════════════════════════════════\n")
	
	if metrics.SuccessCount > 0 {
		// Llogarit kohën mesatare në milisekonda
		avgMs := float64(metrics.TotalDuration.Milliseconds()) / float64(metrics.SuccessCount)
		fastestMs := metrics.FastestRequest.Milliseconds()
		slowestMs := metrics.SlowestRequest.Milliseconds()
		
		fmt.Printf("Koha mesatare:              %.2f ms\n", avgMs)
		fmt.Printf("Kërkesa më e shpejtë:        %d ms\n", fastestMs)
		fmt.Printf("Kërkesa më e ngadaltë:       %d ms\n", slowestMs)
		
		// Shpërndarja e kohëve
		var under10ms, under50ms, under100ms, over100ms int64
		for _, result := range results {
			if result.Success {
				ms := result.Duration.Milliseconds()
				switch {
				case ms <= 10:
					under10ms++
				case ms <= 50:
					under50ms++
				case ms <= 100:
					under100ms++
				default:
					over100ms++
				}
			}
		}
		
		fmt.Printf("\n📊 Shpërndarja e kohëve:\n")
		fmt.Printf("   ≤ 10ms:    %d (%.1f%%)\n", under10ms, float64(under10ms)/float64(metrics.SuccessCount)*100)
		fmt.Printf("   ≤ 50ms:    %d (%.1f%%)\n", under50ms, float64(under50ms)/float64(metrics.SuccessCount)*100)
		fmt.Printf("   ≤ 100ms:   %d (%.1f%%)\n", under100ms, float64(under100ms)/float64(metrics.SuccessCount)*100)
		fmt.Printf("   > 100ms:   %d (%.1f%%)\n", over100ms, float64(over100ms)/float64(metrics.SuccessCount)*100)
	}

	fmt.Printf("\n🎯 PERFORMANCA: %.0f kërkesa/sekondë\n", 
		float64(metrics.SuccessCount)/totalTime.Seconds())
}

// Funksion ndihmës për timeout context
func makeRequestWithContext(client *http.Client, url string, timeout time.Duration) Result {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return Result{Error: err, StatusCode: 0}
	}

	req.Header.Set("User-Agent", "Go-UltraFast-Client/1.0")
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Connection", "keep-alive")

	resp, err := client.Do(req)
	if err != nil {
		return Result{Error: err, StatusCode: 0}
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 100))
	bodyPreview := ""
	if err == nil {
		bodyPreview = string(bodyBytes)
	}

	return Result{
		StatusCode:  resp.StatusCode,
		BodyPreview: bodyPreview,
		Error:       nil,
	}
}