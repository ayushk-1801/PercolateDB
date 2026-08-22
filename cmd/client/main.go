package main

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

const (
	clientIDHeader = "X-Percolate-Client-ID"
	sequenceHeader = "X-Percolate-Sequence"
)

func newClientID() (uint64, error) {
	var clientID uint64
	for clientID == 0 {
		if err := binary.Read(rand.Reader, binary.BigEndian, &clientID); err != nil {
			return 0, err
		}
	}
	return clientID, nil
}

func main() {
	addr := flag.String("addr", "localhost:8080", "Address of any cluster node")
	op := flag.String("op", "GET", "Operation: GET, PUT, DELETE")
	key := flag.String("key", "", "Key")
	val := flag.String("val", "", "Value (for PUT)")
	retries := flag.Int("retries", 5, "Number of retries")
	clientIDFlag := flag.Uint64("client-id", 0, "Stable non-zero client ID; generated when omitted")
	sequence := flag.Uint64("sequence", 1, "Non-zero request sequence number")
	flag.Parse()

	if *key == "" {
		fmt.Println("Key is required")
		os.Exit(1)
	}
	if *sequence == 0 {
		fmt.Println("Sequence must be non-zero")
		os.Exit(1)
	}
	clientID := *clientIDFlag
	if clientID == 0 {
		var err error
		clientID, err = newClientID()
		if err != nil {
			fmt.Printf("Generate client ID: %v\n", err)
			os.Exit(1)
		}
	}

	url := fmt.Sprintf("http://%s/kv/%s", *addr, *key)

	for i := 0; i < *retries; i++ {
		var resp *http.Response
		var err error

		switch *op {
		case "GET":
			resp, err = http.Get(url)
		case "PUT":
			body, _ := json.Marshal(map[string]string{"Value": *val})
			req, requestErr := http.NewRequest(http.MethodPost, url, bytes.NewBuffer(body))
			if requestErr == nil {
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set(clientIDHeader, strconv.FormatUint(clientID, 10))
				req.Header.Set(sequenceHeader, strconv.FormatUint(*sequence, 10))
				resp, err = http.DefaultClient.Do(req)
			} else {
				err = requestErr
			}
		case "DELETE":
			req, requestErr := http.NewRequest(http.MethodDelete, url, nil)
			if requestErr == nil {
				req.Header.Set(clientIDHeader, strconv.FormatUint(clientID, 10))
				req.Header.Set(sequenceHeader, strconv.FormatUint(*sequence, 10))
				resp, err = http.DefaultClient.Do(req)
			} else {
				err = requestErr
			}
		default:
			fmt.Printf("Unknown operation: %s\n", *op)
			os.Exit(1)
		}

		if err != nil {
			fmt.Printf("Attempt %d: Error: %v\n", i+1, err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		if resp.StatusCode == http.StatusTemporaryRedirect {
			newUrl := resp.Header.Get("Location")
			if newUrl != "" {
				fmt.Printf("Attempt %d: Redirecting to %s\n", i+1, newUrl)
				url = newUrl
				resp.Body.Close()
				continue
			}
		}

		if resp.StatusCode >= 500 {
			fmt.Printf("Attempt %d: Server error: %s. Retrying...\n", i+1, resp.Status)
			resp.Body.Close()
			time.Sleep(500 * time.Millisecond)
			continue
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		fmt.Printf("Response: [%s] %s\n", resp.Status, string(body))
		return
	}

	fmt.Println("Failed after multiple retries.")
	os.Exit(1)
}
