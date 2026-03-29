/*
================== TUTORIAL MENJALANKAN CODE ==================

1. Install Golang
   Pastikan Go sudah terinstall di sistem Anda. Cek dengan: go version

2. Buat folder project baru dan inisialisasi module Go:
   mkdir mqtt-publisher
   cd mqtt-publisher
   go mod init mqtt-publisher
   Buat file main.go

3. Install package MQTT Paho Go:
   Buka terminal di folder project dan jalankan perintah:
   go get github.com/eclipse/paho.mqtt.golang

4. Jalankan Code
   Buka terminal di folder project dan jalankan perintah:
   go run main.go


Program akan:
- Terhubung ke broker MQTT `broker.emqx.io:1883`.
- Langsung mengirim event `booking_started`.
- Otomatis mengirim event `booking_ended` setelah durasi booking selesai (10 detik pada contoh ini).

================== PENJELASAN CODE ==================

1. Struct `BookingEvent` digunakan untuk mewakili event MQTT:
- `Event` : jenis event (started/ended)
- `BookingID` : ID booking
- `BayID` : ID bay/device
- `StartTime` : waktu mulai (dikirim juga saat ended)
- `EndTime` : waktu berakhir

2. Struct `DeviceStatus` menyimpan status booking:
- `BookingActive` : apakah booking sedang aktif
- `BookingID` : ID booking saat ini
- `StartTime` / `EndTime` : waktu mulai dan berakhir booking

3. Code langsung memulai booking saat dijalankan, tanpa menunggu input user.

4. Booking otomatis berakhir sesuai `EndTime` menggunakan goroutine dan `sync.WaitGroup`.

5. Fungsi `publishEvent` mengirimkan event ke broker MQTT sesuai topic:
- Topic format: `booking/{BayID}/{Event}`

*/

package main

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type BookingEvent struct {
	Event     string `json:"event"`
	BookingID string `json:"booking_id"`
	BayID     string `json:"bay_id"`
	StartTime string `json:"start_time,omitempty"`
	EndTime   string `json:"end_time"`
}

type DeviceStatus struct {
	BookingActive bool
	BookingID     string
	StartTime     time.Time
	EndTime       time.Time
}

func main() {
	broker := "tcp://broker.emqx.io:1883"
	opts := mqtt.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(fmt.Sprintf("go-publisher-%d", time.Now().Unix()))

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		panic(token.Error())
	}
	fmt.Println("✅ Connected to MQTT Broker")

	loc, _ := time.LoadLocation("Asia/Jakarta")
	status := &DeviceStatus{}

	defaultBookingID := "abc-123"

	var wg sync.WaitGroup

	start := time.Now().In(loc)
	end := start.Add(10 * time.Second)

	status.BookingActive = true
	status.BookingID = defaultBookingID
	status.StartTime = start
	status.EndTime = end

	startedEvent := BookingEvent{
		Event:     "booking_started",
		BookingID: defaultBookingID,
		BayID:     "bay-07",
		StartTime: start.Format(time.RFC3339),
		EndTime:   end.Format(time.RFC3339),
	}

	publishEvent(client, startedEvent)

	wg.Add(1)
	go func() {
		defer wg.Done()
		now := time.Now().In(loc)
		if end.After(now) {
			time.Sleep(end.Sub(now))
		}

		if status.BookingActive {
			endedEvent := BookingEvent{
				Event:     "booking_ended",
				BookingID: status.BookingID,
				BayID:     "bay-07",
				StartTime: status.StartTime.Format(time.RFC3339),
				EndTime:   status.EndTime.Format(time.RFC3339),
			}
			publishEvent(client, endedEvent)
			status.BookingActive = false
			fmt.Println("⏹ Booking otomatis ended, status idle")
		}
	}()

	wg.Wait()
	client.Disconnect(250)
	fmt.Println("✅ Publisher selesai")
}

func publishEvent(client mqtt.Client, data BookingEvent) {
	topic := fmt.Sprintf("booking/%s/%s", data.BayID, data.Event)
	payload, _ := json.Marshal(data)

	token := client.Publish(topic, 1, false, payload)
	token.Wait()

	fmt.Printf("📤 Published '%s' ke topic '%s'\n", data.Event, topic)
	fmt.Println("Payload:", string(payload))
	fmt.Println("===============================")
}
