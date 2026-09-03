package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"

	"github.com/sakamoto-max/diablod/internals/domain/dto"
)

type Client struct {
	client *http.Client
}

func New() *Client {

	return &Client{
		client: &http.Client{},
	}
}

func (h *Client) GetDataFromLambda() ([]dto.Event, error) {

	ip, err := getIpAddress()
	if err != nil {
		// todo : handle error
		// return nil, fmt.Errorf("failed to get IP address : %w", err)
	}

	data := dto.AliveReq{
		Ip: ip,
	}

	jsonData, _ := json.Marshal(data)

	req, err := http.NewRequest("POST", "http://localhost:3334/alive", bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create a new request : %w", err)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send the request :%w", err)
	}

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("error occured : got %v code instead of 200 : %w", resp.StatusCode, err)
	}

	var response []dto.Event
	json.NewDecoder(resp.Body).Decode(&response)

	return response, err
}

func getIpAddress() (string, error) {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		return "", fmt.Errorf("failed to get IP address : %w", err)
	}
	defer conn.Close()

	localAddr := conn.LocalAddr().(*net.UDPAddr)

	return localAddr.IP.String(), nil
}
