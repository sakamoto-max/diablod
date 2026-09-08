package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"

	"github.com/sakamoto-max/diablod/internals/config"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
)

var (
	ErrSuiteNotFound = errors.New("suite not found")
)

type Client struct {
	client *http.Client
	host   string
	port   string
}

func New(config *config.Config) *Client {

	return &Client{
		client: &http.Client{},
		host:   config.LambdaConfig.Host,
		port:   config.LambdaConfig.Port,
	}
}

func (h *Client) GetUpdates() ([]dto.Event, error) {

	ip, err := getIpAddress()
	if err != nil {
		return nil, fmt.Errorf("failed to get IP address : %w", err)
	}

	data := dto.AliveReq{
		Ip: ip,
	}

	jsonData, _ := json.Marshal(data)

	url := "http://" + h.host + ":" + h.port + "/alive"

	req, err := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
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

func (h *Client) GetSuite(suiteName string) (*dto.Suite, error) {
	input := dto.Suite{
		Name: suiteName,
	}

	jsonData, _ := json.Marshal(input)

	url := "http://" + h.host + ":" + h.port + "/suite"

	req, err := http.NewRequest("GET", url, bytes.NewBuffer(jsonData))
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

	var response dto.Suite

	json.NewDecoder(resp.Body).Decode(&response)

	if len(response.Files) == 0 {
		return nil, ErrSuiteNotFound
	}

	return &response, nil
}

func (h *Client) IsConnectedToLambda() string {

	connectedToLambda := "yes"

	url := "http://" + h.host + ":" + h.port + "/status"

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		log.Println("failed to create new request to find the whether connected to lambda or not : %w", err)
		connectedToLambda = "no"
	}

	_, err = h.client.Do(req)
	if err != nil {
		log.Println("failed to send request to lambda : %w", err)
		connectedToLambda = "no"
	}

	return connectedToLambda
}
