package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"

	"github.com/sakamoto-max/diablod/internals/config"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	"github.com/sakamoto-max/diablod/internals/logger"
)

type Client struct {
	client *http.Client
	host   string
	port   string
	logger *logger.Logger
}

func New(config *config.Config, logger *logger.Logger) *Client {

	return &Client{
		client: &http.Client{},
		host:   config.LambdaConfig.Host,
		port:   config.LambdaConfig.Port,
		logger: logger,
	}
}

func (h *Client) GetUpdates() (*dto.GetUpdatesResp, error) {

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

	var response dto.GetUpdatesResp
	json.NewDecoder(resp.Body).Decode(&response)

	return &response, err
}

func (h *Client) Register() (string, error) {

	url := "http://" + h.host + ":" + h.port + "/register"
	req, err := http.NewRequest("POST", url, nil)
	if err != nil {
		return "", fmt.Errorf("failed to create a new request : %w", err)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("failed to send the request :%w", err)
	}

	var data dto.ClientRegisterResp
	json.NewDecoder(resp.Body).Decode(&data)

	return data.Id, nil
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

	var response dto.Suite

	json.NewDecoder(resp.Body).Decode(&response)

	if len(response.Files) == 0 {
		return nil, fmt.Errorf(response.Message)
	}

	return &response, nil
}

func (h *Client) SendUnwatch(suiteName string, clientId string) error {

	data := dto.ClientSuiteUnwatchReq{
		ClientId:  clientId,
		SuiteName: suiteName,
	}

	reqDataInBytes, _ := json.Marshal(data)

	url := "http://" + h.host + ":" + h.port + "/unwatch"

	req, err := http.NewRequest("POST", url, bytes.NewBuffer(reqDataInBytes))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send the request :%w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to unwatch the suite")
		// return fmt.Errorf("request failed got status code : %v", resp.StatusCode)
	}

	return nil
}

func (h *Client) IsConnectedToLambda() string {

	connectedToLambda := "yes"

	url := "http://" + h.host + ":" + h.port + "/status"

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		h.logger.Errorf("failed to create new request to find the whether connected to lambda or not : %w", err)
		connectedToLambda = "no"
	}

	_, err = h.client.Do(req)
	if err != nil {
		h.logger.Errorf("failed to send request to lambda : %w", err)
		connectedToLambda = "no"
	}

	return connectedToLambda
}

func (h *Client) SendSynced(ClientId string) error {

	reqData := dto.SyncedReq{
		ClientId: ClientId,
	}

	jsonData, _ := json.Marshal(reqData)

	url := "http://" + h.host + ":" + h.port + "/synced"

	req, err := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send the request :%w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to sync the suite")
		// return fmt.Errorf("request failed got status code : %v", resp.StatusCode)
	}

	return nil

}
