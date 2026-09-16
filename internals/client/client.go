package client

import (
	"bytes"
	"encoding/json"
	"fmt"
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

func (h *Client) GetUpdates(tkn string) (*dto.GetUpdatesResp, error) {

	url := "http://" + h.host + ":" + h.port + "/updates"

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create a new request : %w", err)
	}

	req.Header.Set("Authorization", tkn)

	h.logger.Infof("sending request to %v", url)

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send the request :%w", err)
	}

	var response dto.GetUpdatesResp
	json.NewDecoder(resp.Body).Decode(&response)

	return &response, err
}

func (h *Client) Register(resistrationCode string) (*dto.ClientRegisterResp, error) {

	input := dto.ClientRegisterReq{
		RegistrationCode: resistrationCode,
	}

	jsonData, _ := json.Marshal(input)

	url := "http://" + h.host + ":" + h.port + "/register"
	req, err := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create a new request : %w", err)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send the request :%w", err)
	}

	var data dto.ClientRegisterResp
	json.NewDecoder(resp.Body).Decode(&data)

	return &data, nil
}

func (h *Client) GetSuite(suiteName string, tkn string) (*dto.Suite, error) {
	input := dto.Suite{
		Name: suiteName,
	}

	jsonData, _ := json.Marshal(input)

	url := "http://" + h.host + ":" + h.port + "/suite"

	req, err := http.NewRequest("GET", url, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create a new request : %w", err)
	}

	req.Header.Set("Authorization", tkn)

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

func (h *Client) SendUnwatch(suiteName string, tkn string) error {

	data := dto.ClientSuiteUnwatchReq{
		SuiteName: suiteName,
	}

	reqDataInBytes, _ := json.Marshal(data)

	url := "http://" + h.host + ":" + h.port + "/unwatch"

	req, err := http.NewRequest("POST", url, bytes.NewBuffer(reqDataInBytes))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}

	req.Header.Set("Authorization", tkn)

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

func (h *Client) IsConnectedToLambda(tkn string) string {

	connectedToLambda := "yes"

	url := "http://" + h.host + ":" + h.port + "/status"

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		h.logger.Errorf("failed to create new request to find the whether connected to lambda or not : %w", err)
		connectedToLambda = "no"
	}

	req.Header.Set("Authorization", tkn)

	_, err = h.client.Do(req)
	if err != nil {
		h.logger.Errorf("failed to send request to lambda : %w", err)
		connectedToLambda = "no"
	}

	return connectedToLambda
}

func (h *Client) SendSynced(tkn string) error {

	url := "http://" + h.host + ":" + h.port + "/synced"

	req, err := http.NewRequest("POST", url, nil)
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}

	req.Header.Set("Authorization", tkn)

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
