package dto

type ClientRegisterReq struct {
	RegistrationCode string `json:"registrationCode"`
}

type ClientRegisterResp struct {
	ClientId string `json:"clientId"`
	Token    string `json:"token"`
}
