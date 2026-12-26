package jobsdk

import (
	"encoding/json"
	"net/http"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// WriteOK 以 200 OK 返回同步执行成功的标准响应体。
func WriteOK(w http.ResponseWriter, message string, data any) {
	writeJSON(w, http.StatusOK, contract.TriggerResponse{
		Code:    contract.ResponseCodeOK,
		Message: message,
		Data:    data,
	})
}

// WriteAccepted 以 202 Accepted 返回异步受理成功的标准响应体。
func WriteAccepted(w http.ResponseWriter, message string, data any) {
	writeJSON(w, http.StatusAccepted, contract.TriggerResponse{
		Code:    contract.ResponseCodeOK,
		Message: message,
		Data:    data,
	})
}

// WriteError 以指定 HTTP 状态码与标准错误码返回错误响应体。
func WriteError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, contract.ErrorResponse{Code: code, Message: message})
}

func writeErrorCode(w http.ResponseWriter, status int, code, message string) {
	WriteError(w, status, code, message)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, `{"code":"INTERNAL_ERROR","message":"响应序列化失败"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set(contract.HeaderContentType, contract.ContentTypeJSON)
	w.WriteHeader(status)
	if _, writeErr := w.Write(body); writeErr != nil {
		return
	}
}
