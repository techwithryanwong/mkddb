package main

import (
	"encoding/json"
	"fmt"
	"os"
)

type helperRequest struct {
	Library   string  `json:"library"`
	Name      string  `json:"name"`
	Returns   string  `json:"returns,omitempty"`
	Aggregate bool    `json:"aggregate"`
	Args      []any   `json:"args,omitempty"`
	Rows      [][]any `json:"rows,omitempty"`
}

type helperResponse struct {
	Value any    `json:"value"`
	Type  string `json:"type,omitempty"`
	Error string `json:"error,omitempty"`
	Code  int    `json:"error_code,omitempty"`
}

func main() {
	dec := json.NewDecoder(os.Stdin)
	dec.UseNumber()
	var req helperRequest
	if err := dec.Decode(&req); err != nil {
		_ = json.NewEncoder(os.Stdout).Encode(helperResponse{Error: fmt.Sprintf("invalid helper request: %v", err), Code: 1126})
		return
	}
	resp := runNative(req)
	_ = json.NewEncoder(os.Stdout).Encode(resp)
}
