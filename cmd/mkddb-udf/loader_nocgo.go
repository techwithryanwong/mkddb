//go:build !cgo || (!linux && !darwin)

package main

func runNative(req helperRequest) helperResponse {
	return helperResponse{
		Error: "native UDF helper requires a cgo build (CGO_ENABLED=1 on linux/darwin)",
		Code:  1235,
	}
}
