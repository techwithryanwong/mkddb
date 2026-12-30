package validators

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
)

func runArtifactHash(ctx Context) Result {
	var log []byte
	path := ctx.ArtifactPath
	if path == "" {
		return failLog(1, log, "no artifact path provided")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return failLog(1, log, "read artifact: "+err.Error())
	}
	sum := sha256.Sum256(data)
	h := hex.EncodeToString(sum[:])
	log = append(log, []byte("artifact: "+path+"\nsha256:"+h+"\nsize_bytes:"+itoa(len(data))+"\n")...)
	if len(data) == 0 {
		return failLog(1, log, "artifact is empty")
	}
	return Result{Passed: true, ExitCode: 0, Log: log, ArtifactPath: path, ArtifactHash: h}
}
