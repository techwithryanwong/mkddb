package rediswire

import (
	"bufio"
	"bytes"
	"errors"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/kv"
)

// geoCaptureSearch runs cmdGeoSearch against a throwaway RESP capture session
// and returns the parsed RESP values.
func (sess *session) geoCaptureSearch(conv [][]byte) ([]any, string, error) {
	capSess := &session{srv: sess.srv, proto: 2, connID: sess.connID, applyingReplica: sess.applyingReplica}
	var buf bytes.Buffer
	capSess.bw = bufio.NewWriter(&buf)
	capSess.cmdGeoSearch(conv)
	_ = capSess.bw.Flush()
	raw := buf.Bytes()
	if len(raw) == 0 {
		return nil, "", errors.New("empty geo response")
	}
	if raw[0] == '-' {
		line := string(raw[1:])
		if i := strings.Index(line, "\r\n"); i >= 0 {
			line = line[:i]
		}
		return nil, line, nil
	}
	val, isErr, errMsg, _, perr := parseRESPValue(raw, 0)
	if perr != nil {
		return nil, "", perr
	}
	if isErr {
		return nil, errMsg, nil
	}
	arr, _ := val.([]any)
	return arr, "", nil
}

type geoStoredMember struct {
	member string
	dist   float64
}

func (sess *session) geoStoreResults(dest []byte, srcKey []byte, results []geoStoredMember, storeDist bool) error {
	st := sess.srv.store
	if _, err := st.Del([][]byte{dest}); err != nil {
		return err
	}
	if len(results) == 0 {
		return nil
	}
	members := make([]string, 0, len(results))
	scores := make([]float64, 0, len(results))
	for _, r := range results {
		sc := r.dist
		if !storeDist {
			zs, ok, err := st.ZScore(srcKey, []byte(r.member))
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			sc = zs
		}
		members = append(members, r.member)
		scores = append(scores, sc)
	}
	if len(members) == 0 {
		return nil
	}
	_, _, err := st.ZAdd(dest, members, scores, kv.ZAddOptions{})
	return err
}

// geoRunQuery executes a GEOSEARCH-shaped synthetic argument list and, when
// dest != nil, stores the resulting members into a sorted set.
func (sess *session) geoRunQuery(conv [][]byte, captureBase [][]byte, dest []byte, storeDist bool, storeCount int) {
	if dest == nil {
		sess.cmdGeoSearch(conv)
		return
	}
	// Build a capture query with WITHDIST so stored distances are exact enough
	// for sorted-set scores.
	capture := make([][]byte, 0, len(captureBase)+1)
	capture = append(capture, captureBase...)
	capture = append(capture, []byte("WITHDIST"))
	arr, errMsg, err := sess.geoCaptureSearch(capture)
	if err != nil {
		sess.writeError("ERR " + err.Error())
		return
	}
	if errMsg != "" {
		sess.writeError(errMsg)
		return
	}
	var results []geoStoredMember
	for _, item := range arr {
		pair, ok := item.([]any)
		if !ok || len(pair) < 2 {
			continue
		}
		member, ok := pair[0].(string)
		if !ok {
			continue
		}
		dist, _ := strconv.ParseFloat(pair[1].(string), 64)
		results = append(results, geoStoredMember{member: member, dist: dist})
	}
	srcKey := conv[1]
	if err := sess.geoStoreResults(dest, srcKey, results, storeDist); err != nil {
		sess.writeKVError(err)
		return
	}
	if storeCount > len(results) {
		sess.writeInt(int64(len(results)))
		return
	}
	sess.writeInt(int64(len(results)))
}

func (sess *session) cmdGeoSearchStore(args [][]byte) {
	if len(args) < 7 || len(args) < 6 {
		sess.wrongArity("GEOSEARCHSTORE")
		return
	}
	if len(args) < 7 {
		sess.wrongArity("GEOSEARCHSTORE")
		return
	}
	dest := args[1]
	src := args[2]
	storeDist := false
	fixed := [][]byte{[]byte("GEOSEARCH"), src}
	// Find query options; GEOSEARCHSTORE treats all options after BYBOX unit as
	// search options plus optional STOREDIST.
	rest := args[3:]
	// Parse enough to build a canonical capture base without WITH*/STORE flags.
	optStart := 0
	for optStart < len(rest) {
		up := parseUpper(rest[optStart])
		if up == "STOREDIST" {
			storeDist = true
			rest = append(append([][]byte(nil), rest[:optStart]...), rest[optStart+1:]...)
			continue
		}
		if up == "WITHCOORD" || up == "WITHDIST" || up == "WITHHASH" || up == "STORE" {
			sess.writeError("ERR syntax error")
			return
		}
		optStart++
	}
	captureBase := append(append([][]byte(nil), fixed...), rest...)
	conv := append(append([][]byte(nil), fixed...), rest...)
	sess.geoRunQuery(conv, captureBase, dest, storeDist, 0)
}

func (sess *session) cmdGeoRadiusFull(args [][]byte, readOnly bool, byMember bool) {
	cmdName := "GEORADIUS"
	if byMember {
		cmdName = "GEORADIUSBYMEMBER"
	}
	if readOnly {
		cmdName += "_RO"
	}
	if len(args) < 6 {
		sess.wrongArity(cmdName)
		return
	}
	var base [][]byte
	var restStart int
	if byMember {
		base = [][]byte{[]byte("GEOSEARCH"), args[1], []byte("FROMMEMBER"), args[2], []byte("BYRADIUS"), args[3], args[4]}
		restStart = 5
	} else {
		base = [][]byte{[]byte("GEOSEARCH"), args[1], []byte("FROMLONLAT"), args[2], args[3], []byte("BYRADIUS"), args[4], args[5]}
		restStart = 6
	}
	rest := args[restStart:]
	var dest []byte
	storeDist := false
	var convOpts [][]byte
	var captureOpts [][]byte
	hasWith := false
	for i := 0; i < len(rest); i++ {
		up := parseUpper(rest[i])
		switch up {
		case "STORE", "STOREDIST":
			if readOnly {
				sess.writeError("ERR syntax error")
				return
			}
			if i+1 >= len(rest) {
				sess.writeError("ERR syntax error")
				return
			}
			if dest != nil {
				sess.writeError("ERR STORE option is not compatible with STOREDIST")
				return
			}
			dest = rest[i+1]
			storeDist = up == "STOREDIST"
			i++
			continue
		case "WITHCOORD", "WITHDIST", "WITHHASH":
			if dest != nil {
				sess.writeError("ERR STORE option in GEORADIUS is not compatible with WITHCOORD, WITHDIST and WITHHASH options")
				return
			}
			hasWith = true
			convOpts = append(convOpts, rest[i])
			continue
		case "COUNT":
			if i+1 >= len(rest) {
				sess.writeError("ERR syntax error")
				return
			}
			convOpts = append(convOpts, rest[i], rest[i+1])
			captureOpts = append(captureOpts, rest[i], rest[i+1])
			i++
			if i+1 < len(rest) && parseUpper(rest[i+1]) == "ANY" {
				convOpts = append(convOpts, rest[i+1])
				captureOpts = append(captureOpts, rest[i+1])
				i++
			}
			continue
		case "ASC", "DESC":
			convOpts = append(convOpts, rest[i])
			captureOpts = append(captureOpts, rest[i])
		default:
			convOpts = append(convOpts, rest[i])
			captureOpts = append(captureOpts, rest[i])
		}
	}
	_ = hasWith
	conv := append(append([][]byte(nil), base...), convOpts...)
	if dest != nil {
		captureBase := append(append([][]byte(nil), base...), captureOpts...)
		sess.geoRunQuery(conv, captureBase, dest, storeDist, 0)
		return
	}
	sess.geoRunQuery(conv, nil, nil, false, 0)
}
