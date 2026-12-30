package rediswire

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// ---- Lua / scripts ----

func (sess *session) cmdEval(args [][]byte, bySha bool) {
	srv := sess.srv
	if len(args) < 3 {
		sess.wrongArity("EVAL")
		return
	}
	var script string
	if bySha {
		sha := strings.ToLower(string(args[1]))
		srv.scriptMu.Lock()
		s, ok := srv.scripts[sha]
		srv.scriptMu.Unlock()
		if !ok {
			sess.writeError("NOSCRIPT No matching script. Please use EVAL.")
			return
		}
		script = s
	} else {
		script = string(args[1])
		srv.cacheScript(script)
	}
	numkeys, ok := parseI64(args[2])
	if !ok || numkeys < 0 {
		sess.writeError("ERR Number of keys can't be negative")
		return
	}
	if int(numkeys) > len(args)-3 {
		sess.writeError("ERR Number of keys can't be greater than number of args")
		return
	}
	keys := make([]string, numkeys)
	for i := 0; i < int(numkeys); i++ {
		keys[i] = string(args[3+i])
	}
	argv := make([]string, len(args)-3-int(numkeys))
	for i := range argv {
		argv[i] = string(args[3+int(numkeys)+i])
	}
	vm := newLuaVM(sess, keys, argv)
	val, err := vm.run(script)
	if len(vm.mutatedKeys) > 0 || vm.checkpoint || vm.evicted {
		sess.persistAOF(vm.mutatedKeys, vm.checkpoint || vm.evicted)
		sess.srv.signalStreamWaiters()
	}
	if err != nil {
		sess.writeError("ERR " + luaScriptError(err))
		return
	}
	sess.writeLuaValue(val)
}

func (sess *session) cmdScript(args [][]byte) {
	srv := sess.srv
	if len(args) < 2 {
		sess.wrongArity("SCRIPT")
		return
	}
	switch parseUpper(args[1]) {
	case "LOAD":
		if len(args) != 3 {
			sess.wrongArity("SCRIPT")
			return
		}
		sha := srv.cacheScript(string(args[2]))
		sess.writeBulkString(sha)
	case "EXISTS":
		srv.scriptMu.Lock()
		sess.writeArrayHeader(len(args) - 2)
		for _, a := range args[2:] {
			if _, ok := srv.scripts[strings.ToLower(string(a))]; ok {
				sess.writeInt(1)
			} else {
				sess.writeInt(0)
			}
		}
		srv.scriptMu.Unlock()
	case "FLUSH":
		srv.scriptMu.Lock()
		srv.scripts = map[string]string{}
		srv.scriptMu.Unlock()
		sess.writeSimple("OK")
	default:
		sess.writeError("ERR Unknown SCRIPT subcommand or wrong # of args")
	}
}

func (srv *Server) cacheScript(script string) string {
	sha := sha1Hex(script)
	srv.scriptMu.Lock()
	if srv.scripts == nil {
		srv.scripts = map[string]string{}
	}
	srv.scripts[sha] = script
	srv.scriptMu.Unlock()
	return sha
}

// ---- Cluster commands ----

func (sess *session) cmdCluster(args [][]byte) {
	sess.cmdClusterFull(args)
}

// ---- Replication: master side ----

func (srv *Server) registerReplica(sess *session) {
	srv.replicaMu.Lock()
	if srv.replicas == nil {
		srv.replicas = map[*session]struct{}{}
	}
	srv.replicas[sess] = struct{}{}
	srv.replicaMu.Unlock()
}

func (srv *Server) unregisterReplica(sess *session) {
	srv.replicaMu.Lock()
	delete(srv.replicas, sess)
	srv.replicaMu.Unlock()
}

func (srv *Server) replicaCount() int {
	srv.replicaMu.Lock()
	defer srv.replicaMu.Unlock()
	return len(srv.replicas)
}

func (srv *Server) propagateToReplicas(args [][]byte) {
	srv.replicaMu.Lock()
	reps := make([]*session, 0, len(srv.replicas))
	for r := range srv.replicas {
		reps = append(reps, r)
	}
	srv.replicaMu.Unlock()
	for _, r := range reps {
		r.writeMu.Lock()
		err := writeRESPCommand(r.bw, args)
		if err == nil {
			err = r.bw.Flush()
		}
		r.writeMu.Unlock()
		if err != nil {
			srv.unregisterReplica(r)
		}
	}
}

func writeRESPCommand(bw *bufio.Writer, args [][]byte) error {
	if _, err := fmt.Fprintf(bw, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, a := range args {
		if _, err := fmt.Fprintf(bw, "$%d\r\n", len(a)); err != nil {
			return err
		}
		if _, err := bw.Write(a); err != nil {
			return err
		}
		if _, err := bw.WriteString("\r\n"); err != nil {
			return err
		}
	}
	return nil
}

func (sess *session) cmdSync(args [][]byte, cmd string) {
	srv := sess.srv
	snap, err := srv.store.SnapshotBytes()
	if err != nil {
		sess.writeError("ERR " + err.Error())
		return
	}
	sess.bw.WriteString("+FULLRESYNC " + srv.nodeID + " 0\r\n")
	fmt.Fprintf(sess.bw, "$%d\r\n", len(snap))
	sess.bw.Write(snap)
	if err := sess.bw.Flush(); err != nil {
		return
	}
	srv.registerReplica(sess)
}

func (sess *session) cmdReplicaOf(args [][]byte) {
	if len(args) != 3 {
		sess.wrongArity("REPLICAOF")
		return
	}
	srv := sess.srv
	host := string(args[1])
	port := string(args[2])
	if strings.EqualFold(host, "NO") && strings.EqualFold(port, "ONE") {
		srv.stopReplication()
		sess.writeSimple("OK")
		return
	}
	if _, err := strconv.Atoi(port); err != nil {
		sess.writeError("ERR Invalid master port")
		return
	}
	srv.startReplication(host, port)
	sess.writeSimple("OK")
}

func (sess *session) cmdRole(args [][]byte) {
	srv := sess.srv
	srv.replicaMu.Lock()
	target := srv.replicaTarget
	srv.replicaMu.Unlock()
	if target == "" {
		sess.writeArrayHeader(3)
		sess.writeBulkString("master")
		sess.writeInt(0)
		sess.writeArrayHeader(0)
		return
	}
	sess.writeArrayHeader(5)
	sess.writeBulkString("slave")
	sess.writeBulkString(target)
	sess.writeInt(0)
	sess.writeBulkString("connected")
	sess.writeInt(0)
}

func (srv *Server) stopReplication() {
	srv.replicaMu.Lock()
	stop := srv.replicaStop
	conn := srv.replicaClientConn
	srv.replicaStop = nil
	srv.replicaClientConn = nil
	srv.replicaTarget = ""
	srv.replicaMu.Unlock()
	if stop != nil {
		close(stop)
	}
	if conn != nil {
		_ = conn.Close()
	}
	srv.replicaWG.Wait()
}

func (srv *Server) startReplication(host, port string) {
	srv.stopReplication()
	stop := make(chan struct{})
	addr := net.JoinHostPort(host, port)
	srv.replicaMu.Lock()
	srv.replicaStop = stop
	srv.replicaTarget = addr
	srv.replicaMu.Unlock()
	srv.replicaWG.Add(1)
	go func() {
		defer srv.replicaWG.Done()
		srv.replicationLoop(addr, stop)
	}()
}

func (srv *Server) replicationLoop(addr string, stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err == nil {
			srv.replicaMu.Lock()
			if srv.replicaStop != stop {
				srv.replicaMu.Unlock()
				_ = conn.Close()
				return
			}
			srv.replicaClientConn = conn
			srv.replicaMu.Unlock()
		}
		if err != nil {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		err = srv.runReplicaConn(conn, stop)
		_ = conn.Close()
		srv.replicaMu.Lock()
		if srv.replicaClientConn == conn {
			srv.replicaClientConn = nil
		}
		srv.replicaMu.Unlock()
		select {
		case <-stop:
			return
		case <-time.After(200 * time.Millisecond):
		}
		_ = err
	}
}

func (srv *Server) runReplicaConn(conn net.Conn, stop chan struct{}) error {
	br := bufio.NewReaderSize(conn, 64<<10)
	if _, err := conn.Write([]byte("PSYNC ? -1\r\n")); err != nil {
		return err
	}
	line, err := br.ReadString('\n')
	if err != nil {
		return err
	}
	if !strings.HasPrefix(line, "+FULLRESYNC") && !strings.HasPrefix(line, "+CONTINUE") {
		return fmt.Errorf("replication handshake failed: %s", strings.TrimSpace(line))
	}
	// Read snapshot bulk: $len\r\n<bytes>
	hdr, err := br.ReadString('\n')
	if err != nil {
		return err
	}
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(hdr, "$") {
		return fmt.Errorf("expected snapshot bulk, got %q", hdr)
	}
	n, err := strconv.Atoi(hdr[1:])
	if err != nil || n < 0 {
		return fmt.Errorf("invalid snapshot length")
	}
	snap := make([]byte, n)
	if _, err := io.ReadFull(br, snap); err != nil {
		return err
	}
	if err := srv.store.ImportSnapshotBytes(snap); err != nil {
		return err
	}
	srv.store.TouchAll()
	for {
		select {
		case <-stop:
			return nil
		default:
		}
		args, err := readRESPCommand(br)
		if err != nil {
			return err
		}
		if len(args) == 0 {
			continue
		}
		ls := &session{srv: srv, proto: 2, applyingReplica: true}
		var buf bytes.Buffer
		ls.bw = bufio.NewWriter(&buf)
		unlock := srv.lockCommand(args)
		ls.dispatchLocked(args)
		unlock()
	}
}

func readRESPCommand(br *bufio.Reader) ([][]byte, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array command, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("invalid array length")
	}
	out := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		h, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		h = strings.TrimRight(h, "\r\n")
		if !strings.HasPrefix(h, "$") {
			return nil, fmt.Errorf("expected bulk string")
		}
		l, err := strconv.Atoi(h[1:])
		if err != nil || l < 0 {
			return nil, fmt.Errorf("invalid bulk length")
		}
		buf := make([]byte, l+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		out = append(out, buf[:l])
	}
	return out, nil
}

func sha1BytesHex(b []byte) string {
	h := sha1.Sum(b)
	return hex.EncodeToString(h[:])
}

var _ = sha1BytesHex
