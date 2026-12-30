package rediswire

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"
)

type clusterNode struct {
	ID          string
	Host        string
	Port        int
	BusPort     int
	Addr        string
	Flags       map[string]bool
	MasterID    string
	PingSent    int64
	PongRecv    int64
	ConfigEpoch uint64
	LinkState   string
}

func (n *clusterNode) isMaster() bool { return n.MasterID == "" && !n.Flags["slave"] }
func (n *clusterNode) isSelf() bool   { return n.Flags["myself"] }

func splitClusterAddr(addr string) (host string, port int, bus int) {
	addr = strings.TrimSpace(addr)
	if idx := strings.IndexByte(addr, '@'); idx >= 0 {
		addr = addr[:idx]
	}
	if idx := strings.IndexByte(addr, ','); idx >= 0 {
		addr = addr[:idx]
	}
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		if i := strings.LastIndexByte(addr, ':'); i >= 0 {
			h = addr[:i]
			p = addr[i+1:]
		} else {
			h = addr
			p = "6379"
		}
	}
	port, _ = strconv.Atoi(p)
	if h == "" || h == "0.0.0.0" || h == "::" {
		h = "127.0.0.1"
	}
	bus = port + 10000
	return h, port, bus
}

func (srv *Server) ensureClusterSelfLocked(addr string) *clusterNode {
	if srv.clusterNodes == nil {
		srv.clusterNodes = map[string]*clusterNode{}
	}
	if srv.clusterSlotOwner == nil {
		srv.clusterSlotOwner = map[int]string{}
	}
	if srv.clusterImporting == nil {
		srv.clusterImporting = map[int]string{}
	}
	if srv.clusterMigrating == nil {
		srv.clusterMigrating = map[int]string{}
	}
	n := srv.clusterNodes[srv.nodeID]
	if n == nil {
		n = &clusterNode{ID: srv.nodeID, Flags: map[string]bool{"master": true, "myself": true}, LinkState: "connected"}
		srv.clusterNodes[srv.nodeID] = n
	}
	if addr != "" && !strings.HasSuffix(addr, ":0") {
		h, p, b := splitClusterAddr(addr)
		n.Host, n.Port, n.BusPort = h, p, b
		n.Addr = net.JoinHostPort(h, strconv.Itoa(p))
	}
	if n.Flags == nil {
		n.Flags = map[string]bool{}
	}
	n.Flags["myself"] = true
	if n.MasterID == "" {
		n.Flags["master"] = true
		delete(n.Flags, "slave")
	} else {
		n.Flags["slave"] = true
		delete(n.Flags, "master")
	}
	if n.LinkState == "" {
		n.LinkState = "connected"
	}
	return n
}

func (srv *Server) clusterMyAddr() string {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.ln != nil {
		return srv.ln.Addr().String()
	}
	return srv.addr
}

func (srv *Server) clusterOwner(slot int) string {
	srv.clusterMu.Lock()
	defer srv.clusterMu.Unlock()
	if owner, ok := srv.clusterSlotOwner[slot]; ok {
		return owner
	}
	if srv.clusterSlots[slot] {
		return srv.nodeID
	}
	return ""
}

func (srv *Server) clusterSetOwnerLocked(slot int, owner string) {
	if owner == "" {
		delete(srv.clusterSlotOwner, slot)
		if srv.clusterSlots != nil {
			delete(srv.clusterSlots, slot)
		}
		return
	}
	if srv.clusterSlotOwner == nil {
		srv.clusterSlotOwner = map[int]string{}
	}
	srv.clusterSlotOwner[slot] = owner
	if owner == srv.nodeID {
		if srv.clusterSlots == nil {
			srv.clusterSlots = map[int]bool{}
		}
		srv.clusterSlots[slot] = true
	} else if srv.clusterSlots != nil {
		delete(srv.clusterSlots, slot)
	}
}

func (srv *Server) clusterNodeByIDLocked(id string) *clusterNode {
	return srv.clusterNodes[id]
}

func clusterSlotRanges(owner string, ownerMap map[int]string, selfID string, selfSlots map[int]bool) [][2]int {
	var slots []int
	for slot, oid := range ownerMap {
		if oid == owner {
			slots = append(slots, slot)
		}
	}
	if owner == selfID {
		for slot, ok := range selfSlots {
			if ok {
				found := false
				for _, s := range slots {
					if s == slot {
						found = true
						break
					}
				}
				if !found {
					slots = append(slots, slot)
				}
			}
		}
	}
	sort.Ints(slots)
	var ranges [][2]int
	for _, s := range slots {
		if len(ranges) == 0 || s != ranges[len(ranges)-1][1]+1 {
			ranges = append(ranges, [2]int{s, s})
		} else {
			ranges[len(ranges)-1][1] = s
		}
	}
	return ranges
}

func formatClusterFlags(flags map[string]bool) string {
	order := []string{"myself", "master", "slave", "fail?", "fail", "pfail", "handshake", "noaddr", "connected", "disconnected"}
	out := make([]string, 0, len(flags)+1)
	seen := map[string]bool{}
	for _, f := range order {
		if flags[strings.TrimSuffix(f, "?")] || flags[f] {
			if f == "fail?" && !flags["fail?"] {
				continue
			}
			out = append(out, f)
			seen[f] = true
		}
	}
	for f := range flags {
		if flags[f] && !seen[f] {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return "master"
	}
	return strings.Join(out, ",")
}

func (srv *Server) clusterNodesTextLocked() string {
	ids := make([]string, 0, len(srv.clusterNodes))
	for id := range srv.clusterNodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var b strings.Builder
	for _, id := range ids {
		n := srv.clusterNodes[id]
		addr := n.Addr
		if addr == "" {
			addr = net.JoinHostPort(n.Host, strconv.Itoa(n.Port))
		}
		master := n.MasterID
		if master == "" {
			master = "-"
		}
		link := n.LinkState
		if link == "" {
			link = "connected"
		}
		fmt.Fprintf(&b, "%s %s@%d %s %s %d %d %d %s", n.ID, addr, n.BusPort, formatClusterFlags(n.Flags), master, n.PingSent, n.PongRecv, n.ConfigEpoch, link)
		for _, r := range clusterSlotRanges(n.ID, srv.clusterSlotOwner, srv.nodeID, srv.clusterSlots) {
			if r[0] == r[1] {
				fmt.Fprintf(&b, " %d", r[0])
			} else {
				fmt.Fprintf(&b, " %d-%d", r[0], r[1])
			}
		}
		if n.ID == srv.nodeID {
			for slot, target := range srv.clusterMigrating {
				if target != "" {
					fmt.Fprintf(&b, " [%d->-%s]", slot, target)
				}
			}
			for slot, src := range srv.clusterImporting {
				if src != "" {
					fmt.Fprintf(&b, " [%d-<-%s]", slot, src)
				}
			}
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// parseClusterNodeLine parses one CLUSTER NODES line and merges remote nodes
// and slot ownership into the local topology.
func (srv *Server) mergeClusterNodeLineLocked(line string, selfAddr string) {
	fields := strings.Fields(strings.TrimSpace(line))
	if len(fields) < 8 {
		return
	}
	id := fields[0]
	if id == "" || len(id) < 8 {
		return
	}
	if id == srv.nodeID {
		return
	}
	node := srv.clusterNodes[id]
	if node == nil {
		node = &clusterNode{ID: id, Flags: map[string]bool{}, LinkState: "connected"}
		srv.clusterNodes[id] = node
	}
	h, p, bus := splitClusterAddr(fields[1])
	node.Host, node.Port, node.BusPort = h, p, bus
	node.Addr = net.JoinHostPort(h, strconv.Itoa(p))
	flags := map[string]bool{}
	for _, f := range strings.Split(fields[2], ",") {
		if f != "" && f != "myself" {
			flags[f] = true
		}
	}
	node.Flags = flags
	if fields[3] != "-" {
		node.MasterID = fields[3]
	} else {
		node.MasterID = ""
	}
	node.PingSent, _ = strconv.ParseInt(fields[4], 10, 64)
	node.PongRecv, _ = strconv.ParseInt(fields[5], 10, 64)
	node.ConfigEpoch, _ = strconv.ParseUint(fields[6], 10, 64)
	node.LinkState = fields[7]
	if flags["slave"] || node.MasterID != "" {
		delete(node.Flags, "master")
		node.Flags["slave"] = true
	} else {
		delete(node.Flags, "slave")
		node.Flags["master"] = true
	}
	for _, tok := range fields[8:] {
		if strings.HasPrefix(tok, "[") {
			continue
		}
		tok = strings.TrimPrefix(tok, "slot ")
		if i := strings.IndexByte(tok, '-'); i > 0 {
			a, e1 := strconv.Atoi(tok[:i])
			b, e2 := strconv.Atoi(tok[i+1:])
			if e1 == nil && e2 == nil {
				for s := a; s <= b; s++ {
					srv.mergeClusterSlotLocked(s, id, node.ConfigEpoch)
				}
			}
		} else if v, err := strconv.Atoi(tok); err == nil {
			srv.mergeClusterSlotLocked(v, id, node.ConfigEpoch)
		}
	}
	_ = selfAddr
}

func (srv *Server) mergeClusterSlotLocked(slot int, owner string, epoch uint64) {
	if slot < 0 || slot >= 16384 || owner == "" || owner == srv.nodeID {
		return
	}
	cur := srv.clusterSlotOwner[slot]
	if cur == "" || cur == srv.nodeID {
		if cur == srv.nodeID {
			return
		}
		srv.clusterSlotOwner[slot] = owner
		return
	}
	if cur != owner {
		// Prefer higher config epoch; equal epochs keep existing.
		if n := srv.clusterNodes[owner]; n != nil && n.ConfigEpoch > epoch {
			srv.clusterSlotOwner[slot] = owner
		}
	}
}

func clusterRespCall(addr string, args ...string) (any, error) {
	conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
	br := bufio.NewReader(conn)
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := io.WriteString(conn, b.String()); err != nil {
		return nil, err
	}
	return readClusterRESP(br)
}

func readClusterRESP(br *bufio.Reader) (any, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return nil, io.ErrUnexpectedEOF
	}
	switch line[0] {
	case '+':
		return line[1:], nil
	case '-':
		return nil, fmt.Errorf("%s", line[1:])
	case ':':
		n, _ := strconv.ParseInt(line[1:], 10, 64)
		return n, nil
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, n)
		for i := 0; i < n; i++ {
			v, err := readClusterRESP(br)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	}
	return nil, fmt.Errorf("unsupported RESP prefix %q", line[0])
}

func (srv *Server) refreshClusterPeers(force bool) {
	addr := srv.clusterMyAddr()
	srv.clusterMu.Lock()
	srv.ensureClusterSelfLocked(addr)
	if srv.clusterSyncing {
		srv.clusterMu.Unlock()
		return
	}
	if !force && time.Since(srv.clusterLastSync) < 25*time.Millisecond {
		srv.clusterMu.Unlock()
		return
	}
	srv.clusterSyncing = true
	srv.clusterLastSync = time.Now()
	var peers []string
	for id, n := range srv.clusterNodes {
		if id == srv.nodeID || n.Addr == "" || strings.HasSuffix(n.Addr, ":0") {
			continue
		}
		peers = append(peers, n.Addr)
	}
	srv.clusterMu.Unlock()
	defer func() {
		srv.clusterMu.Lock()
		srv.clusterSyncing = false
		srv.clusterMu.Unlock()
	}()
	for _, peer := range peers {
		val, err := clusterRespCall(peer, "CLUSTER", "NODES")
		if err != nil {
			continue
		}
		text, _ := val.(string)
		if text == "" {
			continue
		}
		srv.clusterMu.Lock()
		for _, line := range strings.Split(text, "\n") {
			srv.mergeClusterNodeLineLocked(line, "")
		}
		srv.clusterMu.Unlock()
	}
}

func (srv *Server) clusterNodeAddr(id string) string {
	srv.clusterMu.Lock()
	defer srv.clusterMu.Unlock()
	n := srv.clusterNodes[id]
	if n == nil {
		return ""
	}
	return n.Addr
}

// clusterRedirectDecision returns ("moved"/"ask", addr) or ("down","") or
// ("", "") when the key should be served locally.
func (srv *Server) clusterRedirectDecision(slot int, key []byte, asking bool) (string, string) {
	srv.clusterMu.Lock()
	defer srv.clusterMu.Unlock()
	if addr, ok := srv.clusterRedirect[slot]; ok {
		if asking {
			return "", ""
		}
		return "moved", addr
	}
	if !srv.clusterEnabled {
		return "", ""
	}
	owner := srv.clusterSlotOwner[slot]
	if owner == "" && srv.clusterSlots[slot] {
		owner = srv.nodeID
	}
	if asking && srv.clusterImporting[slot] != "" {
		return "", ""
	}
	if owner == "" {
		return "down", ""
	}
	if owner != srv.nodeID {
		if src, importing := srv.clusterImporting[slot]; importing && src != "" {
			if asking {
				return "", ""
			}
			// Importing target still reports the owner.
		}
		n := srv.clusterNodes[owner]
		if n == nil || n.Addr == "" {
			return "down", ""
		}
		return "moved", n.Addr
	}
	if target, migrating := srv.clusterMigrating[slot]; migrating && target != "" {
		if asking {
			return "", ""
		}
		if len(key) > 0 {
			if typ, err := srv.store.Type(key); err == nil && typ != "none" {
				return "", ""
			}
		}
		addr := ""
		if tn := srv.clusterNodes[target]; tn != nil {
			addr = tn.Addr
		}
		return "ask", addr
	}
	return "", ""
}

func (sess *session) cmdClusterFull(args [][]byte) {
	srv := sess.srv
	if len(args) < 2 {
		sess.wrongArity("CLUSTER")
		return
	}
	sub := parseUpper(args[1])
	addr := srv.clusterMyAddr()
	switch sub {
	case "KEYSLOT":
		if len(args) != 3 {
			sess.wrongArity("CLUSTER")
			return
		}
		sess.writeInt(int64(clusterKeySlot(args[2])))
	case "MYID":
		sess.writeBulkString(srv.nodeID)
	case "SLOTS", "SHARDS", "NODES", "INFO":
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		switch sub {
		case "SLOTS":
			srv.writeClusterSlotsLocked(sess)
		case "SHARDS":
			srv.writeClusterShardsLocked(sess)
		case "NODES":
			sess.writeBulkString(srv.clusterNodesTextLocked())
		case "INFO":
			srv.writeClusterInfoLocked(sess)
		}
		srv.clusterMu.Unlock()
	case "ADDSLOTS", "DELSLOTS":
		if len(args) < 3 {
			sess.wrongArity("CLUSTER")
			return
		}
		add := sub == "ADDSLOTS"
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		for _, a := range args[2:] {
			n, ok := parseI64(a)
			if !ok || n < 0 || n >= 16384 {
				srv.clusterMu.Unlock()
				sess.writeError("ERR Invalid or out of range slot")
				return
			}
			if add {
				if owner := srv.clusterSlotOwner[int(n)]; owner != "" && owner != srv.nodeID {
					srv.clusterMu.Unlock()
					sess.writeError(fmt.Sprintf("ERR Slot %d is already busy", n))
					return
				}
				srv.clusterSetOwnerLocked(int(n), srv.nodeID)
			} else {
				if owner := srv.clusterSlotOwner[int(n)]; owner != "" && owner != srv.nodeID {
					srv.clusterMu.Unlock()
					sess.writeError(fmt.Sprintf("ERR Slot %d is not owned by this node", n))
					return
				}
				srv.clusterSetOwnerLocked(int(n), "")
			}
		}
		if add {
			srv.clusterEnabled = true
		}
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "ADDSLOTSRANGE", "DELSLOTSRANGE":
		if len(args) < 4 || (len(args)-2)%2 != 0 {
			sess.wrongArity("CLUSTER")
			return
		}
		add := sub == "ADDSLOTSRANGE"
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		for i := 2; i+1 < len(args); i += 2 {
			start, ok1 := parseI64(args[i])
			end, ok2 := parseI64(args[i+1])
			if !ok1 || !ok2 || start < 0 || end >= 16384 || start > end {
				srv.clusterMu.Unlock()
				sess.writeError("ERR Invalid or out of range slot")
				return
			}
			for s := int(start); s <= int(end); s++ {
				if add {
					srv.clusterSetOwnerLocked(s, srv.nodeID)
				} else {
					srv.clusterSetOwnerLocked(s, "")
				}
			}
		}
		if add {
			srv.clusterEnabled = true
		}
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "SETSLOT":
		if len(args) < 4 {
			sess.wrongArity("CLUSTER")
			return
		}
		slotN, ok := parseI64(args[2])
		if !ok || slotN < 0 || slotN >= 16384 {
			sess.writeError("ERR Invalid slot")
			return
		}
		slot := int(slotN)
		action := parseUpper(args[3])
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		switch action {
		case "IMPORTING", "MIGRATING":
			if len(args) != 5 {
				srv.clusterMu.Unlock()
				sess.writeError("ERR syntax error")
				return
			}
			other := string(args[4])
			if srv.clusterNodes[other] == nil {
				srv.clusterMu.Unlock()
				sess.writeError(fmt.Sprintf("ERR Unknown node %s", other))
				return
			}
			if action == "IMPORTING" {
				srv.clusterImporting[slot] = other
			} else {
				srv.clusterMigrating[slot] = other
			}
		case "NODE":
			if len(args) != 5 {
				srv.clusterMu.Unlock()
				sess.writeError("ERR syntax error")
				return
			}
			owner := string(args[4])
			if owner == srv.nodeID {
				if srv.clusterImporting[slot] != "" {
					srv.clusterSetOwnerLocked(slot, owner)
				}
			} else if srv.clusterNodes[owner] == nil {
				srv.clusterMu.Unlock()
				sess.writeError(fmt.Sprintf("ERR Unknown node %s", owner))
				return
			}
			srv.clusterSetOwnerLocked(slot, owner)
			delete(srv.clusterImporting, slot)
			delete(srv.clusterMigrating, slot)
			srv.clusterEnabled = true
			if srv.clusterConfigEpoch < 1 {
				srv.clusterConfigEpoch = 1
			}
		case "STABLE":
			delete(srv.clusterImporting, slot)
			delete(srv.clusterMigrating, slot)
		default:
			srv.clusterMu.Unlock()
			sess.writeError("ERR Invalid CLUSTER SETSLOT action or number of arguments")
			return
		}
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "COUNTKEYSINSLOT":
		if len(args) != 3 {
			sess.wrongArity("CLUSTER")
			return
		}
		slot, ok := parseI64(args[2])
		if !ok {
			sess.writeError("ERR Invalid slot")
			return
		}
		count := int64(0)
		for _, k := range srv.store.Keys([]byte("*")) {
			if int64(clusterKeySlot(k)) == slot {
				count++
			}
		}
		sess.writeInt(count)
	case "GETKEYSINSLOT":
		if len(args) != 4 {
			sess.wrongArity("CLUSTER")
			return
		}
		slot, ok1 := parseI64(args[2])
		count, ok2 := parseI64(args[3])
		if !ok1 || !ok2 {
			sess.writeError("ERR Invalid arguments")
			return
		}
		var keys [][]byte
		for _, k := range srv.store.Keys([]byte("*")) {
			if int64(clusterKeySlot(k)) == slot {
				keys = append(keys, k)
				if int64(len(keys)) >= count {
					break
				}
			}
		}
		sess.writeBulkArray(keys)
	case "MEET":
		if len(args) != 4 {
			sess.wrongArity("CLUSTER")
			return
		}
		host := string(args[2])
		port := string(args[3])
		if _, err := strconv.Atoi(port); err != nil {
			sess.writeError("ERR Invalid node address specified")
			return
		}
		peerAddr := net.JoinHostPort(host, port)
		peerID := sha1Hex("cluster-node:" + peerAddr)
		var peerNodes any
		if val, err := clusterRespCall(peerAddr, "CLUSTER", "MYID"); err == nil {
			if s, ok := val.(string); ok && len(s) >= 8 {
				peerID = s
			}
		}
		if val, err := clusterRespCall(peerAddr, "CLUSTER", "NODES"); err == nil {
			peerNodes = val
		} else if val, err := clusterRespCall(peerAddr, "CLUSTER", "SLOTS"); err == nil {
			peerNodes = val
		}
		ph, pp, pbus := splitClusterAddr(peerAddr)
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		if srv.clusterNodes[peerID] == nil {
			srv.clusterNodes[peerID] = &clusterNode{
				ID: peerID, Host: ph, Port: pp, BusPort: pbus, Addr: net.JoinHostPort(ph, strconv.Itoa(pp)),
				Flags: map[string]bool{"master": true}, LinkState: "connected",
			}
		}
		srv.clusterEnabled = true
		srv.clusterMu.Unlock()
		if text, ok := peerNodes.(string); ok && text != "" {
			srv.clusterMu.Lock()
			for _, line := range strings.Split(text, "\n") {
				srv.mergeClusterNodeLineLocked(line, addr)
			}
			srv.clusterMu.Unlock()
		}
		if arr, ok := peerNodes.([]any); ok {
			srv.clusterMu.Lock()
			srv.mergeClusterSlotsArrayLocked(arr, peerID)
			srv.clusterMu.Unlock()
		}
		sess.writeSimple("OK")
	case "REPLICATE":
		if len(args) != 3 {
			sess.wrongArity("CLUSTER")
			return
		}
		masterID := string(args[2])
		if masterID == srv.nodeID {
			sess.writeError("ERR Can't replicate myself")
			return
		}
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		if len(srv.clusterSlots) > 0 || len(clusterSlotRanges(srv.nodeID, srv.clusterSlotOwner, srv.nodeID, srv.clusterSlots)) > 0 {
			srv.clusterMu.Unlock()
			sess.writeError("ERR To set a master the node must be empty and without assigned slots.")
			return
		}
		master := srv.clusterNodes[masterID]
		if master == nil {
			srv.clusterMu.Unlock()
			sess.writeError(fmt.Sprintf("ERR Unknown node %s", masterID))
			return
		}
		masterHost, masterPort := master.Host, master.Port
		self := srv.clusterNodes[srv.nodeID]
		self.MasterID = masterID
		self.Flags["slave"] = true
		delete(self.Flags, "master")
		srv.clusterMu.Unlock()
		srv.startReplication(masterHost, strconv.Itoa(masterPort))
		sess.writeSimple("OK")
	case "FAILOVER":
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		self := srv.clusterNodes[srv.nodeID]
		if self.MasterID == "" {
			srv.clusterMu.Unlock()
			sess.writeError("ERR You should send CLUSTER FAILOVER to a replica")
			return
		}
		oldMaster := srv.clusterNodes[self.MasterID]
		if oldMaster == nil {
			srv.clusterMu.Unlock()
			sess.writeError("ERR Unknown master node")
			return
		}
		masterID := self.MasterID
		oldMasterHost, oldMasterPort := oldMaster.Host, oldMaster.Port
		var movedSlots []int
		for slot, owner := range srv.clusterSlotOwner {
			if owner == masterID {
				movedSlots = append(movedSlots, slot)
			}
		}
		if len(movedSlots) == 0 {
			for slot, ok := range srv.clusterSlots {
				if ok {
					movedSlots = append(movedSlots, slot)
				}
			}
		}
		self.ConfigEpoch = oldMaster.ConfigEpoch + 1
		if srv.clusterConfigEpoch < self.ConfigEpoch {
			srv.clusterConfigEpoch = self.ConfigEpoch
		}
		self.MasterID = ""
		self.Flags["master"] = true
		delete(self.Flags, "slave")
		oldMaster.MasterID = srv.nodeID
		oldMaster.Flags["slave"] = true
		delete(oldMaster.Flags, "master")
		for _, slot := range movedSlots {
			srv.clusterSetOwnerLocked(slot, srv.nodeID)
		}
		srv.clusterMu.Unlock()
		srv.stopReplication()
		// Best-effort notify old master of new topology.
		for _, slot := range movedSlots {
			_, _ = clusterRespCall(net.JoinHostPort(oldMasterHost, strconv.Itoa(oldMasterPort)), "CLUSTER", "SETSLOT", strconv.Itoa(slot), "NODE", srv.nodeID)
		}
		_, _ = clusterRespCall(net.JoinHostPort(oldMasterHost, strconv.Itoa(oldMasterPort)), "CLUSTER", "REPLICATE", srv.nodeID)
		sess.writeSimple("OK")
	case "BUMPEPOCH":
		srv.clusterMu.Lock()
		srv.clusterConfigEpoch++
		if n := srv.clusterNodes[srv.nodeID]; n != nil && n.ConfigEpoch < srv.clusterConfigEpoch {
			n.ConfigEpoch = srv.clusterConfigEpoch
		}
		ep := srv.clusterConfigEpoch
		srv.clusterMu.Unlock()
		sess.writeSimple(fmt.Sprintf("BUMPED %d", ep))
	case "SET-CONFIG-EPOCH":
		if len(args) != 3 {
			sess.wrongArity("CLUSTER")
			return
		}
		ep, err := strconv.ParseUint(string(args[2]), 10, 64)
		if err != nil {
			sess.writeError("ERR Invalid config epoch specified")
			return
		}
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		srv.clusterConfigEpoch = ep
		srv.clusterNodes[srv.nodeID].ConfigEpoch = ep
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "FLUSHSLOTS":
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		for slot, ok := range srv.clusterSlots {
			if ok {
				srv.clusterSetOwnerLocked(slot, "")
			}
		}
		srv.clusterSlots = map[int]bool{}
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "FORGET":
		if len(args) != 3 {
			sess.wrongArity("CLUSTER")
			return
		}
		id := string(args[2])
		if id == srv.nodeID {
			sess.writeError("ERR I tried hard but I can't forget myself...")
			return
		}
		srv.clusterMu.Lock()
		if _, ok := srv.clusterNodes[id]; !ok {
			srv.clusterMu.Unlock()
			sess.writeError(fmt.Sprintf("ERR Unknown node %s", id))
			return
		}
		delete(srv.clusterNodes, id)
		for slot, owner := range srv.clusterSlotOwner {
			if owner == id {
				delete(srv.clusterSlotOwner, slot)
			}
		}
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "RESET":
		srv.clusterMu.Lock()
		srv.ensureClusterSelfLocked(addr)
		srv.clusterNodes = map[string]*clusterNode{srv.nodeID: {
			ID: srv.nodeID, Host: srv.clusterNodes[srv.nodeID].Host, Port: srv.clusterNodes[srv.nodeID].Port,
			BusPort: srv.clusterNodes[srv.nodeID].BusPort, Addr: srv.clusterNodes[srv.nodeID].Addr,
			Flags: map[string]bool{"master": true, "myself": true}, LinkState: "connected",
		}}
		srv.clusterSlotOwner = map[int]string{}
		srv.clusterSlots = map[int]bool{}
		srv.clusterImporting = map[int]string{}
		srv.clusterMigrating = map[int]string{}
		srv.clusterEnabled = false
		srv.clusterConfigEpoch = 0
		srv.clusterMu.Unlock()
		sess.writeSimple("OK")
	case "SAVECONFIG":
		sess.writeSimple("OK")
	default:
		sess.writeError("ERR Unknown CLUSTER subcommand")
	}
}

func (srv *Server) mergeClusterSlotsArrayLocked(arr []any, peerID string) {
	for _, entry := range arr {
		slots, ok := entry.([]any)
		if !ok || len(slots) < 3 {
			continue
		}
		start, _ := asInt64Any(slots[0])
		end, _ := asInt64Any(slots[1])
		owner := peerID
		if master, ok := slots[2].([]any); ok && len(master) >= 3 {
			if id, ok := master[2].(string); ok && id != "" {
				owner = id
			}
		}
		for slot := int(start); slot <= int(end); slot++ {
			srv.mergeClusterSlotLocked(slot, owner, 0)
		}
	}
}

func asInt64Any(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	}
	return 0, false
}

func (srv *Server) writeClusterSlotsLocked(sess *session) {
	// Group slots per master into contiguous ranges.
	ownerMap := map[string][]int{}
	seen := map[int]bool{}
	for slot, owner := range srv.clusterSlotOwner {
		if owner == "" {
			continue
		}
		seen[slot] = true
		ownerMap[owner] = append(ownerMap[owner], slot)
	}
	for slot, ok := range srv.clusterSlots {
		if ok && !seen[slot] {
			ownerMap[srv.nodeID] = append(ownerMap[srv.nodeID], slot)
		}
	}
	type rangeEntry struct {
		start, end int
		owner      string
	}
	var ranges []rangeEntry
	for owner, slots := range ownerMap {
		sort.Ints(slots)
		for _, s := range slots {
			if len(ranges) > 0 && ranges[len(ranges)-1].owner == owner && s == ranges[len(ranges)-1].end+1 {
				ranges[len(ranges)-1].end = s
			} else {
				ranges = append(ranges, rangeEntry{start: s, end: s, owner: owner})
			}
		}
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].start < ranges[j].start })
	sess.writeArrayHeader(len(ranges))
	for _, r := range ranges {
		sess.writeArrayHeader(3)
		sess.writeInt(int64(r.start))
		sess.writeInt(int64(r.end))
		n := srv.clusterNodes[r.owner]
		sess.writeArrayHeader(3)
		if n != nil {
			sess.writeBulkString(n.Host)
			sess.writeInt(int64(n.Port))
			sess.writeBulkString(n.ID)
		} else {
			sess.writeBulkString("127.0.0.1")
			sess.writeInt(0)
			sess.writeBulkString(r.owner)
		}
	}
}

func (srv *Server) writeClusterShardsLocked(sess *session) {
	// One shard entry per master node plus replicas.
	masters := make([]*clusterNode, 0)
	for _, n := range srv.clusterNodes {
		if n.isMaster() {
			masters = append(masters, n)
		}
	}
	sort.Slice(masters, func(i, j int) bool { return masters[i].ID < masters[j].ID })
	sess.writeArrayHeader(len(masters))
	for _, m := range masters {
		sess.writeMapHeader(2)
		sess.writeBulkString("slots")
		ranges := clusterSlotRanges(m.ID, srv.clusterSlotOwner, srv.nodeID, srv.clusterSlots)
		sess.writeArrayHeader(len(ranges) * 2)
		for _, r := range ranges {
			sess.writeInt(int64(r[0]))
			sess.writeInt(int64(r[1]))
		}
		sess.writeBulkString("nodes")
		nodes := []*clusterNode{m}
		for _, n := range srv.clusterNodes {
			if n.MasterID == m.ID {
				nodes = append(nodes, n)
			}
		}
		sess.writeArrayHeader(len(nodes))
		for _, n := range nodes {
			sess.writeMapHeader(7)
			sess.writeBulkString("id")
			sess.writeBulkString(n.ID)
			sess.writeBulkString("port")
			sess.writeInt(int64(n.Port))
			sess.writeBulkString("ip")
			sess.writeBulkString(n.Host)
			sess.writeBulkString("endpoint")
			sess.writeBulkString(n.Host)
			sess.writeBulkString("role")
			if n.MasterID == "" {
				sess.writeBulkString("master")
			} else {
				sess.writeBulkString("replica")
			}
			sess.writeBulkString("replication-offset")
			sess.writeInt(0)
			sess.writeBulkString("health")
			sess.writeBulkString("online")
		}
	}
}

func (srv *Server) writeClusterInfoLocked(sess *session) {
	assigned := 0
	for _, owner := range srv.clusterSlotOwner {
		if owner != "" {
			assigned++
		}
	}
	if assigned == 0 {
		assigned = len(srv.clusterSlots)
	}
	size := 0
	for _, n := range srv.clusterNodes {
		if n.isMaster() && len(clusterSlotRanges(n.ID, srv.clusterSlotOwner, srv.nodeID, srv.clusterSlots)) > 0 {
			size++
		}
	}
	enabled := 0
	if srv.clusterEnabled {
		enabled = 1
	}
	state := "ok"
	sess.writeBulkString(fmt.Sprintf(
		"cluster_enabled:%d\r\ncluster_state:%s\r\ncluster_slots_assigned:%d\r\ncluster_slots_ok:%d\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:%d\r\ncluster_size:%d\r\ncluster_current_epoch:%d\r\ncluster_my_epoch:%d\r\ncluster_stats_messages_sent:0\r\ncluster_stats_messages_received:0\r\n",
		enabled, state, assigned, assigned, len(srv.clusterNodes), size, srv.clusterConfigEpoch, srv.clusterConfigEpoch))
}
