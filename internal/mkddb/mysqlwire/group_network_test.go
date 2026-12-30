package mysqlwire

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb"
)

func TestGroupNetHelperProcess(t *testing.T) {
	if os.Getenv("MKDD_GROUP_HELPER") != "1" {
		return
	}
	dir := os.Getenv("MKDD_GROUP_DIR")
	db, err := mkddb.Open(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open db:", err)
		os.Exit(2)
	}
	srv := NewServer(db, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		fmt.Fprintln(os.Stderr, "helper listen:", err)
		os.Exit(2)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	fmt.Printf("WIRE %s\n", srv.Addr())
	_ = os.Stdout.Sync()

	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "STOP" {
			break
		}
	}
	cancel()
	_ = srv.Close()
	<-done
	_ = db.Close()
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type groupTestProc struct {
	t         *testing.T
	label     string
	groupAddr string
	dir       string
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	db        *sql.DB
	stderr    *lockedBuffer
	waitOnce  sync.Once
	waitErr   error
	mu        sync.Mutex
	killed    bool
	uuid      string
}

func allocFreeAddrs(t *testing.T, n int) []string {
	t.Helper()
	lns := make([]net.Listener, n)
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range lns[:i] {
				_ = l.Close()
			}
			t.Fatalf("allocate free port: %v", err)
		}
		lns[i] = ln
	}
	out := make([]string, n)
	for i, ln := range lns {
		out[i] = ln.Addr().String()
		_ = ln.Close()
	}
	return out
}

func startGroupTestProc(t *testing.T, label, dir, groupAddr string) *groupTestProc {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestGroupNetHelperProcess$")
	cmd.Env = append(os.Environ(), "MKDD_GROUP_HELPER=1", "MKDD_GROUP_DIR="+dir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	lb := &lockedBuffer{}
	cmd.Stderr = lb
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper %s: %v", label, err)
	}
	addrCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if strings.HasPrefix(line, "WIRE ") {
				addrCh <- strings.TrimSpace(strings.TrimPrefix(line, "WIRE "))
				_, _ = io.Copy(io.Discard, stdout)
				return
			}
		}
		addrCh <- ""
	}()
	var wireAddr string
	select {
	case wireAddr = <-addrCh:
	case <-time.After(8 * time.Second):
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		t.Fatalf("helper %s did not report wire address; stderr=%s", label, lb.String())
	}
	if wireAddr == "" {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		t.Fatalf("helper %s exited before reporting wire address; stderr=%s", label, lb.String())
	}
	dsn := fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s&readTimeout=10s&writeTimeout=10s", wireAddr)
	sqlDB, err := sql.Open("mysql", dsn)
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("open sql for %s: %v", label, err)
	}
	sqlDB.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = sqlDB.PingContext(ctx)
	cancel()
	if err != nil {
		_ = sqlDB.Close()
		_ = cmd.Process.Kill()
		t.Fatalf("ping helper %s at %s: %v stderr=%s", label, wireAddr, err, lb.String())
	}
	p := &groupTestProc{t: t, label: label, groupAddr: groupAddr, dir: dir, cmd: cmd, stdin: stdin, db: sqlDB, stderr: lb}
	t.Logf("started helper %s pid=%d wire=%s group=%s dir=%s", label, cmd.Process.Pid, wireAddr, groupAddr, dir)
	t.Cleanup(func() { p.close() })
	return p
}

func (p *groupTestProc) wait() error {
	p.waitOnce.Do(func() {
		p.waitErr = p.cmd.Wait()
	})
	return p.waitErr
}

func (p *groupTestProc) errText() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stderr.String()
}

func (p *groupTestProc) execCtx(ctx context.Context, query string) error {
	_, err := p.db.ExecContext(ctx, query)
	return err
}

func (p *groupTestProc) mustExec(query string) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := p.execCtx(ctx, query); err != nil {
		p.t.Fatalf("%s exec %q: %v stderr=%s", p.label, query, err, p.errText())
	}
}

func (p *groupTestProc) queryRowScan(query string, dest ...any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	return p.db.QueryRowContext(ctx, query).Scan(dest...)
}

func (p *groupTestProc) queryInt(query string) (int64, error) {
	var v sql.NullInt64
	if err := p.queryRowScan(query, &v); err != nil {
		return 0, err
	}
	if !v.Valid {
		return 0, fmt.Errorf("NULL for %q", query)
	}
	return v.Int64, nil
}

func (p *groupTestProc) queryString(query string) (string, error) {
	var v sql.NullString
	if err := p.queryRowScan(query, &v); err != nil {
		return "", err
	}
	if !v.Valid {
		return "", nil
	}
	return v.String, nil
}

func (p *groupTestProc) serverUUID() string {
	p.t.Helper()
	u, err := p.queryString("SELECT @@server_uuid")
	if err != nil || u == "" {
		p.t.Fatalf("%s query server_uuid: %v (%q)", p.label, err, u)
	}
	return u
}

func (p *groupTestProc) configAndStart(group, seeds string, single bool) {
	p.t.Helper()
	if p.uuid == "" {
		p.uuid = p.serverUUID()
	}
	p.mustExec("INSTALL PLUGIN group_replication SONAME 'group_replication.so'")
	p.mustExec("SET GLOBAL group_replication_group_name='" + group + "'")
	p.mustExec("SET GLOBAL group_replication_local_address='" + p.groupAddr + "'")
	p.mustExec("SET GLOBAL group_replication_group_seeds='" + seeds + "'")
	if single {
		p.mustExec("SET GLOBAL group_replication_single_primary_mode=ON")
	} else {
		p.mustExec("SET GLOBAL group_replication_single_primary_mode=OFF")
	}
	p.mustExec("SET GLOBAL group_replication_member_expel_timeout=1")
	p.mustExec("START GROUP_REPLICATION")
}

func (p *groupTestProc) memberStateAndRole(uuid string) (string, string, error) {
	var state, role sql.NullString
	err := p.queryRowScan("SELECT MEMBER_STATE, MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_ID = '"+uuid+"'", &state, &role)
	return state.String, role.String, err
}

func (p *groupTestProc) waitOnline(uuid string, timeout time.Duration) {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		state, _, err := p.memberStateAndRole(uuid)
		if err == nil && state == "ONLINE" {
			return
		}
		if time.Now().After(deadline) {
			var rows any
			if rs, qerr := p.db.Query("SELECT MEMBER_ID, MEMBER_STATE, MEMBER_ROLE FROM performance_schema.replication_group_members"); qerr == nil {
				defer rs.Close()
				var out [][]any
				for rs.Next() {
					var a, b, c sql.NullString
					if rs.Scan(&a, &b, &c) == nil {
						out = append(out, []any{a.String, b.String, c.String})
					}
				}
				rows = out
			}
			p.t.Fatalf("%s member %s did not become ONLINE; members=%v err=%v stderr=%s", p.label, uuid, rows, err, p.errText())
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (p *groupTestProc) waitMemberCount(want int, timeout time.Duration) {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		n, err := p.queryInt("SELECT COUNT(*) FROM performance_schema.replication_group_members")
		if err == nil && n == int64(want) {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("%s member count did not reach %d (last=%d err=%v stderr=%s)", p.label, want, n, err, p.errText())
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func (p *groupTestProc) waitOnlineCount(want int, timeout time.Duration) {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		n, err := p.queryInt("SELECT COUNT(*) FROM performance_schema.replication_group_members WHERE MEMBER_STATE = 'ONLINE'")
		if err == nil && n == int64(want) {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("%s ONLINE count did not reach %d (last=%d err=%v stderr=%s)", p.label, want, n, err, p.errText())
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func (p *groupTestProc) waitRowCount(table string, want int64, timeout time.Duration) {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	var last int64
	var lastErr error
	for {
		n, err := p.queryInt("SELECT COUNT(*) FROM " + table)
		last, lastErr = n, err
		if err == nil && n == want {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("%s row count for %s did not reach %d (last=%d err=%v stderr=%s)", p.label, table, want, last, lastErr, p.errText())
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func (p *groupTestProc) kill() {
	p.t.Helper()
	p.mu.Lock()
	if p.killed {
		p.mu.Unlock()
		return
	}
	p.killed = true
	p.mu.Unlock()
	_ = p.db.Close()
	_ = p.cmd.Process.Kill()
	_ = p.wait()
}

func (p *groupTestProc) close() {
	p.mu.Lock()
	if p.killed {
		p.mu.Unlock()
		return
	}
	p.killed = true
	p.mu.Unlock()
	// Best-effort graceful leave; then terminate the helper.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = p.db.ExecContext(ctx, "STOP GROUP_REPLICATION")
	cancel()
	_ = p.db.Close()
	if p.stdin != nil {
		_, _ = p.stdin.Write([]byte("STOP\n"))
		_ = p.stdin.Close()
	}
	done := make(chan struct{})
	go func() {
		_ = p.wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		_ = p.cmd.Process.Kill()
		_ = p.wait()
	}
}

func waitForCond(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func TestGroupReplicationCrossProcessFailoverAndRecovery(t *testing.T) {
	group := "44444444-5555-6666-7777-888888888888"
	addrs := allocFreeAddrs(t, 3)
	seeds := strings.Join(addrs, ",")
	root := t.TempDir()
	procs := make([]*groupTestProc, 3)
	dirs := make([]string, 3)
	for i := 0; i < 3; i++ {
		dirs[i] = filepath.Join(root, fmt.Sprintf("m%d", i+1))
	}
	procs[0] = startGroupTestProc(t, "node1", dirs[0], addrs[0])
	procs[0].configAndStart(group, seeds, true)
	procs[0].waitOnline(procs[0].uuid, 8*time.Second)
	for i := 1; i < 3; i++ {
		procs[i] = startGroupTestProc(t, fmt.Sprintf("node%d", i+1), dirs[i], addrs[i])
		procs[i].configAndStart(group, seeds, true)
		procs[i].waitOnline(procs[i].uuid, 8*time.Second)
	}
	for _, p := range procs {
		p.waitMemberCount(3, 5*time.Second)
	}

	// Primary drives initial DDL/DML; secondaries reject writes with 1290.
	procs[0].mustExec("CREATE TABLE gr_t (id BIGINT PRIMARY KEY, v INT)")
	procs[0].mustExec("INSERT INTO gr_t VALUES (1, 10), (2, 20)")
	procs[1].waitRowCount("gr_t", 2, 5*time.Second)
	procs[2].waitRowCount("gr_t", 2, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := procs[1].execCtx(ctx, "INSERT INTO gr_t VALUES (3, 30)")
	cancel()
	if err == nil {
		t.Fatal("expected secondary write rejection")
	}
	if !strings.Contains(err.Error(), "super-read-only") {
		t.Fatalf("unexpected secondary write error: %v", err)
	}

	// Promote node2 via the Group Replication UDF across the network.
	var got int64
	if err := procs[0].queryRowScan("SELECT group_replication_set_as_primary('"+procs[1].uuid+"')", &got); err != nil || got != 0 {
		t.Fatalf("set_as_primary result=%d err=%v", got, err)
	}
	waitForCond(t, 5*time.Second, "node2 promoted", func() bool {
		role, err := procs[1].queryString("SELECT @@group_replication_member_role")
		return err == nil && role == "PRIMARY"
	})
	procs[1].mustExec("INSERT INTO gr_t VALUES (3, 30)")
	procs[0].waitRowCount("gr_t", 3, 5*time.Second)
	procs[2].waitRowCount("gr_t", 3, 5*time.Second)

	// Kill the current primary and wait for quorum election among survivors.
	procs[1].kill()
	var newPrimary, other *groupTestProc
	waitForCond(t, 10*time.Second, "survivor election", func() bool {
		for _, cand := range []*groupTestProc{procs[0], procs[2]} {
			role, err := cand.queryString("SELECT @@group_replication_member_role")
			if err != nil || role != "PRIMARY" {
				continue
			}
			otherCand := procs[0]
			if cand == procs[0] {
				otherCand = procs[2]
			}
			primary, err := otherCand.queryString("SELECT @@group_replication_primary_member")
			state, err2 := otherCand.queryString("SELECT @@group_replication_member_state")
			if err == nil && err2 == nil && primary == cand.uuid && state == "ONLINE" {
				newPrimary, other = cand, otherCand
				return true
			}
		}
		return false
	})
	newPrimary.mustExec("INSERT INTO gr_t VALUES (4, 40)")
	other.waitRowCount("gr_t", 4, 5*time.Second)

	waitForCond(t, 6*time.Second, "dead member marked UNREACHABLE", func() bool {
		state, _, err := other.memberStateAndRole(procs[1].uuid)
		return err == nil && state == "UNREACHABLE"
	})
	var topology, primaryID string
	waitForCond(t, 5*time.Second, "post-failover metadata convergence", func() bool {
		var topo, pid string
		if err := other.queryRowScan("SELECT topology_mode, primary_member_id FROM mysql_innodb_cluster_metadata.replicasets", &topo, &pid); err != nil {
			return false
		}
		topology, primaryID = topo, pid
		return topo == "single-primary" && pid == newPrimary.uuid
	})
	if topology != "single-primary" || primaryID != newPrimary.uuid {
		t.Fatalf("cluster metadata topology=%q primary=%q want single-primary/%s", topology, primaryID, newPrimary.uuid)
	}
	instances, err := other.queryInt("SELECT COUNT(*) FROM mysql_innodb_cluster_metadata.instances")
	if err != nil || instances != 3 {
		t.Fatalf("cluster metadata instances=%d err=%v", instances, err)
	}

	// Restart the killed member with the same data dir and verify recovery.
	procs[1] = startGroupTestProc(t, "node2-restart", dirs[1], addrs[1])
	procs[1].configAndStart(group, seeds, true)
	procs[1].waitOnline(procs[1].uuid, 8*time.Second)
	procs[1].waitRowCount("gr_t", 4, 8*time.Second)
	newPrimary.waitOnlineCount(3, 8*time.Second)
	newPrimary.waitMemberCount(3, 5*time.Second)
	newPrimary.mustExec("INSERT INTO gr_t VALUES (5, 50)")
	for _, p := range []*groupTestProc{procs[0], procs[1], procs[2]} {
		p.waitRowCount("gr_t", 5, 6*time.Second)
	}
}

func TestGroupReplicationCrossProcessMultiPrimaryConflict(t *testing.T) {
	group := "55555555-6666-7777-8888-999999999999"
	addrs := allocFreeAddrs(t, 3)
	seeds := strings.Join(addrs, ",")
	root := t.TempDir()
	procs := make([]*groupTestProc, 3)
	for i := 0; i < 3; i++ {
		procs[i] = startGroupTestProc(t, fmt.Sprintf("mp%d", i+1), filepath.Join(root, fmt.Sprintf("m%d", i+1)), addrs[i])
		if i == 0 {
			procs[i].configAndStart(group, seeds, false)
			procs[i].waitOnline(procs[i].uuid, 8*time.Second)
		} else {
			procs[i].configAndStart(group, seeds, false)
			procs[i].waitOnline(procs[i].uuid, 8*time.Second)
		}
	}
	for _, p := range procs {
		p.waitMemberCount(3, 5*time.Second)
	}
	procs[0].mustExec("CREATE TABLE mp_t (id BIGINT PRIMARY KEY, v INT)")
	for _, p := range procs[1:] {
		p.waitRowCount("mp_t", 0, 3*time.Second)
	}

	// Concurrent conflicting inserts from all three members: the group write
	// permit serializes them, so exactly one succeeds and all members converge.
	for id := 1; id <= 6; id++ {
		var wg sync.WaitGroup
		results := make([]error, len(procs))
		for i, p := range procs {
			wg.Add(1)
			go func(idx int, proc *groupTestProc) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
				defer cancel()
				results[idx] = proc.execCtx(ctx, fmt.Sprintf("INSERT INTO mp_t VALUES (%d, %d)", id, idx))
			}(i, p)
		}
		wg.Wait()
		ok := 0
		for _, err := range results {
			if err == nil {
				ok++
			}
		}
		if ok != 1 {
			t.Fatalf("conflicting insert id=%d successes=%d errs=%v", id, ok, results)
		}
	}
	for _, p := range procs {
		p.waitRowCount("mp_t", 6, 6*time.Second)
	}

	// Concurrent non-conflicting writes from all members all succeed.
	var wg sync.WaitGroup
	errs := make(chan error, 30)
	for i, p := range procs {
		base := 100 + i*10
		wg.Add(1)
		go func(proc *groupTestProc, start int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				err := proc.execCtx(ctx, fmt.Sprintf("INSERT INTO mp_t VALUES (%d, %d)", start+j, start+j))
				cancel()
				if err != nil {
					errs <- fmt.Errorf("member %s id %d: %w", proc.label, start+j, err)
				}
			}
		}(p, base)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("parallel insert failed: %v", err)
	}
	for _, p := range procs {
		p.waitRowCount("mp_t", 36, 8*time.Second)
	}
	var topology string
	if err := procs[0].queryRowScan("SELECT topology_mode FROM mysql_innodb_cluster_metadata.replicasets", &topology); err != nil {
		t.Fatalf("metadata topology: %v", err)
	}
	instances, qerr := procs[0].queryInt("SELECT COUNT(*) FROM mysql_innodb_cluster_metadata.instances")
	if qerr != nil || instances != 3 || topology != "multi-primary" {
		t.Fatalf("cluster metadata topology=%q instances=%d err=%v", topology, instances, qerr)
	}
}

func TestGroupReplicationCrossProcessQuorumLoss(t *testing.T) {
	group := "66666666-7777-8888-9999-aaaaaaaaaaaa"
	addrs := allocFreeAddrs(t, 3)
	seeds := strings.Join(addrs, ",")
	root := t.TempDir()
	procs := make([]*groupTestProc, 3)
	for i := 0; i < 3; i++ {
		procs[i] = startGroupTestProc(t, fmt.Sprintf("q%d", i+1), filepath.Join(root, fmt.Sprintf("m%d", i+1)), addrs[i])
		procs[i].configAndStart(group, seeds, true)
		procs[i].waitOnline(procs[i].uuid, 8*time.Second)
	}
	for _, p := range procs {
		p.waitMemberCount(3, 5*time.Second)
	}
	procs[0].mustExec("CREATE TABLE q_t (id BIGINT PRIMARY KEY, v INT)")
	procs[0].mustExec("INSERT INTO q_t VALUES (1, 1)")
	for _, p := range procs[1:] {
		p.waitRowCount("q_t", 1, 5*time.Second)
	}

	// Kill the primary and one follower: the lone survivor has no quorum.
	procs[0].kill()
	procs[1].kill()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := procs[2].execCtx(ctx, "INSERT INTO q_t VALUES (2, 2)")
	cancel()
	if err == nil {
		t.Fatal("expected no-quorum write rejection on lone survivor")
	}

	// Restart one killed member: 2/3 ONLINE restores quorum and elects a leader.
	procs[1] = startGroupTestProc(t, "q2-restart", filepath.Join(root, "m2"), addrs[1])
	procs[1].configAndStart(group, seeds, true)
	procs[1].waitOnline(procs[1].uuid, 8*time.Second)
	procs[2].waitOnline(procs[2].uuid, 5*time.Second)
	waitForCond(t, 10*time.Second, "quorum restored primary election", func() bool {
		for _, p := range []*groupTestProc{procs[1], procs[2]} {
			role, err := p.queryString("SELECT @@group_replication_member_role")
			if err != nil || role != "PRIMARY" {
				continue
			}
			primary, err := p.queryString("SELECT @@group_replication_primary_member")
			if err == nil && primary == p.uuid {
				return true
			}
		}
		return false
	})
	var primary, follower *groupTestProc
	for _, p := range []*groupTestProc{procs[1], procs[2]} {
		if role, err := p.queryString("SELECT @@group_replication_member_role"); err == nil && role == "PRIMARY" {
			primary = p
		} else {
			follower = p
		}
	}
	if primary == nil || follower == nil {
		t.Fatalf("failed to identify new primary after quorum restore")
	}
	primary.mustExec("INSERT INTO q_t VALUES (2, 2)")
	follower.waitRowCount("q_t", 2, 6*time.Second)
}
