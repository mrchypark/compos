package store

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
)

func TestEmbeddedRhizaThreePeersKeepWritingAfterOneStops(t *testing.T) {
	if os.Getenv("COMPOS_RELEASE_S3_ENDPOINT") == "" {
		t.Skip("set COMPOS_RELEASE_S3_ENDPOINT to a loopback Floci endpoint")
	}
	for _, policy := range []rhiza.ObjectStoreDurability{rhiza.ObjectStoreDurabilityAsync, rhiza.ObjectStoreDurabilityBeforeAck} {
		// The release gate reads recovery evidence on the parent test.
		evidence := func(format string, args ...any) {
			t.Logf(string(policy)+": "+format, args...)
		}
		t.Run(string(policy), func(t *testing.T) {
			testThreeVoterQuorum(t, policy, evidence)
		})
	}
}

func testThreeVoterQuorum(t *testing.T, policy rhiza.ObjectStoreDurability, evidence func(string, ...any)) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var archive rhiza.Config
	configureReleaseProvider(t, ctx, "s3", &archive)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "RHIZA_") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	const cluster = "compos-3peer"
	tokens := []string{"test-voter-token-1", "test-voter-token-2", "test-voter-token-3"}
	members := []rhiza.Member{
		{ID: "n1", URL: "http://127.0.0.1:19201"},
		{ID: "n2", URL: "http://127.0.0.1:19202"},
		{ID: "n3", URL: "http://127.0.0.1:19203"},
	}
	var sockets []net.PacketConn
	for i := range members {
		conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		sockets = append(sockets, conn)
		t.Cleanup(func() { _ = conn.Close() })
		members[i].PeerURL = "quic://" + conn.LocalAddr().String()
		members[i].PublicKey = rhiza.PeerPublicKey(cluster, string(members[i].ID), tokens[i])
	}
	raw, err := json.Marshal(members)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Setenv("RHIZA_CLUSTER_ID", cluster)
	t.Setenv("RHIZA_CLUSTER_MEMBERS", string(raw))
	t.Setenv("RHIZA_ADMIN_TOKEN", "test-peer-token")
	t.Setenv("RHIZA_OBJSTORE_PROVIDER", "s3")
	t.Setenv("RHIZA_OBJSTORE_ENDPOINT", archive.ObjStoreEndpoint)
	t.Setenv("RHIZA_OBJSTORE_BUCKET", archive.ObjStoreBucket)
	t.Setenv("RHIZA_OBJSTORE_REGION", archive.ObjStoreRegion)
	t.Setenv("RHIZA_OBJSTORE_ACCESS_KEY", archive.ObjStoreAccessKey)
	t.Setenv("RHIZA_OBJSTORE_SECRET_KEY", archive.ObjStoreSecretKey)
	t.Setenv("RHIZA_OBJSTORE_INSECURE", "true")
	// Mirror Compos's direct default explicitly: this test bypasses cmd/server.
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", string(policy))
	// Parse the shared process environment serially before starting voters.
	configs := make([]rhiza.Config, len(members))
	for i, m := range members {
		t.Setenv("RHIZA_NODE_ID", string(m.ID))
		t.Setenv("RHIZA_DATA_DIR", t.TempDir())
		t.Setenv("RHIZA_PEER_ADDR", sockets[i].LocalAddr().String())
		t.Setenv("RHIZA_PEER_TOKEN", tokens[i])
		c, err := managedruntime.AppConfigFromEnvironment()
		if err != nil {
			t.Fatal(err)
		}
		if c == nil || c.Local || len(c.Members) != 3 || c.PeerToken != tokens[i] || c.PeerAddr != sockets[i].LocalAddr().String() || c.ObjStoreEndpoint != archive.ObjStoreEndpoint || c.ObjStoreBucket != archive.ObjStoreBucket || c.ObjStoreDurability != policy {
			t.Fatal("unexpected direct voter configuration")
		}
		configs[i] = *c
	}
	for _, conn := range sockets {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	type result struct {
		index int
		store *Store
		err   error
	}
	opened := make(chan result, len(members))
	for index := range members {
		go func(index int) {
			s, err := OpenRhiza(ctx, configs[index])
			opened <- result{index: index, store: s, err: err}
		}(index)
	}
	stores := make([]*Store, len(members))
	stop := func(i int) {
		if s := stores[i]; s != nil {
			stores[i] = nil
			if err := s.Close(); err != nil {
				t.Errorf("close voter %d: %v", i, err)
			}
		}
	}
	defer func() {
		for i := range stores {
			stop(i)
		}
	}()
	var openErr error
	for range members {
		result := <-opened
		if result.err != nil {
			cancel()
			openErr = errors.Join(openErr, result.err)
		}
		stores[result.index] = result.store
	}
	if openErr != nil {
		t.Fatal(openErr)
	}
	for index, s := range stores {
		for !s.Ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("peer %d did not become ready: %v", index, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}

	insertWorkspace := func(s *Store, id string) error {
		return s.Exec(ctx, "cluster-"+id, `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES(?,?,?,1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`, id, id, id)
	}
	if err := insertWorkspace(stores[0], "before-stop"); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	raced := make(chan error, 2)
	for index := 0; index < 2; index++ {
		go func(index int) {
			<-start
			suffix := []string{"a", "b"}[index]
			raced <- stores[index].Exec(ctx, "cluster-race-"+suffix, `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES(?, 'same-key', ?, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`, "race-"+suffix, "race")
		}(index)
	}
	close(start)
	succeeded := 0
	for range 2 {
		if err := <-raced; err == nil {
			succeeded++
		}
	}
	var count int
	if err := stores[0].ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE key='same-key'`).Scan(&count); err != nil || succeeded != 1 || count != 1 {
		t.Fatalf("concurrent unique-key writes succeeded=%d count=%d err=%v", succeeded, count, err)
	}
	stop(2)
	if t.Failed() {
		return
	}
	for {
		probe, err := net.ListenPacket("udp", configs[2].PeerAddr)
		if err == nil {
			_ = probe.Close()
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("stopped peer did not release its QUIC port: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err := insertWorkspace(stores[1], "after-stop"); err != nil {
		t.Fatalf("two-peer quorum write failed: %v", err)
	}
	if err := stores[1].ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE id IN ('before-stop','after-stop')`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("committed workspace count=%d err=%v", count, err)
	}
	for {
		err := stores[0].ReadRow(ctx, ReadLocal, `SELECT COUNT(*) FROM workspaces WHERE id='after-stop'`).Scan(&count)
		if err == nil && count == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("surviving peer did not catch up before quorum loss: count=%d err=%v", count, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	lost := configs[2]
	lost.DataDir = t.TempDir()
	if unexpected, err := OpenRhiza(ctx, lost); !errors.Is(err, rhiza.ErrVoterStateLost) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		t.Fatalf("lost voter state must fail closed: %v", err)
	}
	stop(1)
	if t.Failed() {
		return
	}
	if err := stores[0].ReadRow(ctx, ReadLocal, `SELECT COUNT(*) FROM workspaces WHERE id='after-stop'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("surviving peer cannot read its local state: count=%d err=%v", count, err)
	}
	request := rhiza.ExecuteRequest{RequestID: "cluster-no-quorum", SQL: `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES('no-quorum','no-quorum','no-quorum',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`}
	writeCtx, writeCancel := context.WithTimeout(ctx, 5*time.Second)
	writeErr := stores[0].Exec(writeCtx, request.RequestID, request.SQL)
	writeCancel()
	if writeErr == nil {
		t.Fatal("write was acknowledged without quorum")
	}
	if !errors.Is(writeErr, rhiza.ErrCommitUnknown) && !errors.Is(writeErr, rhiza.ErrQuorumUnavailable) && !errors.Is(writeErr, context.DeadlineExceeded) {
		t.Fatalf("unexpected write result with only one of three voters: %v", writeErr)
	}
	readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
	readErr := stores[0].ReadRow(readCtx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces`).Scan(&count)
	readCancel()
	if !errors.Is(readErr, rhiza.ErrQuorumUnavailable) && !errors.Is(readErr, context.DeadlineExceeded) {
		t.Fatalf("unexpected linearizable read result with only one of three voters: %v", readErr)
	}
	evidence("without quorum: write=%v; linearizable read=%v", writeErr, readErr)
	recovered, err := OpenRhiza(ctx, configs[1])
	if err != nil {
		t.Fatalf("restore quorum with retained voter state: %v", err)
	}
	stores[1] = recovered
	for !recovered.Ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("recovered peer did not become ready: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	control := rhiza.ExecuteRequest{RequestID: "cluster-after-quorum", SQL: `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES('after-quorum','after-quorum','after-quorum',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`}
	if err := recovered.Exec(ctx, control.RequestID, control.SQL); err != nil {
		t.Fatalf("write after quorum recovery: %v", err)
	}
	if err := recovered.ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE id IN ('before-stop','after-stop','after-quorum')`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("acknowledged writes after quorum recovery: count=%d err=%v", count, err)
	}
	confirmed, err := recovered.rhiza.ResolveExecute(ctx, control)
	if err != nil || confirmed.State != rhiza.ResolveExecuteRetained || confirmed.Receipt == nil || confirmed.Receipt.Status != rhiza.MutationCommitted {
		t.Fatalf("resolve acknowledged control request: result=%+v err=%v", confirmed, err)
	}
	// ResolveExecute observes a retained receipt. Even a confirmed async
	// barrier does not prove that the archive contained this write at ACK.
	evidence("acknowledged control request resolved as committed; configured barrier=%s", confirmed.Durability)
	resolved, err := recovered.rhiza.ResolveExecute(ctx, request)
	if err != nil {
		t.Fatalf("resolve unacknowledged request after recovery: %v", err)
	}
	if err := recovered.ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE id='no-quorum'`).Scan(&count); err != nil {
		t.Fatalf("read resolved request after recovery: %v", err)
	}
	switch resolved.State {
	case rhiza.ResolveExecuteRetained:
		if resolved.Receipt == nil {
			t.Fatal("retained request has no receipt")
		}
		switch resolved.Receipt.Status {
		case rhiza.MutationCommitted:
			if count != 1 {
				t.Fatalf("resolved committed request has %d rows", count)
			}
		case rhiza.MutationRejected:
			if count != 0 {
				t.Fatalf("resolved rejected request has %d rows", count)
			}
		default:
			t.Fatalf("unexpected resolved receipt: %+v", resolved.Receipt)
		}
		evidence("unacknowledged quorum-loss request resolved: state=%s status=%s durability=%s rows=%d", resolved.State, resolved.Receipt.Status, resolved.Durability, count)
	case rhiza.ResolveExecuteUnknownOrExpired:
		evidence("quorum-loss request remains unknown or expired; observed rows=%d", count)
	default:
		t.Fatalf("unexpected resolution: %+v", resolved)
	}
	restarted, err := OpenRhiza(ctx, configs[2])
	if err != nil {
		t.Fatalf("restart stopped peer: %v", err)
	}
	stores[2] = restarted
	for {
		err = restarted.ReadRow(ctx, ReadLocal, `SELECT COUNT(*) FROM workspaces WHERE id IN ('before-stop','after-stop') OR key='same-key'`).Scan(&count)
		if err == nil && count == 3 && restarted.Ready() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("restarted peer did not catch up: count=%d err=%v", count, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err := insertWorkspace(restarted, "after-restart"); err != nil {
		t.Fatalf("restarted peer write failed: %v", err)
	}
	if err := stores[0].ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE id='after-restart'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("restarted peer write did not replicate: count=%d err=%v", count, err)
	}
	t.Log("embedded Rhiza serialized competing writes, survived one stopped node, rejected lost voter state, restarted with retained state, and accepted a post-recovery write")
}
