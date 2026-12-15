package peer

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestTopologyLegacyRowSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.db")
	store, err := openTopologyStore(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1750000123, 0)
	writeErr := store.applyLegacy(t.Context(), &Frame{Type: "PC19"}, at)
	if closeErr := store.Close(); writeErr != nil || closeErr != nil {
		t.Fatalf("write: %v, close: %v", writeErr, closeErr)
	}

	reopened, err := openTopologyStore(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})
	// Read after reopening through a second driver. An empty replacement
	// database would also open successfully and must fail this check.
	db := topologyTestDB(t, reopened)
	var total, matching int
	err = db.QueryRowContext(t.Context(), `select count(*), count(case when
		origin='PC19' and bitmap=0 and call='' and version='' and build='' and ip=''
		and updated_at=? then 1 end) from peer_nodes`, at.Unix()).Scan(&total, &matching)
	if err != nil || total != 1 || matching != 1 {
		t.Fatalf("reopened diagnostics: total=%d matching=%d error=%v", total, matching, err)
	}
}

func TestTopologyProjectionAtomicReplacementAndFailure(t *testing.T) {
	store, err := openTopologyStore(filepath.Join(t.TempDir(), "topology.db"), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now()
	snapshot := graphProjection{nodes: []projectionNode{{PC92Entry{Call: "N1NODE", Flags: 5}, true, now}},
		edges: []projectionEdge{{"N1NODE", PC92Entry{Call: "K1USER", Flags: 1}}}, at: now}
	if err = store.replaceProjection(context.Background(), snapshot); err != nil {
		t.Fatal(err)
	}
	// A duplicate primary key forces failure after DELETE and a successful first
	// INSERT. The transaction must preserve the entire prior subject population.
	snapshot.edges = append(snapshot.edges, snapshot.edges[0])
	if err = store.replaceProjection(context.Background(), snapshot); err == nil {
		t.Fatal("fixture failed to trigger transaction rollback")
	}
	var count int
	if err = topologyTestDB(t, store).QueryRowContext(t.Context(), `select count(*) from peer_pc92_typed_edges`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rollback count=%d err=%v", count, err)
	}
	snapshot.edges = nil
	if err = store.replaceProjection(context.Background(), snapshot); err != nil {
		t.Fatal(err)
	}
	if err = topologyTestDB(t, store).QueryRowContext(t.Context(), `select count(*) from peer_pc92_typed_edges`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("empty replacement count=%d err=%v", count, err)
	}
}
func TestTopologyProjectionDoesNotRestoreAuthority(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.db")
	store, err := openTopologyStore(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.replaceProjection(context.Background(), graphProjection{nodes: []projectionNode{{PC92Entry{Call: "N1NODE", Flags: 5}, true, time.Now()}}}); err != nil {
		t.Fatal(err)
	}
	store.Close()
	m := newProtocolTestManager(t)
	reopened, err := openTopologyStore(path, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	m.topology = reopened
	if m.protocol.graph.nodes.Len() != 0 || m.protocol.graph.freshness.Len() != 0 {
		t.Fatal("stored diagnostic rows became live authority")
	}
}
func TestTopologySchemaMigrationPreservesDiagnosticRows(t *testing.T) {
	store, err := openTopologyStore(filepath.Join(t.TempDir(), "old.db"), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err = topologyTestDB(t, store).ExecContext(t.Context(), `drop table peer_nodes;create table peer_nodes(origin text,call text);insert into peer_nodes values('PC19','N1OLD')`); err != nil {
		t.Fatal(err)
	}
	if err = ensurePeerNodesSchema(store.db); err != nil {
		t.Fatal(err)
	}
	var call string
	if err = topologyTestDB(t, store).QueryRowContext(t.Context(), `select call from peer_nodes where origin='PC19'`).Scan(&call); err != nil || call != "N1OLD" {
		t.Fatalf("migration lost old rows: %q %v", call, err)
	}
}
