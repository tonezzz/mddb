package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"mddb/internal/envconf"
)

// Durable spill for parked embedding jobs (MEM-2768).
//
// The embed queue and the parked list are in-memory: a restart — graceful
// or crashed — kept the documents but dropped every job still waiting for
// provider or queue room. Measured on idc03: a 1,239-document embed gap in
// infrastructure-ssot after the 2026-12-19 wedge restarts, each doc
// invisible to vector search until the daily reindex found it.
//
// embedSpill is an append-only JSONL file next to the database. park()
// appends each job as it is parked; releaseParked rewrites the file with
// the jobs still parked, so the file converges to the parked set. On
// startEmbeddingWorker the file is loaded back into parked, so jobs that
// outlived a restart resume instead of vanishing.
//
// Durability bar is process restart, not power loss: lines are written
// without fsync (page cache survives a mddbd restart; a fleet UPS covers
// the host). Duplicates are expected and harmless — a job can be spilled,
// released to the queue, processed, and still have its line until the
// next compaction — and processJob's content-hash check makes a replayed
// job a cheap no-op. A job superseded by a newer write of the same
// document is resolved by loading keep-last per (collection, docID).
//
// MDDB_EMBED_SPILL_FILE overrides the path (default: the database path +
// ".embed-queue"); "off" disables spilling.

// embedSpillMaxLoad caps how many spilled jobs one boot reloads, matching
// the park bound so a runaway file cannot expand parked past parkMax.
// (parkMax itself is enforced again when the jobs are re-parked.)

// embedSpill is the append handle plus the bookkeeping compaction needs.
type embedSpill struct {
	path string
	mu   sync.Mutex
	file *os.File
	// lines is how many job lines the file currently holds — including
	// stale ones awaiting compaction — so releaseParked can tell when the
	// file and the parked set have diverged.
	lines int
	// lastCompact throttles rewrites: stale lines cost a replayed no-op,
	// a rewrite of a large parked set costs real I/O.
	lastCompact time.Time
}

// spillCompactMinInterval is the minimum time between spill rewrites,
// unless the parked set emptied (then the file is truncated at once).
const spillCompactMinInterval = 5 * time.Minute

// spillCompactSlack is how many stale lines a rewrite must diverge by
// before it runs inside the interval — small divergences are not worth
// rewriting a large file for.
const spillCompactSlack = 4096

// spillPath resolves the spill file for a database path. "" disables.
func spillPath(dbPath string) string {
	raw := strings.TrimSpace(envconf.String("MDDB_EMBED_SPILL_FILE", ""))
	if strings.EqualFold(raw, "off") || strings.EqualFold(raw, "none") || strings.EqualFold(raw, "disabled") {
		return ""
	}
	if raw != "" {
		return raw
	}
	if dbPath == "" {
		return ""
	}
	return dbPath + ".embed-queue"
}

// openEmbedSpill opens (creating if needed) the spill file for appends.
// A missing parent directory is an error the caller logs and treats as
// spilling disabled — a read-only data dir must not stop the worker.
func openEmbedSpill(path string) (*embedSpill, error) {
	if path == "" {
		return nil, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	sp := &embedSpill{path: path, file: f}
	if n, err := sp.countLines(); err == nil {
		sp.lines = n
	}
	return sp, nil
}

// countLines is how many job lines the file holds, for the divergence
// check. A file that cannot be read counts as zero — compaction will
// rewrite it anyway.
func (sp *embedSpill) countLines() (int, error) {
	f, err := os.Open(sp.path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	n := 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			n++
		}
	}
	return n, sc.Err()
}

// append writes one job line. Write errors disable the spill rather than
// failing the park — an unspillable job degrades to the old in-memory
// behaviour, which is still correct, just not durable.
func (sp *embedSpill) append(job EmbeddingJob) {
	if sp == nil {
		return
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if sp.file == nil {
		return
	}
	line, err := json.Marshal(job)
	if err != nil {
		slog.Warn("embed spill: cannot marshal job; spilling disabled", "err", err)
		sp.disableLocked()
		return
	}
	if _, err := sp.file.Write(append(line, '\n')); err != nil {
		slog.Warn("embed spill: append failed; spilling disabled", "path", sp.path, "err", err)
		sp.disableLocked()
		return
	}
	sp.lines++
}

// disableLocked closes the append handle; the file stays for forensics.
func (sp *embedSpill) disableLocked() {
	_ = sp.file.Close()
	sp.file = nil
}

// load reads every spilled job back, deduplicated keep-last per
// (collection, docID) so a document written twice during an outage
// resumes with its newest content only. Corrupt lines are skipped and
// counted — a torn tail from a crash must not cost the rest of the file.
func (sp *embedSpill) load() (jobs []EmbeddingJob, dropped int) {
	if sp == nil {
		return nil, 0
	}
	f, err := os.Open(sp.path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("embed spill: cannot read; starting empty", "path", sp.path, "err", err)
		}
		return nil, 0
	}
	defer f.Close()

	byDoc := map[string]int{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var job EmbeddingJob
		if err := json.Unmarshal([]byte(line), &job); err != nil {
			dropped++
			continue
		}
		k := job.Collection + "\x00" + job.DocID
		if i, ok := byDoc[k]; ok {
			jobs[i] = job // keep-last: newest write wins
			continue
		}
		byDoc[k] = len(jobs)
		jobs = append(jobs, job)
	}
	if err := sc.Err(); err != nil {
		slog.Warn("embed spill: read stopped early", "path", sp.path, "err", err)
	}
	return jobs, dropped
}

// compact rewrites the file to hold exactly jobs, dropping every stale
// line. Runs under the caller's park lock discipline via sp.mu.
func (sp *embedSpill) compact(jobs []EmbeddingJob) error {
	if sp == nil {
		return nil
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	tmp := sp.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, job := range jobs {
		line, err := json.Marshal(job)
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		if _, err := w.Write(append(line, '\n')); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, sp.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	// Reopen the append handle on the new file.
	if sp.file != nil {
		_ = sp.file.Close()
	}
	sp.file, err = os.OpenFile(sp.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		slog.Warn("embed spill: reopen after compact failed; spilling disabled",
			"path", sp.path, "err", err)
		sp.file = nil
		return nil
	}
	sp.lines = len(jobs)
	sp.lastCompact = time.Now()
	return nil
}

// maybeCompact is called by releaseParked with the jobs still parked. It
// rewrites the spill when it has diverged enough to matter: always when
// the parked set emptied, otherwise once the stale-line count passes the
// slack or the interval elapsed.
func (sp *embedSpill) maybeCompact(still []EmbeddingJob) {
	if sp == nil {
		return
	}
	sp.mu.Lock()
	lines, last := sp.lines, sp.lastCompact
	sp.mu.Unlock()
	if lines == len(still) {
		return
	}
	if len(still) > 0 {
		stale := lines - len(still)
		if stale < spillCompactSlack && time.Since(last) < spillCompactMinInterval {
			return
		}
	}
	if err := sp.compact(still); err != nil {
		slog.Warn("embed spill: compact failed; stale lines remain until next try",
			"path", sp.path, "err", err)
	}
}

// String keeps fmt honest about the spill in logs.
func (sp *embedSpill) String() string {
	if sp == nil {
		return "<disabled>"
	}
	return fmt.Sprintf("%s (%d lines)", sp.path, sp.lines)
}
