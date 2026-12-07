// SPDX-FileCopyrightText: 2024 Sascha Brawer <sascha@brawer.ch>
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"log"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBuildInterwikiLinks(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	logger = log.New(&bytes.Buffer{}, "", log.Lshortfile)
	ctx := context.Background()
	client := &http.Client{Transport: &FakeWikiSite{}}
	dumps := filepath.Join("testdata", "dumps")
	sites, err := ReadWikiSites(client, dumps)
	if err != nil {
		t.Fatal(err)
	}

	site := sites.Sites["rmwiki"]
	s3 := NewFakeS3()
	if err := buildPageSignals(site, ctx, dumps, s3); err != nil {
		t.Fatal(err)
	}
	if err := buildInterwikiLinks(site, ctx, dumps, s3); err != nil {
		t.Fatal(err)
	}

	got, err := s3.ReadLines(site.S3Path("interwiki_links"))
	if err != nil {
		t.Fatal(err)
	}

	want := []string{
		"it.wikibooks.org	Categoria:Testi_in_romancio	Q5296",
		"rm.wikibooks.org	Main_Page/Rumantsch	Q5296",
		"www.wikidata.org	Wikidata:Accueil_principal	Q5296",
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// Since May 2026, the Wikimedia dumps for commonswiki and testcommonswiki
// do not contain any iwlinks file. Check that we do not fail in this case.
func TestProcessInterwikiLinks_MissingFile(t *testing.T) {
	var buf bytes.Buffer
	logger = log.New(&buf, "", 0)
	dumps := t.TempDir()
	site := &WikiSite{
		Key:        "testcommonswiki",
		Domain:     "test-commons.wikimedia.org",
		LastDumped: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
	}

	out := make(chan string, 10)
	if err := processInterwikiLinks(context.Background(), site, "B", dumps, out); err != nil {
		t.Fatal(err)
	}
	close(out)
	for line := range out {
		t.Errorf("unexpected output: %q", line)
	}

	wantLog := "missing iwlinks file: " + filepath.Join(
		dumps, "testcommonswiki", "20261201", "testcommonswiki-20261201-iwlinks.sql.gz")
	if got := strings.TrimSpace(buf.String()); got != wantLog {
		t.Errorf("got log %q, want %q", got, wantLog)
	}
}
