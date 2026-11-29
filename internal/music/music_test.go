package music

import (
	"context"
	"encoding/json"
	"net/url"
	"path/filepath"
	"time"
	"strings"
	"testing"

	"github.com/gotd/td/tg"

	"teledrive/internal/db"
)

func TestIsMusicURL(t *testing.T) {
	music := []string{
		"https://open.spotify.com/track/abc",
		"https://deezer.com/track/123",
		"https://www.deezer.com/album/1",
		"https://tidal.com/browse/album/42",
		"https://music.apple.com/us/album/x/123",
		"https://itunes.apple.com/us/album/x/123",
		"https://music.youtube.com/watch?v=x",
		"https://soundcloud.com/artist/track",
	}
	for _, raw := range music {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse %s: %v", raw, err)
		}
		if !IsMusicURL(u) {
			t.Errorf("IsMusicURL(%s) = false, want true", raw)
		}
	}

	notMusic := []string{
		"https://youtube.com/watch?v=x",
		"https://example.com/track/1",
		"https://notspotify.com/track",
	}
	for _, raw := range notMusic {
		u, _ := url.Parse(raw)
		if IsMusicURL(u) {
			t.Errorf("IsMusicURL(%s) = true, want false", raw)
		}
	}
}

func TestExtractURLs(t *testing.T) {
	text := "check this https://open.spotify.com/track/abc?si=1, and " +
		"also https://example.com/nope plus " +
		"https://www.deezer.com/track/9. " +
		"dupe: https://open.spotify.com/track/abc?si=1"
	got := ExtractURLs(text)
	if len(got) != 2 {
		t.Fatalf("ExtractURLs returned %d URLs %v, want 2", len(got), got)
	}
	if got[0] != "https://open.spotify.com/track/abc?si=1" {
		t.Errorf("got[0] = %q (trailing punctuation should be trimmed)", got[0])
	}
	if got[1] != "https://www.deezer.com/track/9" {
		t.Errorf("got[1] = %q", got[1])
	}
}

func TestExtractURLsEmpty(t *testing.T) {
	for _, text := range []string{"", "no links here", "https://example.com"} {
		if got := ExtractURLs(text); len(got) != 0 {
			t.Errorf("ExtractURLs(%q) = %v, want none", text, got)
		}
	}
}

func TestSafeFSName(t *testing.T) {
	cases := map[string]string{
		"AC/DC":            "ACDC",
		"  spaced  ":       "spaced",
		"Lil Nas X":        "Lil Nas X",
		"Tiesto (Live)":    "Tiesto (Live)",
		"a\nb":             "a b",
		"日本語":              "日本語",
		"":                 "",
		"a:b\\c*d?e\"f<g>": "abcdefg",
		// Punctuation that is legal in a name must survive: dropping it turned
		// "Earth, Wind & Fire" into "Earth Wind  Fire".
		"Earth, Wind & Fire": "Earth, Wind & Fire",
		"AC/DC & Co":         "ACDC & Co",
		// A trailing dot/space is not addressable on Windows.
		"Name. ": "Name",
	}
	for in, want := range cases {
		if got := safeFSName(in); got != want {
			t.Errorf("safeFSName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLastLineJSON(t *testing.T) {
	out := []byte("log line\n{\"ok\":true}\nmore noise\n{\"ok\":false,\"error\":\"x\"}\n")
	got := lastLineJSON(out)
	if string(got) != `{"ok":false,"error":"x"}` {
		t.Errorf("lastLineJSON = %s", got)
	}
	if lastLineJSON([]byte("nothing json here")) != nil {
		t.Error("expected nil for non-JSON output")
	}
}

func TestChatAllowed(t *testing.T) {
	msg := &tg.Message{PeerID: &tg.PeerChannel{ChannelID: 12345}}

	all := &Watcher{}
	if !all.chatAllowed(msg) {
		t.Error("empty whitelist must accept every chat")
	}
	limited := &Watcher{cfg: Config{AutoChats: []int64{-10012345, 777}}}
	if !limited.chatAllowed(msg) {
		t.Error("-100 Bot-API id must match")
	}
	limited2 := &Watcher{cfg: Config{AutoChats: []int64{12345}}}
	if !limited2.chatAllowed(msg) {
		t.Error("raw channel id must match")
	}
	denied := &Watcher{cfg: Config{AutoChats: []int64{999}}}
	if denied.chatAllowed(msg) {
		t.Error("non-whitelisted chat must be rejected")
	}
}

func TestEngineResultParsing(t *testing.T) {
	line := []byte(`{"ok":true,"source":"qobuz","name_hint":"A - B","tags":{"artist":"A","album":"Z","title":"B"},"track_count":1,"tracks":[{"path":"/tmp/a.flac","mime":"audio/flac","size":10}]}`)
	var res engineResult
	if err := json.Unmarshal(line, &res); err != nil {
		t.Fatal(err)
	}
	artist, album, title := stringsFromTags(res.Tags)
	if artist != "A" || album != "Z" || title != "B" {
		t.Fatalf("tags parsed as %q/%q/%q", artist, album, title)
	}
	if !res.OK || len(res.Tracks) != 1 || res.Tracks[0].Mime != "audio/flac" {
		t.Fatalf("tracks parsed wrong: %+v", res.Tracks)
	}
}

func TestStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := EnsureSchema(database); err != nil {
		t.Fatal(err)
	}
	s := NewStore(database)
	ctx := context.Background()

	job, err := s.CreateJob(ctx, "https://open.spotify.com/track/x", "web")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "queued" {
		t.Fatalf("status = %q, want queued", job.Status)
	}
	// Dedupe: same URL returns the same in-flight job.
	dup, err := s.CreateJob(ctx, "https://open.spotify.com/track/x", "telegram")
	if err != nil || dup.ID != job.ID {
		t.Fatalf("dedupe failed: %+v err=%v", dup, err)
	}

	claimed, err := s.ClaimNext(ctx)
	if err != nil || claimed == nil || claimed.ID != job.ID {
		t.Fatalf("ClaimNext = %+v err=%v", claimed, err)
	}
	if again, _ := s.ClaimNext(ctx); again != nil {
		t.Fatalf("second claim returned %+v, want nil", again)
	}

	if err := s.SetIdentity(ctx, job.ID, "Title", "Artist", "Album"); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(ctx, job.ID, "done", "", 2, 1234, []string{"f1", "f2"}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Title != "Title" || got.Artist != "Artist" || got.Album != "Album" {
		t.Errorf("identity = %q/%q/%q", got.Title, got.Artist, got.Album)
	}
	if len(got.TrackIDs) != 2 || got.TrackIDs[0] != "f1" {
		t.Errorf("track ids = %v (rowToJob scan arity)", got.TrackIDs)
	}
	if got.TrackCount != 2 || got.Bytes != 1234 || got.Status != "done" {
		t.Errorf("fields = %+v", got)
	}

	jobs, err := s.ListJobs(ctx, 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ListJobs = %d err=%v", len(jobs), err)
	}
	stats, err := s.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Done != 1 || stats.BytesAll != 1234 {
		t.Errorf("stats = %+v", stats)
	}

	// Persisted autowatch toggle.
	if s.AutoWatchPersistent() != -1 {
		t.Error("autowatch should be unset initially")
	}
	if err := s.SetAutoWatchPersistent(false); err != nil {
		t.Fatal(err)
	}
	if s.AutoWatchPersistent() != 0 {
		t.Error("autowatch should persist as 0")
	}
}

func TestSubmitValidation(t *testing.T) {
	w := &Worker{cfg: Config{}}
	ctx := context.Background()
	for _, bad := range []string{"not a url", "ftp://x.com/a", "https://example.com/song"} {
		if _, err := w.Submit(ctx, bad, "web"); err == nil || !strings.Contains(err.Error(), "not a supported music URL") {
			t.Errorf("Submit(%q) err = %v, want unsupported", bad, err)
		}
	}
}

func TestPostponeWaitsForTelegram(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := EnsureSchema(database); err != nil {
		t.Fatal(err)
	}
	s := NewStore(database)
	ctx := context.Background()

	job, err := s.CreateJob(ctx, "https://open.spotify.com/track/y", "telegram")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Postpone(ctx, job.ID, time.Hour, "waiting for a linked Telegram account"); err != nil {
		t.Fatal(err)
	}
	// Not claimable while postponed.
	if got, err := s.ClaimNext(ctx); err != nil || got != nil {
		t.Fatalf("ClaimNext while postponed = %+v err=%v, want nil", got, err)
	}
	// Still deduped: the operator re-sending the link must not queue twice.
	dup, err := s.CreateJob(ctx, "https://open.spotify.com/track/y", "telegram")
	if err != nil || dup.ID != job.ID {
		t.Fatalf("dedupe after postpone failed: %+v err=%v", dup, err)
	}
	// A past deadline is claimable again.
	if err := s.Postpone(ctx, job.ID, -time.Minute, "retry"); err != nil {
		t.Fatal(err)
	}
	got, err := s.ClaimNext(ctx)
	if err != nil || got == nil || got.ID != job.ID {
		t.Fatalf("ClaimNext after deadline = %+v err=%v", got, err)
	}
	if got.Status != "resolving" {
		t.Errorf("claimed status = %q", got.Status)
	}
}

func TestEnsureSchemaUpgrade(t *testing.T) {
	dir := t.TempDir()
	database, err := db.Open(filepath.Join(dir, "old.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	// Simulate a pre-next_attempt_at installation.
	if _, err := database.Exec(`CREATE TABLE music_jobs (
		id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT NOT NULL,
		source TEXT NOT NULL DEFAULT 'web', status TEXT NOT NULL DEFAULT 'queued',
		error TEXT NOT NULL DEFAULT '', track_count INTEGER NOT NULL DEFAULT 0,
		bytes INTEGER NOT NULL DEFAULT 0, artist TEXT NOT NULL DEFAULT '',
		album TEXT NOT NULL DEFAULT '', title TEXT NOT NULL DEFAULT '',
		track_ids TEXT NOT NULL DEFAULT '', files_json TEXT NOT NULL DEFAULT '',
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME DEFAULT CURRENT_TIMESTAMP)`); err != nil {
		t.Fatal(err)
	}
	if err := EnsureSchema(database); err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	if err := EnsureSchema(database); err != nil {
		t.Fatalf("second EnsureSchema must be idempotent: %v", err)
	}
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('music_jobs') WHERE name='next_attempt_at'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Errorf("next_attempt_at columns = %d, want 1", count)
	}
}

// A private-chat message (UpdateShortMessage) is how most people share a link.
// gotd converts these on its dispatcher path, but the handler is also reached
// with the raw short update; missing that branch made the autopilot report
// "on" in the dashboard while never enqueuing anything.
func TestMessagesOfShortUpdates(t *testing.T) {
	private := &tg.UpdateShortMessage{ID: 1, UserID: 42,
		Message: "https://open.spotify.com/track/abc"}
	if got := messagesOf(private); len(got) != 1 || got[0].Message != private.Message {
		t.Fatalf("UpdateShortMessage not surfaced: %+v", got)
	}
	if _, ok := messagesOf(private)[0].PeerID.(*tg.PeerUser); !ok {
		t.Fatalf("peer lost: %+v", messagesOf(private)[0].PeerID)
	}

	group := &tg.UpdateShortChatMessage{ID: 2, ChatID: 99, FromID: 7,
		Message: "https://tidal.com/browse/album/42"}
	if got := messagesOf(group); len(got) != 1 || got[0].Message != group.Message {
		t.Fatalf("UpdateShortChatMessage not surfaced: %+v", got)
	}

	// The batch form still works.
	batch := &tg.Updates{Updates: []tg.UpdateClass{
		&tg.UpdateNewChannelMessage{Message: &tg.Message{ID: 3, Message: "https://deezer.com/track/1"}},
	}}
	if got := messagesOf(batch); len(got) != 1 {
		t.Fatalf("Updates batch = %d messages, want 1", len(got))
	}

	// A service message carries no text and must not add an empty entry.
	svc := &tg.Updates{Updates: []tg.UpdateClass{
		&tg.UpdateNewMessage{Message: &tg.MessageService{ID: 4}},
	}}
	if got := messagesOf(svc); len(got) != 0 {
		t.Fatalf("service message surfaced as %+v", got)
	}
}

// The engine tags with "performer" (mapped to ARTIST/TPE1). Reading "artist"
// first meant a provider that only set performer lost the artist.
func TestStringsFromTagsPerformerFirst(t *testing.T) {
	raw := json.RawMessage(`{"performer":"Raim Laode","album":"X","title":"iqro'"}`)
	artist, album, title := stringsFromTags(raw)
	if artist != "Raim Laode" || album != "X" || title != "iqro'" {
		t.Fatalf("got %q/%q/%q", artist, album, title)
	}
	// albumartist wins for the folder; a guest credit is dropped from performer.
	if got := artistFolderName(json.RawMessage(`{"performer":"Ravyn Lenae, Rex Orange County","albumartist":"Ravyn Lenae"}`)); got != "Ravyn Lenae" {
		t.Fatalf("albumartist folder = %q", got)
	}
	if got := artistFolderName(json.RawMessage(`{"performer":"A feat. B"}`)); got != "A" {
		t.Fatalf("feat. folder = %q, want A", got)
	}
	// A band name keeps its punctuation: splitting on ',' or '&' here would
	// file "Earth, Wind & Fire" under "Earth".
	if got := artistFolderName(json.RawMessage(`{"performer":"Earth, Wind & Fire"}`)); got != "Earth, Wind & Fire" {
		t.Fatalf("band folder = %q", got)
	}
}

// A music host serves songs, albums, playlists and artist profiles on one
// domain. Submitting an artist page made the engine return the page's cover
// artwork, which was uploaded as a short ".mp3" and marked successful.
func TestIsTrackPage(t *testing.T) {
	tracks := []string{
		"https://open.spotify.com/track/abc",
		"https://tidal.com/browse/track/42",
		"https://music.youtube.com/watch?v=abc",
		"https://music.apple.com/us/album/x/1?i=2",
	}
	for _, raw := range tracks {
		u, _ := url.Parse(raw)
		if !isTrackPage(u) {
			t.Errorf("isTrackPage(%s) = false, want true", raw)
		}
	}
	notTracks := []string{
		"https://open.spotify.com/artist/abc",
		"https://open.spotify.com/channel/x",
		"https://tidal.com/browse/artist/42",
		"https://music.youtube.com/channel/UCabc",
		"https://music.youtube.com/browse/UCabc",
		"https://open.spotify.com/",
	}
	for _, raw := range notTracks {
		u, _ := url.Parse(raw)
		if isTrackPage(u) {
			t.Errorf("isTrackPage(%s) = true, want false", raw)
		}
	}
	// Auto-watch must not enqueue an artist page found in a chat either.
	if got := ExtractURLs("look https://open.spotify.com/artist/x"); len(got) != 0 {
		t.Errorf("extracted an artist page: %v", got)
	}
	if got := ExtractURLs("song https://open.spotify.com/track/x"); len(got) != 1 {
		t.Errorf("missed a track link: %v", got)
	}
}

// The 24/7 claim only holds if an instance builds a library from what the
// account already has. This covers the sweep's contract: dedupe within a run,
// skip what is already backed up, and ignore non-track pages.
func TestDiscoverySweep(t *testing.T) {
	database, err := db.Open(filepath.Join(t.TempDir(), "d.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := EnsureSchema(database); err != nil {
		t.Fatal(err)
	}
	store := NewStore(database)

	var got []string
	cfg := Config{SweepOnStart: true, SweepPerChat: 10}
	d := NewDiscovery(cfg,
		func(ctx context.Context, per int) (<-chan string, error) {
			out := make(chan string, 8)
			out <- "listen https://open.spotify.com/track/aaa"
			out <- "again https://open.spotify.com/track/aaa"        // duplicate
			out <- "artist https://open.spotify.com/artist/bbb"       // not a track
			out <- "album https://tidal.com/browse/album/ccc"         // playlist: allowed
			out <- "done https://open.spotify.com/track/ddd"
			close(out)
			return out, nil
		},
		func(ctx context.Context, u string) bool { return store.IsBackedUp(ctx, u) },
		func(ctx context.Context, u, src string) error {
			got = append(got, u)
			return nil
		})
	d.sweep(context.Background())

	want := []string{
		"https://open.spotify.com/track/aaa",
		"https://tidal.com/browse/album/ccc",
		"https://open.spotify.com/track/ddd",
	}
	if len(got) != len(want) {
		t.Fatalf("queued %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("queued %v, want %v", got, want)
		}
	}

	// A URL recorded as backed up must be skipped on the next sweep.
	if err := store.MarkBackedUp(context.Background(), want[0]); err != nil {
		t.Fatal(err)
	}
	got = nil
	d2 := NewDiscovery(cfg, d.history,
		func(ctx context.Context, u string) bool { return store.IsBackedUp(ctx, u) },
		func(ctx context.Context, u, src string) error { got = append(got, u); return nil })
	d2.sweep(context.Background())
	if len(got) != 2 || got[0] != want[1] {
		t.Fatalf("second sweep queued %v, want the two not-yet-backed-up", got)
	}
	if n := store.BackedUpCount(context.Background()); n != 1 {
		t.Fatalf("backed up count = %d, want 1", n)
	}
}

// The same song reaches the queue from charts, albums and playlists under
// different URLs; the song key collapses them so it is fetched once.
func TestSongKeyDedupe(t *testing.T) {
	a := NormalizeSongKey("The Weeknd", "Blinding Lights")
	b := NormalizeSongKey("the weeknd", "Blinding Lights (Official Audio)")
	if a == "" || a != b {
		t.Fatalf("keys differ: %q vs %q", a, b)
	}
	if NormalizeSongKey("A", "") != "" {
		t.Fatal("empty title must give empty key")
	}
	database, err := db.Open(filepath.Join(t.TempDir(), "k.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := EnsureSchema(database); err != nil {
		t.Fatal(err)
	}
	s := NewStore(database)
	ctx := context.Background()
	if s.IsTrackSeen(ctx, "", a, "") {
		t.Fatal("seen before marking")
	}
	if err := s.MarkTrackSeen(ctx, a, "usug11904206", "", "done"); err != nil {
		t.Fatal(err)
	}
	if !s.IsTrackSeen(ctx, "", b, "") || !s.IsTrackSeen(ctx, "", "", "USUG11904206") {
		t.Fatal("song key / ISRC lookup failed")
	}
}
