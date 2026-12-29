/* SPDX-License-Identifier: BSD-2-Clause */
/* Copyright (c) 2026 David Walther */
/*
 * ytran - YouTube transcript fetcher and summarizer
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <time.h>
#include <unistd.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <curl/curl.h>
#include <sqlite3.h>
#include <cjson/cJSON.h>
#include <errno.h>
#include "ytran_conf.h"

/* ── Types ── */

typedef struct {
	char *data;
	size_t len;
	size_t cap;
} Buf;

enum { RESULT_OK = 0, RESULT_TRANSIENT = 1, RESULT_PERMANENT = 2, RESULT_CREDITS = 3,
       RESULT_TIMEOUT = 4 };

#define TIMEOUT_BACKOFF_CAP 15
#define TIMEOUT_GIVE_UP_AFTER 4

typedef struct {
	char **ids;
	int *timeouts;   /* parallel: consecutive timeouts for each id */
	int count, cap;
} VideoQueue;

typedef struct {
	int delay, ceiling_fails;
	int min_delay, max_delay, initial_delay;
	int backoff_mult, decrease;
} Backoff;

/* ── Model configuration (ytran.conf, see ytran.conf(5); struct model_config is in ytran_conf.h) ── */

static struct ytran_conf conf;             /* what ytran.conf says */
static struct model_config *models = NULL;  /* conf.models, once the file is read */
static bool conf_loaded = false;

/* Compiled fallback pricing — used when model not found in config file.
   ($/MTok): input, cache_write, cache_read, output */
static const struct { const char *model; double pi, pcw, pcr, po; } builtin_pricing[] = {
	{"deepseek-v4-pro",   0.55, 0.55, 0.14, 2.19},
	{"deepseek-v4-flash", 0.27, 0.27, 0.07, 1.10},
	{"claude-opus-4-8",   5.0, 6.25, 0.50, 25.0},
	{"claude-opus-4-6",   5.0, 6.25, 0.50, 25.0},
	{"claude-sonnet-4-6", 3.0, 3.75, 0.30, 15.0},
	{"claude-haiku-4-5",  1.0, 1.25, 0.10,  5.0},
	{"claude-fable-5",    5.0, 6.25, 0.50, 25.0},
	{NULL, 0, 0, 0, 0}
};

/* ── Globals ── */

static double total_cost;
static double g_last_cost;  /* cost of most recent API call */
static char *transcript_api_key;
static char *anthropic_api_key;
static char *deepseek_api_key;
static const char *api_key_file = NULL;     /* --api-key CLI flag */
static bool model_from_cli = false;
static bool api_key_from_cli = false;
static int quiet = 0;
static const char *model = "claude-sonnet-4-6";

/* ── Buffer ── */

static void buf_init(Buf *b) { memset(b, 0, sizeof(*b)); }

static void buf_append(Buf *b, const char *s, size_t n)
{
	if (b->len + n + 1 > b->cap) {
		b->cap = (b->len + n + 1) * 2;
		if (b->cap < 4096) b->cap = 4096;
		b->data = realloc(b->data, b->cap);
	}
	memcpy(b->data + b->len, s, n);
	b->len += n;
	b->data[b->len] = '\0';
}

static void buf_free(Buf *b) { free(b->data); memset(b, 0, sizeof(*b)); }

/* ── String helpers ── */

/* Strip invalid UTF-8 sequences (surrogates, overlong, truncated) in place. */
static void sanitize_utf8(char *s)
{
	unsigned char *r = (unsigned char *)s, *w = (unsigned char *)s;
	while (*r) {
		if (r[0] < 0x80) {
			*w++ = *r++;
		} else if ((r[0] & 0xE0) == 0xC0 && (r[1] & 0xC0) == 0x80) {
			unsigned cp = ((r[0] & 0x1F) << 6) | (r[1] & 0x3F);
			if (cp >= 0x80) { *w++ = *r++; *w++ = *r++; }
			else r += 2; /* overlong */
		} else if ((r[0] & 0xF0) == 0xE0 && (r[1] & 0xC0) == 0x80 &&
		           (r[2] & 0xC0) == 0x80) {
			unsigned cp = ((r[0] & 0x0F) << 12) | ((r[1] & 0x3F) << 6) |
			              (r[2] & 0x3F);
			if (cp >= 0x0800 && (cp < 0xD800 || cp > 0xDFFF)) {
				*w++ = *r++; *w++ = *r++; *w++ = *r++;
			} else r += 3; /* surrogate or overlong */
		} else if ((r[0] & 0xF8) == 0xF0 && (r[1] & 0xC0) == 0x80 &&
		           (r[2] & 0xC0) == 0x80 && (r[3] & 0xC0) == 0x80) {
			unsigned cp = ((r[0] & 0x07) << 18) | ((r[1] & 0x3F) << 12) |
			              ((r[2] & 0x3F) << 6) | (r[3] & 0x3F);
			if (cp >= 0x10000 && cp <= 0x10FFFF) {
				*w++ = *r++; *w++ = *r++; *w++ = *r++; *w++ = *r++;
			} else r += 4;
		} else {
			r++; /* invalid lead byte, skip */
		}
	}
	*w = '\0';
}

/* Return malloc'd string between two markers, or NULL. */
static char *find_between(const char *hay, const char *before, const char *after)
{
	const char *s = strstr(hay, before);
	if (!s) return NULL;
	s += strlen(before);
	const char *e = strstr(s, after);
	if (!e) return NULL;
	return strndup(s, e - s);
}

static void html_decode_inplace(char *s)
{
	static const struct { const char *ent; char ch; int len; } ents[] = {
		{"&amp;",  '&', 5}, {"&lt;",   '<', 4}, {"&gt;",   '>', 4},
		{"&quot;", '"', 6}, {"&#39;",  '\'', 5}, {"&apos;", '\'', 6},
	};
	char *r = s, *w = s;
	while (*r) {
		if (*r == '&') {
			bool found = false;
			for (int i = 0; i < (int)(sizeof(ents)/sizeof(ents[0])); i++)
				if (strncmp(r, ents[i].ent, ents[i].len) == 0) {
					*w++ = ents[i].ch;
					r += ents[i].len;
					found = true;
					break;
				}
			if (!found) *w++ = *r++;
		} else {
			*w++ = *r++;
		}
	}
	*w = '\0';
}

/* Strip " - YouTube" suffix in place. */
static void strip_yt_suffix(char *s)
{
	size_t len = strlen(s);
	const char *suf = " - YouTube";
	size_t slen = strlen(suf);
	if (len >= slen && strcmp(s + len - slen, suf) == 0)
		s[len - slen] = '\0';
}

/* ── File I/O ── */

static char *read_file_trimmed(const char *path)
{
	FILE *f = fopen(path, "r");
	if (!f) return NULL;
	fseek(f, 0, SEEK_END);
	long len = ftell(f);
	fseek(f, 0, SEEK_SET);
	char *s = malloc(len + 1);
	len = fread(s, 1, len, f);
	fclose(f);
	while (len > 0 && (s[len-1] == '\n' || s[len-1] == '\r' || s[len-1] == ' '))
		len--;
	s[len] = '\0';
	return s;
}

static char *xdg_data_home(void)
{
	const char *env = getenv("XDG_DATA_HOME");
	if (env && env[0] == '/') return strdup(env);  /* XDG: a relative path is ignored */
	char *path = NULL;
	if (asprintf(&path, "%s/.local/share", getenv("HOME")) < 0) return NULL;
	return path;
}

/* ── Per-request error state ── */
static char g_last_http_error[64];   /* empty if OK, else error description */
static long g_last_http_code = 0;    /* HTTP status from last request */
static char g_last_http_detail[256]; /* full error: "HTTP 429: Too Many Requests" */
static volatile sig_atomic_t g_interrupted = 0;

static void sigint_handler(int sig) { (void)sig; g_interrupted = 1; }

/* ── HTTP ── */

static size_t curl_write_cb(void *ptr, size_t size, size_t nmemb, void *ud)
{
	Buf *b = ud;
	buf_append(b, ptr, size * nmemb);
	return size * nmemb;
}

static char *http_fetch(const char *url, const char *post_body,
                        struct curl_slist *headers, long timeout)
{
	CURL *c = curl_easy_init();
	Buf resp;
	buf_init(&resp);

	curl_easy_setopt(c, CURLOPT_URL, url);
	curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, curl_write_cb);
	curl_easy_setopt(c, CURLOPT_WRITEDATA, &resp);
	curl_easy_setopt(c, CURLOPT_TIMEOUT, timeout);
	curl_easy_setopt(c, CURLOPT_USERAGENT,
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36");
	if (headers)
		curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
	if (post_body)
		curl_easy_setopt(c, CURLOPT_POSTFIELDS, post_body);

	CURLcode res = curl_easy_perform(c);
	long code = 0;
	curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &code);
	curl_easy_cleanup(c);
	g_last_http_code = code;
	g_last_http_detail[0] = '\0';

	if (res != CURLE_OK) {
		snprintf(g_last_http_detail, sizeof(g_last_http_detail),
			"curl: %s", curl_easy_strerror(res));
		snprintf(g_last_http_error, sizeof(g_last_http_error),
			"%s", curl_easy_strerror(res));
		buf_free(&resp);
		return NULL;
	}
	if (code >= 400) {
		/* Try to extract JSON error message for detail capture */
		const char *errmsg = NULL;
		if (resp.data) {
			cJSON *err = cJSON_Parse(resp.data);
			if (err) {
				cJSON *eo = cJSON_GetObjectItem(err, "error");
				if (eo) {
					cJSON *msg = cJSON_GetObjectItem(eo, "message");
					if (cJSON_IsString(msg))
						errmsg = msg->valuestring;
				}
				/* some APIs put message or detail at top level */
				if (!errmsg) {
					cJSON *msg = cJSON_GetObjectItem(err, "message");
					if (cJSON_IsString(msg))
						errmsg = msg->valuestring;
				}
				if (!errmsg) {
					cJSON *det = cJSON_GetObjectItem(err, "detail");
					if (cJSON_IsString(det))
						errmsg = det->valuestring;
				}
				snprintf(g_last_http_detail, sizeof(g_last_http_detail),
					"HTTP %ld: %s", code, errmsg ? errmsg : "");
				cJSON_Delete(err);
			} else {
				snprintf(g_last_http_detail, sizeof(g_last_http_detail),
					"HTTP %ld", code);
			}
		} else {
			snprintf(g_last_http_detail, sizeof(g_last_http_detail),
				"HTTP %ld", code);
		}
		snprintf(g_last_http_error, sizeof(g_last_http_error),
			"HTTP %ld", code);
		buf_free(&resp);
		return NULL;
	}
	return resp.data;
}

/* ── YouTube ID extraction ── */

static bool is_channel_url(const char *url)
{
	return strstr(url, "/@") || strstr(url, "/channel/") ||
	       strstr(url, "/c/") || strstr(url, "/user/");
}

static char *extract_youtube_id(const char *s)
{
	if (is_channel_url(s)) return NULL;
	/* ?v=XXXXXXXXXXX */
	const char *p = strstr(s, "v=");
	if (p) {
		p += 2;
		const char *e = strchrnul(p, '&');
		return strndup(p, e - p);
	}
	/* youtu.be/XXXXXXXXXXX */
	p = strstr(s, "youtu.be/");
	if (p) {
		p += 9;
		const char *e = strchrnul(p, '?');
		return strndup(p, e - p);
	}
	/* bare 11-char ID */
	size_t len = strlen(s);
	if (len == 11) {
		for (size_t i = 0; i < len; i++) {
			char c = s[i];
			if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			      (c >= '0' && c <= '9') || c == '_' || c == '-'))
				goto bad;
		}
		return strdup(s);
	}
bad:
	fprintf(stderr, "Invalid YouTube URL or ID: %s\n", s);
	return NULL;
}

/* Resolve a channel URL to a channel_id (UCxxx). For /channel/UCxxx the
 * id is parsed directly; for /@handle, /c/name, /user/name we look up
 * channel_names in the DB. Returns NULL (with stderr message) when the
 * channel isn't known yet. Caller frees. */
static char *resolve_channel_id_from_url(const char *url, sqlite3 *db)
{
	const char *p = strstr(url, "/channel/");
	if (p) {
		p += 9;
		const char *e = p;
		while (*e && *e != '/' && *e != '?') e++;
		return strndup(p, e - p);
	}
	const char *tok_start = NULL;
	bool is_handle = false;  /* /@... — stored with leading '@' */
	if ((p = strstr(url, "/@"))) { tok_start = p + 2; is_handle = true; }
	else if ((p = strstr(url, "/c/"))) tok_start = p + 3;
	else if ((p = strstr(url, "/user/"))) tok_start = p + 6;
	if (!tok_start) {
		fprintf(stderr, "Cannot resolve channel URL: %s\n", url);
		return NULL;
	}
	const char *e = tok_start;
	while (*e && *e != '/' && *e != '?') e++;
	char *tok = strndup(tok_start, e - tok_start);

	sqlite3_stmt *st;
	char *cid = NULL;
	if (is_handle) {
		char with_at[256];
		snprintf(with_at, sizeof(with_at), "@%s", tok);
		sqlite3_prepare_v2(db,
			"SELECT channel_id FROM channel_names "
			"WHERE name_type='handle' AND name=? "
			"ORDER BY timestamp DESC LIMIT 1", -1, &st, NULL);
		sqlite3_bind_text(st, 1, with_at, -1, SQLITE_STATIC);
	} else {
		sqlite3_prepare_v2(db,
			"SELECT channel_id FROM channel_names "
			"WHERE (name_type='handle' AND name=?) "
			"OR (name_type='fullname' AND name=?) "
			"ORDER BY timestamp DESC LIMIT 1", -1, &st, NULL);
		sqlite3_bind_text(st, 1, tok, -1, SQLITE_STATIC);
		sqlite3_bind_text(st, 2, tok, -1, SQLITE_STATIC);
	}
	if (sqlite3_step(st) == SQLITE_ROW)
		cid = strdup((const char *)sqlite3_column_text(st, 0));
	sqlite3_finalize(st);
	free(tok);
	if (!cid)
		fprintf(stderr, "Cannot resolve channel URL: %s (not in DB yet)\n", url);
	return cid;
}

/* ── Video queue (circular FIFO) ── */

static void queue_init(VideoQueue *q) { memset(q, 0, sizeof(*q)); }

static void queue_push_n(VideoQueue *q, const char *id, int timeouts)
{
	if (q->count >= q->cap) {
		q->cap = q->cap ? q->cap * 2 : 64;
		q->ids = realloc(q->ids, q->cap * sizeof(char *));
		q->timeouts = realloc(q->timeouts, q->cap * sizeof(int));
	}
	q->ids[q->count] = strdup(id);
	q->timeouts[q->count] = timeouts;
	q->count++;
}

static void queue_push(VideoQueue *q, const char *id) { queue_push_n(q, id, 0); }

static char *queue_pop(VideoQueue *q, int *timeouts_out)
{
	if (q->count == 0) return NULL;
	char *id = q->ids[0];
	if (timeouts_out) *timeouts_out = q->timeouts[0];
	memmove(q->ids, q->ids + 1, (q->count - 1) * sizeof(char *));
	memmove(q->timeouts, q->timeouts + 1, (q->count - 1) * sizeof(int));
	q->count--;
	return id;
}

static void queue_free(VideoQueue *q)
{
	for (int i = 0; i < q->count; i++) free(q->ids[i]);
	free(q->ids);
	free(q->timeouts);
	memset(q, 0, sizeof(*q));
}

static void queue_rotate_to(VideoQueue *q, const char *after_id)
{
	for (int j = 0; j < q->count; j++) {
		if (strcmp(q->ids[j], after_id) == 0) {
			/* rotate so after_id is at the back */
			int new_front = j + 1;
			if (new_front >= q->count) return; /* already at end */
			char **tmp_ids = malloc(q->count * sizeof(char *));
			int *tmp_tmo = malloc(q->count * sizeof(int));
			int n = q->count - new_front;
			memcpy(tmp_ids, q->ids + new_front, n * sizeof(char *));
			memcpy(tmp_ids + n, q->ids, new_front * sizeof(char *));
			memcpy(tmp_tmo, q->timeouts + new_front, n * sizeof(int));
			memcpy(tmp_tmo + n, q->timeouts, new_front * sizeof(int));
			free(q->ids);
			free(q->timeouts);
			q->ids = tmp_ids;
			q->timeouts = tmp_tmo;
			q->cap = q->count;
			return;
		}
	}
}

/* ── Backoff (AIMD) ── */

static void backoff_init(Backoff *b, int min_d, int max_d, int init_d,
                         int mult, int decr)
{
	b->delay = init_d;
	b->ceiling_fails = 0;
	b->min_delay = min_d;
	b->max_delay = max_d;
	b->initial_delay = init_d;
	b->backoff_mult = mult;
	b->decrease = decr;
}

static void backoff_success(Backoff *b)
{
	b->ceiling_fails = 0;
	b->delay -= b->decrease;
	if (b->delay < b->min_delay) b->delay = b->min_delay;
}

static void backoff_failure(Backoff *b)
{
	b->delay *= b->backoff_mult;
	if (b->delay >= b->max_delay) {
		b->delay = b->max_delay;
		b->ceiling_fails++;
	} else {
		b->ceiling_fails = 0;
	}
}

static bool backoff_should_give_up(Backoff *b) { return b->ceiling_fails >= 4; }

static int backoff_jittered_delay(Backoff *b)
{
	int range = b->delay * 2 / 5; /* 40% of delay = ±20% */
	int jitter = range > 0 ? (rand() % (range + 1)) - range / 2 : 0;
	int actual = b->delay + jitter;
	if (actual < b->min_delay) actual = b->min_delay;
	return actual;
}

/* ── TTY-aware countdown ── */

static void wait_with_countdown(int seconds)
{
	if (quiet >= 2) {
		while (seconds > 0 && !g_interrupted) {
			sleep(1);
			seconds--;
		}
		return;
	}
	if (isatty(STDOUT_FILENO)) {
		for (int left = seconds; left > 0 && !g_interrupted; left--) {
			printf("\r    waiting %ds ", left);
			fflush(stdout);
			sleep(1);
		}
		printf("\r                    \r");
		fflush(stdout);
	} else {
		if (seconds >= 60)
			printf("    waiting %ds (%dm%ds)...\n",
				seconds, seconds / 60, seconds % 60);
		else
			printf("    waiting %ds...\n", seconds);
		while (seconds > 0 && !g_interrupted) {
			sleep(1);
			seconds--;
		}
	}
}

/* ── Channel expansion via yt-dlp ── */

static VideoQueue expand_channel(const char *channel_url)
{
	VideoQueue q;
	queue_init(&q);
	int pfd[2];
	if (pipe(pfd) < 0) return q;
	pid_t pid = fork();
	if (pid < 0) {
		close(pfd[0]);
		close(pfd[1]);
		return q;
	}
	if (pid == 0) {
		int devnull = open("/dev/null", O_WRONLY);
		if (devnull >= 0) {
			dup2(devnull, STDERR_FILENO);
			close(devnull);
		}
		dup2(pfd[1], STDOUT_FILENO);
		close(pfd[0]);
		close(pfd[1]);
		char *argv[] = {
			"yt-dlp", "--flat-playlist", "--print", "id",
			"--", (char *)channel_url, NULL
		};
		execvp("yt-dlp", argv);
		_exit(127);
	}
	close(pfd[1]);
	FILE *fp = fdopen(pfd[0], "r");
	if (fp) {
		char line[64];
		while (fgets(line, sizeof(line), fp)) {
			line[strcspn(line, "\r\n")] = '\0';
			if (line[0]) queue_push(&q, line);
		}
		fclose(fp);
	} else {
		close(pfd[0]);
	}
	int status;
	while (waitpid(pid, &status, 0) < 0 && errno == EINTR)
		;
	return q;
}

static void mark_channel_bulkdl(sqlite3 *db, const char *channel_id)
{
	sqlite3_stmt *st;
	if (sqlite3_prepare_v2(db,
		"INSERT INTO channels (channel_id, bulkdl) VALUES (?, 1) "
		"ON CONFLICT(channel_id) DO UPDATE SET bulkdl = 1",
		-1, &st, NULL) != SQLITE_OK) return;
	sqlite3_bind_text(st, 1, channel_id, -1, SQLITE_STATIC);
	sqlite3_step(st);
	sqlite3_finalize(st);
}

/* ── DB helpers for batch mode ── */

static void filter_already_downloaded(VideoQueue *q, sqlite3 *db,
                                      bool keep_bulkdl)
{
	/* Build set of video IDs already in DB with transcripts. When
	 * keep_bulkdl is true, videos whose channel is flagged bulkdl are
	 * left in the queue so they get re-processed (i.e. resummarized) —
	 * mirroring the single-video path's behavior. */
	sqlite3_stmt *st;
	const char *sql = keep_bulkdl
		? "SELECT v.video_id FROM videos v "
		  "LEFT JOIN channels c ON c.channel_id = v.channel_id "
		  "WHERE v.raw_transcript IS NOT NULL AND v.raw_transcript != '' "
		  "AND COALESCE(c.bulkdl, 0) = 0"
		: "SELECT video_id FROM videos "
		  "WHERE raw_transcript IS NOT NULL AND raw_transcript != ''";
	sqlite3_prepare_v2(db, sql, -1, &st, NULL);
	/* Simple linear search — adequate for typical channel sizes */
	char **done = NULL;
	int ndone = 0, dcap = 0;
	while (sqlite3_step(st) == SQLITE_ROW) {
		const char *vid = (const char *)sqlite3_column_text(st, 0);
		if (ndone >= dcap) {
			dcap = dcap ? dcap * 2 : 256;
			done = realloc(done, dcap * sizeof(char *));
		}
		done[ndone++] = strdup(vid);
	}
	sqlite3_finalize(st);

	/* Filter queue in place */
	int kept = 0;
	for (int i = 0; i < q->count; i++) {
		bool skip = false;
		for (int j = 0; j < ndone; j++) {
			if (strcmp(q->ids[i], done[j]) == 0) { skip = true; break; }
		}
		if (skip) {
			free(q->ids[i]);
		} else {
			q->ids[kept] = q->ids[i];
			q->timeouts[kept] = q->timeouts[i];
			kept++;
		}
	}
	int skipped = q->count - kept;
	q->count = kept;
	if (skipped > 0 && quiet < 2)
		printf("Skipped %d already-downloaded videos\n", skipped);

	for (int i = 0; i < ndone; i++) free(done[i]);
	free(done);
}

static void queue_state_init_table(sqlite3 *db)
{
	sqlite3_exec(db,
		"CREATE TABLE IF NOT EXISTS queue_state "
		"(queue_name TEXT PRIMARY KEY, last_video_id TEXT)",
		NULL, NULL, NULL);
}

static void queue_state_save(sqlite3 *db, const char *name, const char *vid)
{
	sqlite3_stmt *st;
	sqlite3_prepare_v2(db,
		"INSERT OR REPLACE INTO queue_state VALUES (?, ?)", -1, &st, NULL);
	sqlite3_bind_text(st, 1, name, -1, SQLITE_STATIC);
	sqlite3_bind_text(st, 2, vid, -1, SQLITE_STATIC);
	sqlite3_step(st);
	sqlite3_finalize(st);
}

static char *queue_state_load(sqlite3 *db, const char *name)
{
	sqlite3_stmt *st;
	sqlite3_prepare_v2(db,
		"SELECT last_video_id FROM queue_state WHERE queue_name = ?",
		-1, &st, NULL);
	sqlite3_bind_text(st, 1, name, -1, SQLITE_STATIC);
	char *vid = NULL;
	if (sqlite3_step(st) == SQLITE_ROW) {
		const char *v = (const char *)sqlite3_column_text(st, 0);
		if (v && *v) vid = strdup(v);
	}
	sqlite3_finalize(st);
	return vid;
}

static void queue_state_clear(sqlite3 *db, const char *name)
{
	sqlite3_stmt *st;
	sqlite3_prepare_v2(db,
		"DELETE FROM queue_state WHERE queue_name = ?", -1, &st, NULL);
	sqlite3_bind_text(st, 1, name, -1, SQLITE_STATIC);
	sqlite3_step(st);
	sqlite3_finalize(st);
}

/* ── Extract JSON object starting at '{' with brace matching ── */

static char *extract_json_object(const char *start)
{
	if (*start != '{') return NULL;
	int depth = 0;
	bool in_str = false;
	for (const char *p = start; *p; p++) {
		if (in_str) {
			if (*p == '\\') p++;
			else if (*p == '"') in_str = false;
		} else {
			if (*p == '"') in_str = true;
			else if (*p == '{') depth++;
			else if (*p == '}' && --depth == 0)
				return strndup(start, p - start + 1);
		}
	}
	return NULL;
}

/* ── YouTube metadata ── */

typedef struct {
	char *title, *upload_date, *duration, *description;
	char *channel_id, *channel_name, *channel_handle;
} Metadata;

static Metadata fetch_youtube_metadata(const char *video_id)
{
	Metadata m = {0};
	char url[128];
	snprintf(url, sizeof(url), "https://www.youtube.com/watch?v=%s", video_id);
	char *page = http_fetch(url, NULL, NULL, 30);
	if (!page) return m;
	sanitize_utf8(page);

	/* Title */
	m.title = find_between(page, "<title>", "</title>");
	if (m.title) {
		html_decode_inplace(m.title);
		strip_yt_suffix(m.title);
	}

	/* Upload date */
	m.upload_date = find_between(page, "itemprop=\"uploadDate\" content=\"", "\"");

	/* Duration */
	m.duration = find_between(page, "itemprop=\"duration\" content=\"", "\"");

	/* Description: prefer full from ytInitialPlayerResponse JSON */
	const char *pr = strstr(page, "var ytInitialPlayerResponse");
	if (pr) {
		const char *brace = strchr(pr, '{');
		if (brace) {
			char *json_str = extract_json_object(brace);
			if (json_str) {
				cJSON *root = cJSON_Parse(json_str);
				if (root) {
					cJSON *vd = cJSON_GetObjectItem(root, "videoDetails");
					if (vd) {
						cJSON *sd = cJSON_GetObjectItem(vd, "shortDescription");
						if (cJSON_IsString(sd))
							m.description = strdup(sd->valuestring);
					}
					cJSON_Delete(root);
				}
				free(json_str);
			}
		}
	}
	if (!m.description)
		m.description = find_between(page, "<meta name=\"description\" content=\"", "\"");

	/* Channel ID and handle */
	const char *bid = strstr(page, "\"browseId\":\"UC");
	if (bid) {
		bid += strlen("\"browseId\":\"");
		m.channel_id = strndup(bid, 24); /* UC + 22 chars */
		const char *cb = strstr(bid, "\"canonicalBaseUrl\":\"");
		if (cb) {
			cb += strlen("\"canonicalBaseUrl\":\"");
			const char *e = strchr(cb, '"');
			if (e) {
				char *handle = strndup(cb, e - cb);
				/* strip leading / */
				if (handle[0] == '/') {
					m.channel_handle = strdup(handle + 1);
					free(handle);
				} else {
					m.channel_handle = handle;
				}
			}
		}
	}

	/* Channel name */
	char *cn = find_between(page, "\"ownerChannelName\":\"", "\"");
	if (cn) m.channel_name = cn;

	free(page);
	return m;
}

static void metadata_free(Metadata *m)
{
	free(m->title); free(m->upload_date); free(m->duration);
	free(m->description); free(m->channel_id);
	free(m->channel_name); free(m->channel_handle);
	memset(m, 0, sizeof(*m));
}

/* ── Transcript fetch ── */

static char *fetch_raw_transcript(const char *video_id, char **out_language)
{
	char url[256];
	snprintf(url, sizeof(url),
		"https://transcriptapi.com/api/v2/youtube/transcript?video_url=%s&format=json",
		video_id);
	char hdr[256];
	snprintf(hdr, sizeof(hdr), "Authorization: Bearer %s", transcript_api_key);
	struct curl_slist *headers = curl_slist_append(NULL, hdr);
	char *body = http_fetch(url, NULL, headers, 30);
	curl_slist_free_all(headers);
	if (!body) {
		/* 404 = permanent: use API's own detail message as marker */
		if (g_last_http_code == 404 && g_last_http_detail[0]) {
			char marker[100];
			snprintf(marker, sizeof(marker), "[%.95s]", g_last_http_detail);
			return strdup(marker);
		}
		return NULL;
	}

	cJSON *root = cJSON_Parse(body);
	free(body);
	if (!root) { fprintf(stderr, "Error parsing transcript JSON\n"); return NULL; }

	cJSON *lang = cJSON_GetObjectItem(root, "language");
	if (out_language && cJSON_IsString(lang))
		*out_language = strdup(lang->valuestring);

	Buf transcript;
	buf_init(&transcript);
	cJSON *segs = cJSON_GetObjectItem(root, "transcript");
	cJSON *seg;
	cJSON_ArrayForEach(seg, segs) {
		cJSON *start = cJSON_GetObjectItem(seg, "start");
		cJSON *text = cJSON_GetObjectItem(seg, "text");
		if (cJSON_IsNumber(start) && cJSON_IsString(text)) {
			char line[4096];
			int n = snprintf(line, sizeof(line), "%.2f: %s\n",
				start->valuedouble, text->valuestring);
			buf_append(&transcript, line, n);
		}
	}
	cJSON_Delete(root);
	return transcript.data;
}

/* ── Strip timestamp prefixes from transcript ── */

static char *strip_timestamps(const char *text)
{
	Buf out;
	buf_init(&out);
	const char *p = text;
	while (*p) {
		const char *lp = p;
		while (*lp >= '0' && *lp <= '9') lp++;
		if (*lp == '.') { lp++; while (*lp >= '0' && *lp <= '9') lp++; }
		if (*lp == ':') { lp++; while (*lp == ' ') lp++; p = lp; }
		const char *nl = strchr(p, '\n');
		if (nl) {
			buf_append(&out, p, nl - p + 1);
			p = nl + 1;
		} else {
			buf_append(&out, p, strlen(p));
			break;
		}
	}
	return out.data;
}

/* ── Word wrap (equivalent to fold -s -w 80) ── */

static char *wordwrap(const char *text)
{
	if (!text || !*text) return strdup("");
	size_t len = strlen(text);
	char *out = malloc(len * 2 + 1);
	size_t oi = 0;
	int col = 0, last_sp = -1;
	for (size_t i = 0; i < len; i++) {
		if (text[i] == '\n') {
			out[oi++] = '\n';
			col = 0;
			last_sp = -1;
			continue;
		}
		if (text[i] == ' ') last_sp = oi;
		out[oi++] = text[i];
		col++;
		if (col >= 80 && last_sp >= 0) {
			out[last_sp] = '\n';
			col = oi - last_sp - 1;
			last_sp = -1;
		}
	}
	out[oi] = '\0';
	return out;
}

/* ── Claude API ── */

/* ── Streaming SSE state ── */

typedef struct {
	Buf text;         /* accumulated response text */
	Buf linebuf;      /* partial SSE line buffer */
	int in_tok, out_tok, cw_tok, cr_tok;
	bool error;
	char errmsg[256];
} StreamCtx;

static void stream_init(StreamCtx *s)
{
	memset(s, 0, sizeof(*s));
	buf_init(&s->text);
	buf_init(&s->linebuf);
}

static void stream_free(StreamCtx *s)
{
	buf_free(&s->text);
	buf_free(&s->linebuf);
}

/* Process a single SSE "data: {...}" line */
static void stream_process_event(StreamCtx *s, const char *json_str)
{
	cJSON *ev = cJSON_Parse(json_str);
	if (!ev) return;

	const char *type = NULL;
	cJSON *t = cJSON_GetObjectItem(ev, "type");
	if (cJSON_IsString(t)) type = t->valuestring;

	if (type && strcmp(type, "content_block_delta") == 0) {
		cJSON *delta = cJSON_GetObjectItem(ev, "delta");
		if (delta) {
			cJSON *txt = cJSON_GetObjectItem(delta, "text");
			if (cJSON_IsString(txt))
				buf_append(&s->text, txt->valuestring, strlen(txt->valuestring));
		}
	} else if (type && strcmp(type, "message_start") == 0) {
		/* Input token counts come in message_start.message.usage */
		cJSON *message = cJSON_GetObjectItem(ev, "message");
		cJSON *usage = message ? cJSON_GetObjectItem(message, "usage") : NULL;
		if (usage) {
			cJSON *v;
			if ((v = cJSON_GetObjectItem(usage, "input_tokens")))
				s->in_tok = v->valueint;
			if ((v = cJSON_GetObjectItem(usage, "cache_creation_input_tokens")))
				s->cw_tok = v->valueint;
			if ((v = cJSON_GetObjectItem(usage, "cache_read_input_tokens")))
				s->cr_tok = v->valueint;
		}
	} else if (type && strcmp(type, "message_delta") == 0) {
		/* Output token count comes in message_delta.usage */
		cJSON *usage = cJSON_GetObjectItem(ev, "usage");
		if (usage) {
			cJSON *v;
			if ((v = cJSON_GetObjectItem(usage, "output_tokens")))
				s->out_tok = v->valueint;
		}
	} else if (type && strcmp(type, "error") == 0) {
		s->error = true;
		cJSON *err = cJSON_GetObjectItem(ev, "error");
		if (err) {
			cJSON *msg = cJSON_GetObjectItem(err, "message");
			if (cJSON_IsString(msg))
				snprintf(s->errmsg, sizeof(s->errmsg), "%s", msg->valuestring);
		}
	}

	cJSON_Delete(ev);
}

/* curl write callback for SSE: buffer lines, dispatch complete ones */
static size_t stream_write_cb(void *ptr, size_t size, size_t nmemb, void *ud)
{
	StreamCtx *s = ud;
	size_t total = size * nmemb;
	const char *data = ptr;

	for (size_t i = 0; i < total; i++) {
		if (data[i] == '\n') {
			/* Complete line — check if it's a data event */
			if (s->linebuf.data && s->linebuf.len > 6 &&
			    strncmp(s->linebuf.data, "data: ", 6) == 0) {
				char *json = s->linebuf.data + 6;
				if (strcmp(json, "[DONE]") != 0)
					stream_process_event(s, json);
			}
			s->linebuf.len = 0;
			if (s->linebuf.data) s->linebuf.data[0] = '\0';
		} else {
			buf_append(&s->linebuf, data + i, 1);
		}
	}
	return total;
}

/* ── The configuration file ── */

static char *config_dir(void)
{
	static char dir[512];
	const char *xdg = getenv("XDG_CONFIG_HOME");
	if (xdg && xdg[0] == '/')  /* XDG: a relative path is ignored */
		snprintf(dir, sizeof(dir), "%s/ytran", xdg);
	else
		snprintf(dir, sizeof(dir), "%s/.config/ytran", getenv("HOME"));
	return dir;
}

/* Read $XDG_CONFIG_HOME/ytran/ytran.conf, else PREFIX/share/ytran/ytran.conf, once.  A file that is
   there but wrong stops ytran; no file leaves the compiled defaults. */
static void load_models_file(void)
{
	if (conf_loaded) return;
	conf_loaded = true;
	char path[512], err[1200];
	snprintf(path, sizeof(path), "%s/ytran.conf", config_dir());
	int r = ytran_conf_read(path, &conf, err, sizeof(err));
	if (r < 0 && errno == ENOENT) {
		/* the files of ytran 1.1 and before are not read: say so once */
		char old[600];
		const char *names[] = { "models", "default" };
		for (int i = 0; i < 2; i++) {
			snprintf(old, sizeof(old), "%s/%s", config_dir(), names[i]);
			if (access(old, F_OK) == 0)
				fprintf(stderr, "ytran: %s is no longer read; its settings go in %s (see ytran.conf(5))\n",
				        old, path);
		}
		snprintf(path, sizeof(path), "%s/share/ytran/ytran.conf", PREFIX);
		r = ytran_conf_read(path, &conf, err, sizeof(err));
	}
	if (r < 0 && errno != ENOENT) {
		fprintf(stderr, "ytran: %s: %s\n", path, strerror(errno));
		exit(1);
	}
	if (r > 0) {
		fprintf(stderr, "ytran: %s\n", err);
		exit(1);
	}
	models = conf.models;
}

static struct model_config *find_model(const char *section_or_name)
{
	load_models_file();
	for (struct model_config *m = models; m; m = m->next) {
		if (strcmp(m->section, section_or_name) == 0)
			return m;
		if (m->name && strcmp(m->name, section_or_name) == 0)
			return m;
	}
	/* Fallback: try extracting short name from full model string */
	if (strncmp(section_or_name, "deepseek-v4-", 12) == 0) {
		return find_model(section_or_name + 12);  /* "pro" or "flash" */
	} else if (strncmp(section_or_name, "claude-", 7) == 0) {
		return find_model(section_or_name + 7);  /* "opus-4-8", "sonnet-4-6", etc. */
	}
	return NULL;
}

static const char *llm_endpoint(const char *mdl)
{
	struct model_config *mc = find_model(mdl);
	if (mc && mc->endpoint) return mc->endpoint;
	if (strncmp(mdl, "deepseek-", 9) == 0)
		return "https://api.deepseek.com/anthropic/v1/messages";
	return "https://api.anthropic.com/v1/messages";
}

static char *read_key_file(const char *fname)
{
	char buf[512], *home = getenv("HOME");
	if (fname[0] == '/')
		snprintf(buf, sizeof(buf), "%s", fname);
	else
		snprintf(buf, sizeof(buf), "%s/%s", home, fname);
	return read_file_trimmed(buf);
}

static const char *llm_key(const char *mdl)
{
	/* 1. CLI --api-key FILE */
	if (api_key_file) {
		static char *override_key;
		if (!override_key)
			override_key = read_key_file(api_key_file);
		return override_key;
	}
	/* 2. Model config: api_key or api_key_file */
	struct model_config *mc = find_model(mdl);
	if (mc) {
		if (mc->api_key) return mc->api_key;
		if (mc->api_key_file) {
			static char *mkey;
			static char *mkey_for;
			if (!mkey || strcmp(mkey_for, mc->api_key_file) != 0) {
				free(mkey);
				mkey = read_key_file(mc->api_key_file);
				free(mkey_for);
				mkey_for = strdup(mc->api_key_file);
			}
			return mkey;
		}
	}
	/* 3. Auto-detect from model prefix */
	if (strncmp(mdl, "deepseek-", 9) == 0)
		return deepseek_api_key;
	return anthropic_api_key;
}

static void lookup_pricing(const char *mdl, double *pi, double *pcw, double *pcr, double *po)
{
	struct model_config *mc = find_model(mdl);
	if (mc && (mc->pi > 0 || mc->po > 0)) {
		*pi = mc->pi; *pcw = mc->pcw; *pcr = mc->pcr; *po = mc->po;
		return;
	}
	for (int i = 0; builtin_pricing[i].model; i++) {
		if (strcmp(builtin_pricing[i].model, mdl) == 0) {
			*pi = builtin_pricing[i].pi;
			*pcw = builtin_pricing[i].pcw;
			*pcr = builtin_pricing[i].pcr;
			*po = builtin_pricing[i].po;
			return;
		}
	}
	*pi = *pcw = *pcr = *po = 0;
}

static char *generate_with_claude(const char *prompt, const char *cached_prefix,
                                  const char *model, int max_tokens)
{
	/* Build request JSON */
	cJSON *req = cJSON_CreateObject();
	cJSON_AddStringToObject(req, "model", model);
	cJSON_AddNumberToObject(req, "max_tokens", max_tokens);
	cJSON_AddBoolToObject(req, "stream", 1);

	if (cached_prefix) {
		cJSON *sys = cJSON_AddArrayToObject(req, "system");
		cJSON *block = cJSON_CreateObject();
		cJSON_AddStringToObject(block, "type", "text");
		cJSON_AddStringToObject(block, "text", cached_prefix);
		cJSON *cc = cJSON_CreateObject();
		cJSON_AddStringToObject(cc, "type", "ephemeral");
		cJSON_AddItemToObject(block, "cache_control", cc);
		cJSON_AddItemToArray(sys, block);
	}

	cJSON *msgs = cJSON_AddArrayToObject(req, "messages");
	cJSON *msg = cJSON_CreateObject();
	cJSON_AddStringToObject(msg, "role", "user");
	cJSON_AddStringToObject(msg, "content", prompt);
	cJSON_AddItemToArray(msgs, msg);

	char *body = cJSON_PrintUnformatted(req);
	cJSON_Delete(req);

	/* HTTP headers */
	char auth_hdr[256];
	const char *apikey = llm_key(model);
	if (!apikey) {
		cJSON_Delete(req);
		return NULL;
	}
	snprintf(auth_hdr, sizeof(auth_hdr), "x-api-key: %s", apikey);
	struct curl_slist *headers = NULL;
	headers = curl_slist_append(headers, auth_hdr);
	headers = curl_slist_append(headers, "anthropic-version: 2023-06-01");
	headers = curl_slist_append(headers, "anthropic-beta: prompt-caching-2024-07-31");
	headers = curl_slist_append(headers, "content-type: application/json");

	/* Streaming request — use low-speed timeout instead of absolute timeout */
	StreamCtx ctx;
	stream_init(&ctx);

	CURL *c = curl_easy_init();
	curl_easy_setopt(c, CURLOPT_URL, llm_endpoint(model));
	curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, stream_write_cb);
	curl_easy_setopt(c, CURLOPT_WRITEDATA, &ctx);
	curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
	curl_easy_setopt(c, CURLOPT_POSTFIELDS, body);
	curl_easy_setopt(c, CURLOPT_USERAGENT,
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36");
	/* Time out if fewer than 100 bytes/sec for 60 seconds (i.e., stalled) */
	curl_easy_setopt(c, CURLOPT_LOW_SPEED_LIMIT, 100L);
	curl_easy_setopt(c, CURLOPT_LOW_SPEED_TIME, 60L);

	CURLcode res = curl_easy_perform(c);
	long code = 0;
	curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &code);
	curl_easy_cleanup(c);
	free(body);
	curl_slist_free_all(headers);

	if (res != CURLE_OK) {
		snprintf(g_last_http_error, sizeof(g_last_http_error),
			"%s", curl_easy_strerror(res));
		stream_free(&ctx);
		return strdup("");
	}
	if (code >= 400) {
		snprintf(g_last_http_error, sizeof(g_last_http_error),
			"HTTP %ld", code);
		stream_free(&ctx);
		return strdup("");
	}

	if (ctx.error)
		snprintf(g_last_http_error, sizeof(g_last_http_error),
			"%.63s", ctx.errmsg[0] ? ctx.errmsg : "stream error");

	/* Cost tracking */
	double pi, pcw, pcr, po;
	lookup_pricing(model, &pi, &pcw, &pcr, &po);
	double cost = (ctx.in_tok * pi + ctx.cw_tok * pcw +
	               ctx.cr_tok * pcr + ctx.out_tok * po) / 1e6;
	total_cost += cost;
	g_last_cost = cost;

	char *result = ctx.text.data ? strdup(ctx.text.data) : strdup("");
	stream_free(&ctx);
	return result;
}

/* ── SQLite init ── */

static void db_init(sqlite3 *db)
{
	sqlite3_exec(db, "PRAGMA journal_mode=WAL", NULL, NULL, NULL);
	sqlite3_exec(db,
		"CREATE TABLE IF NOT EXISTS videos ("
		"video_id TEXT PRIMARY KEY, title TEXT, upload_date TEXT, "
		"duration TEXT, description TEXT, channel_id TEXT, language TEXT, "
		"raw_transcript TEXT, transcript_formatted TEXT, "
		"summary_short TEXT, summary_full TEXT, fetched_at TEXT, "
		"raw_only INTEGER DEFAULT 0, updated_at TEXT)", NULL, NULL, NULL);

	/* Migrate old channel_names schema if needed */
	sqlite3_stmt *st;
	if (sqlite3_prepare_v2(db,
		"SELECT name FROM sqlite_master WHERE type='table' AND name='channel_names'",
		-1, &st, NULL) == SQLITE_OK && sqlite3_step(st) == SQLITE_ROW) {
		sqlite3_finalize(st);

		bool has_display_name = false;
		bool has_handle = false;
		if (sqlite3_prepare_v2(db, "PRAGMA table_info(channel_names)", -1, &st, NULL) == SQLITE_OK) {
			while (sqlite3_step(st) == SQLITE_ROW) {
				const char *col = (const char *)sqlite3_column_text(st, 1);
				if (strcmp(col, "display_name") == 0) has_display_name = true;
				if (strcmp(col, "handle") == 0) has_handle = true;
			}
			sqlite3_finalize(st);
		}
		if (has_display_name) {
			sqlite3_exec(db,
				"CREATE TABLE channel_names_new (channel_id TEXT, name_type TEXT, "
				"name TEXT, timestamp TEXT, PRIMARY KEY (channel_id, name_type, timestamp))",
				NULL, NULL, NULL);
			sqlite3_exec(db,
				"INSERT INTO channel_names_new SELECT channel_id, 'fullname', "
				"display_name, timestamp FROM channel_names WHERE display_name IS NOT NULL",
				NULL, NULL, NULL);
			if (has_handle)
				sqlite3_exec(db,
					"INSERT OR IGNORE INTO channel_names_new (channel_id, name_type, name, timestamp) "
					"SELECT channel_id, 'handle', handle, timestamp FROM channel_names "
					"WHERE handle IS NOT NULL AND handle <> ''", NULL, NULL, NULL);
			sqlite3_exec(db, "DROP TABLE channel_names", NULL, NULL, NULL);
			sqlite3_exec(db, "ALTER TABLE channel_names_new RENAME TO channel_names", NULL, NULL, NULL);
		}
	} else {
		sqlite3_finalize(st);
	}

	sqlite3_exec(db,
		"CREATE TABLE IF NOT EXISTS channel_names ("
		"channel_id TEXT, name_type TEXT, name TEXT, timestamp TEXT, "
		"PRIMARY KEY (channel_id, name_type, timestamp))", NULL, NULL, NULL);

	sqlite3_exec(db,
		"CREATE TABLE IF NOT EXISTS channels ("
		"channel_id TEXT PRIMARY KEY, "
		"bulkdl INTEGER NOT NULL DEFAULT 0)", NULL, NULL, NULL);

	/* Seed bulkdl heuristically: >10 videos sharing a channel_id implies a
	 * past "download all videos" run. INSERT OR IGNORE preserves any rows
	 * already marked explicitly. */
	sqlite3_exec(db,
		"INSERT OR IGNORE INTO channels (channel_id, bulkdl) "
		"SELECT channel_id, CASE WHEN COUNT(*) > 10 THEN 1 ELSE 0 END "
		"FROM videos "
		"WHERE channel_id IS NOT NULL AND channel_id <> '' "
		"GROUP BY channel_id", NULL, NULL, NULL);

	/* Add missing columns */
	const char *cols[] = {"title","upload_date","duration","description","channel_id",
		"language","raw_transcript","transcript_formatted","summary_short","summary_full","fetched_at"};
	for (int i = 0; i < (int)(sizeof(cols)/sizeof(cols[0])); i++) {
		char sql[128];
		snprintf(sql, sizeof(sql), "ALTER TABLE videos ADD COLUMN %s TEXT", cols[i]);
		sqlite3_exec(db, sql, NULL, NULL, NULL); /* ignore error if exists */
	}

	sqlite3_exec(db, "ALTER TABLE videos ADD COLUMN raw_only INTEGER DEFAULT 0",
		NULL, NULL, NULL);
	sqlite3_exec(db, "ALTER TABLE videos ADD COLUMN updated_at TEXT",
		NULL, NULL, NULL);
	/* Backfill: for any existing row where updated_at is NULL but fetched_at is
	 * set, seed updated_at from fetched_at so it's never NULL going forward. */
	sqlite3_exec(db,
		"UPDATE videos SET updated_at = fetched_at "
		"WHERE updated_at IS NULL AND fetched_at IS NOT NULL",
		NULL, NULL, NULL);

	/* Default sort: most recently modified videos first */
	sqlite3_exec(db,
		"CREATE TABLE IF NOT EXISTS _browse_config ("
		"key TEXT PRIMARY KEY, value TEXT NOT NULL)", NULL, NULL, NULL);
	sqlite3_exec(db,
		"INSERT OR IGNORE INTO _browse_config (key, value) "
		"VALUES ('row_sort:videos', '[[\"updated_at\",\"DESC\"]]')",
		NULL, NULL, NULL);
	sqlite3_exec(db,
		"INSERT OR IGNORE INTO _browse_config (key, value) "
		"VALUES ('row_sort:videos_done', '[[\"updated_at\",\"DESC\"]]')",
		NULL, NULL, NULL);

	/* View: videos with bulk-downloaded unsummarized entries filtered out,
	 * and channel_id replaced by the resolved channel name. */
	sqlite3_exec(db,
		"DROP VIEW IF EXISTS videos_done", NULL, NULL, NULL);
	sqlite3_exec(db,
		"CREATE VIEW videos_done AS "
		"SELECT "
		"  v.video_id,"
		"  v.title,"
		"  v.upload_date,"
		"  v.duration,"
		"  v.language,"
		"  v.fetched_at,"
		"  v.transcript_formatted,"
		"  v.summary_short,"
		"  v.summary_full,"
		"  COALESCE("
		"    (SELECT name FROM channel_names cn "
		"     WHERE cn.channel_id = v.channel_id AND cn.name_type = 'fullname' LIMIT 1),"
		"    (SELECT name FROM channel_names cn "
		"     WHERE cn.channel_id = v.channel_id AND cn.name_type = 'handle' LIMIT 1),"
		"    v.channel_id"
		"  ) AS channel,"
		"  v.description,"
		"  v.raw_transcript,"
		"  v.raw_only,"
		"  v.updated_at "
		"FROM videos v "
		"WHERE v.raw_only = 0 OR v.raw_only IS NULL",
		NULL, NULL, NULL);

	/* Drillthrough: videos_done -> videos via video_id */
	sqlite3_exec(db,
		"INSERT OR REPLACE INTO _browse_config (key, value) "
		"VALUES ('view_drillthrough:videos_done', "
		"'video_id:videos:SELECT * FROM videos WHERE video_id = ?')",
		NULL, NULL, NULL);

	/* Drop vestigial transcript column */
	sqlite3_exec(db, "ALTER TABLE videos DROP COLUMN transcript", NULL, NULL, NULL);

	queue_state_init_table(db);
}

/* ── Helpers for nullable DB strings ── */

static char *db_text(sqlite3_stmt *st, int col)
{
	const char *s = (const char *)sqlite3_column_text(st, col);
	return (s && *s) ? strdup(s) : NULL;
}

#define EMPTY(s) (!(s) || !*(s))

/* Replace dst with src if dst is empty. Takes ownership of src. */
static void fill(char **dst, char *src, bool *changed)
{
	if (EMPTY(*dst) && !EMPTY(src)) { free(*dst); *dst = src; *changed = true; }
	else free(src);
}

/* ── process_video ── */

static int process_video(const char *video_id, sqlite3 *db, bool no_summary)
{
	char *title = NULL, *upload_date = NULL, *duration = NULL;
	char *description = NULL, *channel_id = NULL, *language = NULL;
	char *raw_transcript = NULL, *transcript_formatted = NULL;
	char *summary_short = NULL, *summary_full = NULL;
	char *fetched_at = NULL, *updated_at = NULL;
	char *channel_name = NULL, *channel_handle = NULL;
	int raw_only = 0;
	bool changed = false;

	/* Load existing row */
	sqlite3_stmt *st;
	sqlite3_prepare_v2(db,
		"SELECT title, upload_date, duration, description, channel_id, "
		"language, raw_transcript, transcript_formatted, summary_short, "
		"summary_full, fetched_at, raw_only, updated_at "
		"FROM videos WHERE video_id = ?", -1, &st, NULL);
	sqlite3_bind_text(st, 1, video_id, -1, SQLITE_STATIC);
	if (sqlite3_step(st) == SQLITE_ROW) {
		title = db_text(st, 0); upload_date = db_text(st, 1);
		duration = db_text(st, 2); description = db_text(st, 3);
		channel_id = db_text(st, 4); language = db_text(st, 5);
		raw_transcript = db_text(st, 6); transcript_formatted = db_text(st, 7);
		summary_short = db_text(st, 8); summary_full = db_text(st, 9);
		fetched_at = db_text(st, 10);
		raw_only = sqlite3_column_int(st, 11);
		updated_at = db_text(st, 12);
	}
	sqlite3_finalize(st);
	/* "[timeout]" markers are written when a video hits the 408 give-up
	 * threshold. Treat them as empty here so --fix retries the fetch;
	 * if it times out 4× again the marker gets re-stamped. (Other "[…]"
	 * markers — e.g. "[Subtitles are disabled]" from 404 — are left as
	 * permanent.) */
	if (raw_transcript && strcmp(raw_transcript, "[timeout]") == 0) {
		free(raw_transcript);
		raw_transcript = NULL;
		changed = true;
	}
	int old_raw_only = raw_only;
	bool row_exists = (fetched_at != NULL);
	/* raw_only=0 is sticky: once a video has been fully summarized it
	 * stays that way. Channel/bulk downloads set raw_only=1 on first
	 * sight; later --full (or any no_summary=false pass) promotes
	 * 1 → 0. We never demote 0 → 1. */
	if (!row_exists)
		raw_only = no_summary ? 1 : 0;
	else if (old_raw_only == 1 && !no_summary)
		raw_only = 0;
	/* else: leave as-is */
	if (raw_only != old_raw_only) changed = true;

	if (!fetched_at) {
		time_t now = time(NULL);
		struct tm *tm = localtime(&now);
		fetched_at = malloc(32);
		strftime(fetched_at, 32, "%Y-%m-%dT%H:%M:%S", tm);
	}
	/* First fetch: seed updated_at so it's never NULL */
	if (!updated_at)
		updated_at = strdup(fetched_at);

	/* Live one-line output. Each step prints its label (and cost/error) as
	 * soon as it finishes, flushed so progress is visible. The title is
	 * shown right after the video id (either from cache, or once newly
	 * fetched as part of metadata):
	 *
	 *   VIDEOID Title metadata transcript formatting $0.03 ...
	 *
	 * When the title was learned this run we omit the "metadata" label
	 * since printing the title already implies the fetch happened. */
	bool had_title = !EMPTY(title);
	if (quiet < 2) {
		printf("%s", video_id);
		if (had_title) printf(" %s", title);
		fflush(stdout);
	}

	/* Fix metadata if missing */
	bool desc_truncated = description && strlen(description) <= 200;
	if (EMPTY(title) || EMPTY(upload_date) || EMPTY(duration) ||
	    EMPTY(description) || EMPTY(channel_id) || desc_truncated) {
		g_last_http_error[0] = '\0';
		Metadata m = fetch_youtube_metadata(video_id);
		if (quiet < 2) {
			if (g_last_http_error[0]) {
				printf(" metadata:%s", g_last_http_error);
			} else if (!had_title && !EMPTY(m.title)) {
				printf(" %s", m.title);
			} else {
				printf(" metadata");
			}
			fflush(stdout);
		}
		fill(&title, m.title, &changed); m.title = NULL;
		fill(&upload_date, m.upload_date, &changed); m.upload_date = NULL;
		fill(&duration, m.duration, &changed); m.duration = NULL;
		if (EMPTY(description) || (desc_truncated && m.description &&
		    strlen(m.description) > strlen(description))) {
			free(description);
			description = m.description;
			changed = true;
		} else {
			free(m.description);
		}
		m.description = NULL;
		fill(&channel_id, m.channel_id, &changed); m.channel_id = NULL;
		channel_name = m.channel_name; m.channel_name = NULL;
		channel_handle = m.channel_handle; m.channel_handle = NULL;
		metadata_free(&m);
	}

	/* Channel names tracking */
	if (!EMPTY(channel_id)) {
		if (!channel_name) {
			sqlite3_prepare_v2(db,
				"SELECT name FROM channel_names WHERE channel_id = ? "
				"AND name_type = 'fullname' ORDER BY timestamp DESC LIMIT 1",
				-1, &st, NULL);
			sqlite3_bind_text(st, 1, channel_id, -1, SQLITE_STATIC);
			bool found = sqlite3_step(st) == SQLITE_ROW;
			sqlite3_finalize(st);
			if (!found) {
				g_last_http_error[0] = '\0';
				Metadata m = fetch_youtube_metadata(video_id);
				if (g_last_http_error[0] && quiet < 2) {
					printf(" channel:%s", g_last_http_error);
					fflush(stdout);
				}
				channel_name = m.channel_name; m.channel_name = NULL;
				channel_handle = m.channel_handle; m.channel_handle = NULL;
				metadata_free(&m);
			}
		}
		if (channel_name) {
			sqlite3_prepare_v2(db,
				"SELECT name FROM channel_names WHERE channel_id = ? "
				"AND name_type = 'fullname' ORDER BY timestamp DESC LIMIT 1",
				-1, &st, NULL);
			sqlite3_bind_text(st, 1, channel_id, -1, SQLITE_STATIC);
			bool update = true;
			if (sqlite3_step(st) == SQLITE_ROW) {
				const char *cur = (const char *)sqlite3_column_text(st, 0);
				if (cur && strcmp(cur, channel_name) == 0) update = false;
			}
			sqlite3_finalize(st);
			if (update) {
				sqlite3_prepare_v2(db,
					"INSERT INTO channel_names (channel_id, name_type, name, timestamp) "
					"VALUES (?, 'fullname', ?, ?)", -1, &st, NULL);
				sqlite3_bind_text(st, 1, channel_id, -1, SQLITE_STATIC);
				sqlite3_bind_text(st, 2, channel_name, -1, SQLITE_STATIC);
				sqlite3_bind_text(st, 3, fetched_at, -1, SQLITE_STATIC);
				sqlite3_step(st);
				sqlite3_finalize(st);
			}
		}
		if (channel_handle) {
			sqlite3_prepare_v2(db,
				"SELECT name FROM channel_names WHERE channel_id = ? "
				"AND name_type = 'handle' ORDER BY timestamp DESC LIMIT 1",
				-1, &st, NULL);
			sqlite3_bind_text(st, 1, channel_id, -1, SQLITE_STATIC);
			bool update = true;
			if (sqlite3_step(st) == SQLITE_ROW) {
				const char *cur = (const char *)sqlite3_column_text(st, 0);
				if (cur && strcmp(cur, channel_handle) == 0) update = false;
			}
			sqlite3_finalize(st);
			if (update) {
				sqlite3_prepare_v2(db,
					"INSERT INTO channel_names (channel_id, name_type, name, timestamp) "
					"VALUES (?, 'handle', ?, ?)", -1, &st, NULL);
				sqlite3_bind_text(st, 1, channel_id, -1, SQLITE_STATIC);
				sqlite3_bind_text(st, 2, channel_handle, -1, SQLITE_STATIC);
				sqlite3_bind_text(st, 3, fetched_at, -1, SQLITE_STATIC);
				sqlite3_step(st);
				sqlite3_finalize(st);
			}
		}
	}

	/* Fix raw transcript if missing */
	if (EMPTY(raw_transcript)) {
		g_last_http_error[0] = '\0';
		char *lang = NULL;
		char *rt = fetch_raw_transcript(video_id, &lang);
		if (quiet < 2) {
			if (g_last_http_error[0])
				printf(" transcript:%s", g_last_http_error);
			else
				printf(" transcript");
			fflush(stdout);
		}
		if (rt) { free(raw_transcript); raw_transcript = rt; changed = true; }
		if (lang) { free(language); language = lang; changed = true; }
	}

	/* Build cached prefix for Claude calls */
	char *cached_prefix = NULL;
	double video_cost = 0;
	bool needs_format = EMPTY(transcript_formatted) && !EMPTY(raw_transcript);
	bool needs_full = EMPTY(summary_full) && !EMPTY(raw_transcript);
	bool needs_short = EMPTY(summary_short) && !EMPTY(raw_transcript);

	if (raw_only) {
		needs_format = false;
		needs_full = false;
		needs_short = false;
	}

	if (!EMPTY(raw_transcript) && (needs_format || needs_full || needs_short)) {
		char *stripped = strip_timestamps(raw_transcript);
		if (asprintf(&cached_prefix, "Title: %s\nDescription: %s\n\nTranscript:\n%s",
			title ? title : "", description ? description : "", stripped) < 0)
			cached_prefix = NULL;
		else
			sanitize_utf8(cached_prefix);
		free(stripped);
	}

	/* Generate formatted transcript */
	if (needs_format) {
		if (quiet < 2) {
			printf(" formatting");
			fflush(stdout);
		}
		g_last_http_error[0] = '\0';
		g_last_cost = 0;
		char *raw = generate_with_claude(
			"Clean up this AI-generated transcript for readability. "
			"Correct AI transcription artifacts like misheard names "
			"(e.g., 'Dr. Brite' to 'Dr. Bright'), spelling errors "
			"(e.g., 'capiscum' to 'capsicum'), grammar, and punctuation. "
			"Group into logical paragraphs, break run-on sentences, "
			"remove fillers where they disrupt flow. Keep content faithful.",
			cached_prefix, model, 16000);
		if (g_last_http_error[0]) {
			if (quiet < 2) printf(":%s", g_last_http_error);
		} else {
			if (quiet < 2) printf(" $%.4f", g_last_cost);
			video_cost += g_last_cost;
		}
		if (quiet < 2) fflush(stdout);
		free(transcript_formatted);
		transcript_formatted = wordwrap(raw);
		free(raw);
		changed = true;
	}

	/* Generate full summary */
	if (needs_full) {
		if (quiet < 2) {
			printf(" full summary");
			fflush(stdout);
		}
		g_last_http_error[0] = '\0';
		g_last_cost = 0;
		char *raw = generate_with_claude(
			"Create a detailed full summary of this video. Cover all major "
			"sections, arguments, and insights in a structured narrative. "
			"Make it nicely formatted with headings, paragraphs, and bullets "
			"where appropriate.",
			cached_prefix, model, 16000);
		if (g_last_http_error[0]) {
			if (quiet < 2) printf(":%s", g_last_http_error);
		} else {
			if (quiet < 2) printf(" $%.4f", g_last_cost);
			video_cost += g_last_cost;
		}
		if (quiet < 2) fflush(stdout);
		free(summary_full);
		summary_full = wordwrap(raw);
		free(raw);
		changed = true;
	}

	/* Generate short summary */
	if (needs_short) {
		if (quiet < 2) {
			printf(" short summary");
			fflush(stdout);
		}
		g_last_http_error[0] = '\0';
		g_last_cost = 0;
		char *raw = generate_with_claude(
			"Create a concise one-paragraph summary of this video. "
			"Capture key points, main ideas, and conclusions.",
			cached_prefix, model, 500);
		if (g_last_http_error[0]) {
			if (quiet < 2) printf(":%s", g_last_http_error);
		} else {
			if (quiet < 2) printf(" $%.4f", g_last_cost);
			video_cost += g_last_cost;
		}
		if (quiet < 2) fflush(stdout);
		free(summary_short);
		summary_short = wordwrap(raw);
		free(raw);
		changed = true;
	}

	free(cached_prefix);
	if (quiet < 2) {
		if (video_cost > 0)
			printf(" total $%.4f", video_cost);
		printf("\n");
		fflush(stdout);
	}
	if (needs_short && !EMPTY(summary_short) && quiet == 0) {
		size_t slen = strlen(summary_short);
		printf("%s%s", summary_short, summary_short[slen - 1] == '\n' ? "" : "\n");
		fflush(stdout);
	}

	/* Set updated_at only if data changed */
	if (changed) {
		free(updated_at);
		time_t now = time(NULL);
		struct tm *tm = localtime(&now);
		updated_at = malloc(32);
		strftime(updated_at, 32, "%Y-%m-%dT%H:%M:%S", tm);
	}

	/* Upsert */
	sqlite3_prepare_v2(db,
		"INSERT OR REPLACE INTO videos "
		"(video_id, title, upload_date, duration, description, channel_id, "
		"language, raw_transcript, transcript_formatted, summary_short, "
		"summary_full, fetched_at, raw_only, updated_at) "
		"VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		-1, &st, NULL);
	sqlite3_bind_text(st,  1, video_id, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  2, title, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  3, upload_date, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  4, duration, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  5, description, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  6, channel_id, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  7, language, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  8, raw_transcript, -1, SQLITE_STATIC);
	sqlite3_bind_text(st,  9, transcript_formatted, -1, SQLITE_STATIC);
	sqlite3_bind_text(st, 10, summary_short, -1, SQLITE_STATIC);
	sqlite3_bind_text(st, 11, summary_full, -1, SQLITE_STATIC);
	sqlite3_bind_text(st, 12, fetched_at, -1, SQLITE_STATIC);
	sqlite3_bind_int(st, 13, raw_only);
	sqlite3_bind_text(st, 14, updated_at, -1, SQLITE_STATIC);
	sqlite3_step(st);
	sqlite3_finalize(st);

	/* Determine result for batch loop */
	int result = RESULT_OK;
	if (g_last_http_code == 402)
		result = RESULT_CREDITS;
	else if (g_last_http_code == 408)
		result = RESULT_TIMEOUT;
	else if (!raw_transcript || !*raw_transcript)
		result = RESULT_TRANSIENT;
	else if (raw_transcript[0] == '[')
		result = RESULT_PERMANENT;

	free(title); free(upload_date); free(duration); free(description);
	free(channel_id); free(language); free(raw_transcript);
	free(transcript_formatted); free(summary_short); free(summary_full);
	free(fetched_at); free(updated_at); free(channel_name); free(channel_handle);
	return result;
}

/* ── Batch processing with circular retry queue ── */

static void run_batch(VideoQueue *queue, sqlite3 *db, Backoff *bo,
                      bool no_summary, const char *queue_name)
{
	int total = queue->count;
	/* Resume + per-video progress prefix only matter for actual batches.
	 * For a queue of one (the unified single-video path) there's nothing
	 * to resume, and the "[0 done, 1 remaining of 1]" prefix is just
	 * noise — so suppress the bookkeeping when total == 1. */
	bool track = total > 1;
	if (track) {
		char *cursor = queue_state_load(db, queue_name);
		if (cursor) {
			queue_rotate_to(queue, cursor);
			if (quiet < 2) printf("Resuming after %s\n", cursor);
			free(cursor);
		}
	}

	int done = 0;
	int timed_out_skipped = 0;
	double tmo_delay = bo->min_delay;

	while (queue->count > 0 && !g_interrupted) {
		int prev_timeouts = 0;
		char *vid = queue_pop(queue, &prev_timeouts);
		if (track && quiet < 2) {
			printf("[%d done, %d remaining of %d] ",
				done, queue->count + 1, total);
			fflush(stdout);
		}

		if (track) queue_state_save(db, queue_name, vid);
		int result = process_video(vid, db, no_summary);

		switch (result) {
		case RESULT_OK:
			done++;
			backoff_success(bo);
			tmo_delay *= 0.99;
			if (tmo_delay < bo->min_delay) tmo_delay = bo->min_delay;
			break;
		case RESULT_PERMANENT:
			done++;
			backoff_success(bo);
			tmo_delay *= 0.99;
			if (tmo_delay < bo->min_delay) tmo_delay = bo->min_delay;
			break;
		case RESULT_CREDITS:
			if (quiet < 3)
				printf("Out of transcriptapi.com credits. "
					"Top up at https://transcriptapi.com to continue.\n");
			/* Don't mark remaining as failed — leave for retry after top-up */
			free(vid);
			goto batch_done;
		case RESULT_TIMEOUT: {
			int new_timeouts = prev_timeouts + 1;
			if (new_timeouts >= TIMEOUT_GIVE_UP_AFTER) {
				timed_out_skipped++;
				if (quiet < 2)
					printf("  timed out %d times — giving up on this video\n",
						new_timeouts);
				sqlite3_stmt *st;
				sqlite3_prepare_v2(db,
					"UPDATE videos SET raw_transcript = ? "
					"WHERE video_id = ?", -1, &st, NULL);
				sqlite3_bind_text(st, 1, "[timeout]", -1, SQLITE_STATIC);
				sqlite3_bind_text(st, 2, vid, -1, SQLITE_STATIC);
				sqlite3_step(st);
				sqlite3_finalize(st);
				/* tmo_delay still bumps so we don't hammer the API */
			} else {
				queue_push_n(queue, vid, new_timeouts);
				if (quiet < 2)
					printf("  timed out (%d/%d) — re-queued (%d remaining)\n",
						new_timeouts, TIMEOUT_GIVE_UP_AFTER, queue->count);
			}
			tmo_delay *= 1.5;
			if (tmo_delay > TIMEOUT_BACKOFF_CAP)
				tmo_delay = TIMEOUT_BACKOFF_CAP;
			break;
		}
		case RESULT_TRANSIENT:
			queue_push(queue, vid);
			if (quiet < 2)
				printf("  failed — re-queued (%d remaining)\n", queue->count);
			backoff_failure(bo);
			if (backoff_should_give_up(bo)) {
				if (quiet < 3)
					printf("Giving up: 4 failures at max backoff\n");
				/* Mark remaining with error detail */
				for (int i = 0; i < queue->count; i++) {
					char marker[100];
					if (g_last_http_detail[0])
						snprintf(marker, sizeof(marker), "[%.95s]",
							g_last_http_detail);
					else
						snprintf(marker, sizeof(marker),
							"[download failed]");
					sqlite3_stmt *st;
					sqlite3_prepare_v2(db,
						"UPDATE videos SET raw_transcript = ? "
						"WHERE video_id = ?", -1, &st, NULL);
					sqlite3_bind_text(st, 1, marker, -1, SQLITE_STATIC);
					sqlite3_bind_text(st, 2, queue->ids[i], -1,
						SQLITE_STATIC);
					sqlite3_step(st);
					sqlite3_finalize(st);
				}
				free(vid);
				goto batch_done;
			}
			break;
		}
		free(vid);

		if (queue->count > 0 && !g_interrupted) {
			int delay;
			if (result == RESULT_TIMEOUT)
				delay = (int)(tmo_delay + 0.5);
			else
				delay = backoff_jittered_delay(bo);
			wait_with_countdown(delay);
		}
	}

batch_done:
	if (g_interrupted) {
		if (quiet < 3) printf("\nInterrupted — will resume from saved position\n");
	} else {
		queue_state_clear(db, queue_name);
	}

	int gave_up = queue->count;
	if (quiet < 2) {
		if (timed_out_skipped > 0)
			printf("Done: %d processed, %d timed out (skipped), %d gave up\n",
				done, timed_out_skipped, gave_up);
		else
			printf("Done: %d processed, %d gave up\n", done, gave_up);
	}
}

/* ── main ── */

static bool is_arg(const char *a, const char *opt)
{
	size_t n = strlen(opt);
	return strncmp(a, opt, n) == 0 && a[n] == '\0';
}

static const char *is_arg_val(const char *a, const char *opt)
{
	size_t n = strlen(opt);
	if (strncmp(a, opt, n) == 0 && a[n] == '=')
		return a + n + 1;
	return NULL;
}

static void bind_filter_params(sqlite3_stmt *st, int start_idx,
                               char **fv, int nfv, char **fc, int nfc)
{
	int idx = start_idx;
	for (int i = 0; i < nfv; i++)
		sqlite3_bind_text(st, idx++, fv[i], -1, SQLITE_STATIC);
	for (int i = 0; i < nfc; i++)
		sqlite3_bind_text(st, idx++, fc[i], -1, SQLITE_STATIC);
}

int main(int argc, char **argv)
{
	bool browse = false, fix = false, full_mode = false, no_summary = false;
	const char *skip_str = NULL;
	int opt_max_backoff = 1800, opt_min_delay = 5, opt_initial_delay = 10;
	char **urls = NULL;
	int nurls = 0;

	for (int i = 1; i < argc; i++) {
		const char *a = argv[i], *v;
		if (is_arg(a, "--browse") || is_arg(a, "-b")) {
			browse = true;
		} else if (is_arg(a, "--fix") || is_arg(a, "-f")) {
			fix = true;
		} else if (is_arg(a, "--full") || is_arg(a, "-F")) {
			full_mode = true;
		} else if (is_arg(a, "--opus")) {
			struct model_config *mc = find_model("opus");
			model = (mc && mc->name) ? mc->name : "claude-opus-4-8";
			model_from_cli = true;
		} else if (is_arg(a, "--fable")) {
			struct model_config *mc = find_model("fable");
			model = (mc && mc->name) ? mc->name : "claude-fable-5";
			model_from_cli = true;
		} else if (is_arg(a, "--haiku")) {
			struct model_config *mc = find_model("haiku");
			model = (mc && mc->name) ? mc->name : "claude-haiku-4-5";
			model_from_cli = true;
		} else if (is_arg(a, "--sonnet")) {
			struct model_config *mc = find_model("sonnet");
			model = (mc && mc->name) ? mc->name : "claude-sonnet-4-6";
			model_from_cli = true;
		} else if (is_arg(a, "--flash")) {
			struct model_config *mc = find_model("flash");
			model = (mc && mc->name) ? mc->name : "deepseek-v4-flash";
			model_from_cli = true;
		} else if (is_arg(a, "--pro")) {
			struct model_config *mc = find_model("pro");
			model = (mc && mc->name) ? mc->name : "deepseek-v4-pro";
			model_from_cli = true;
		} else if (is_arg(a, "--model") || is_arg(a, "-m")) {
			if (++i < argc) {
				struct model_config *mc = find_model(argv[i]);
				model = (mc && mc->name) ? mc->name : argv[i];
				model_from_cli = true;
			}
		} else if ((v = is_arg_val(a, "--model"))) {
			struct model_config *mc = find_model(v);
			model = (mc && mc->name) ? mc->name : v;
			model_from_cli = true;
		} else if (is_arg(a, "--api-key") || is_arg(a, "-k")) {
			if (++i < argc) { api_key_file = argv[i]; api_key_from_cli = true; }
		} else if ((v = is_arg_val(a, "--api-key"))) {
			api_key_file = v; api_key_from_cli = true;
		} else if (is_arg(a, "--skip") || is_arg(a, "-s")) {
			if (++i < argc) skip_str = argv[i];
		} else if ((v = is_arg_val(a, "--skip"))) {
			skip_str = v;
		} else if (is_arg(a, "--no-summary") || is_arg(a, "-n")) {
			no_summary = true;
		} else if (is_arg(a, "--quiet")) {
			quiet++;
		} else if (a[0] == '-' && a[1] == 'q' && strspn(a + 1, "q") == strlen(a + 1)) {
			quiet += (int)strlen(a + 1);
		} else if (is_arg(a, "--max-backoff")) {
			if (++i < argc) opt_max_backoff = atoi(argv[i]);
		} else if ((v = is_arg_val(a, "--max-backoff"))) {
			opt_max_backoff = atoi(v);
		} else if (is_arg(a, "--min-delay")) {
			if (++i < argc) opt_min_delay = atoi(argv[i]);
		} else if ((v = is_arg_val(a, "--min-delay"))) {
			opt_min_delay = atoi(v);
		} else if (is_arg(a, "--initial-delay")) {
			if (++i < argc) opt_initial_delay = atoi(argv[i]);
		} else if ((v = is_arg_val(a, "--initial-delay"))) {
			opt_initial_delay = atoi(v);
		} else if (is_arg(a, "--version") || is_arg(a, "-V")) {
			printf("ytran 1.2\n");
			return 0;
		} else if (is_arg(a, "--help") || is_arg(a, "-h")) {
			printf("Usage: ytran [OPTIONS] [URL_OR_ID_OR_CHANNEL ...]\n"
			       "  --browse            Browse the transcript database\n"
			       "  --fix [URL ...]     Fill in missing fields (raw_only respected).\n"
			       "                      URLs/channels scope the operation.\n"
			       "  --full [URL ...] Like --fix, but promotes raw-only videos to\n"
			       "                      full summaries. Respects --no-summary.\n"
			       "  --opus              Use claude-opus-4-8\n"
			       "  --fable             Use claude-fable-5\n"
			       "  --haiku             Use claude-haiku-4-5\n"
			       "  --sonnet            Use claude-sonnet-4-6\n"
			       "  --flash             Use deepseek-v4-flash\n"
			       "  --pro               Use deepseek-v4-pro\n"
			       "  --model MODEL       Model name [%s]\n"
			       "  --api-key FILE      Override API key file (auto: model prefix)\n"
			       "  --no-summary        Fetch metadata and transcript only\n"
			       "  -q, --quiet         Suppress printing short summary (-qq: also\n"
			       "                      suppress progress/status lines; -qqq: also\n"
			       "                      suppress non-fatal batch notices)\n"
			       "  --skip IDs          Comma-separated video IDs to skip\n"
			       "  --max-backoff SECS  Backoff ceiling for batch modes [1800]\n"
			       "  --min-delay SECS    Minimum inter-request delay [5]\n"
			       "  --initial-delay SECS Starting delay [10]\n"
			       "  --version           Show version\n"
			       "\nChannel URLs (@handle, /channel/, /c/, /user/) auto-expand.\n",
			       model);
			return 0;
		} else if (a[0] == '-') {
			fprintf(stderr, "Unknown option: %s\n", a);
			return 1;
		} else {
			urls = realloc(urls, (nurls + 1) * sizeof(char *));
			urls[nurls++] = argv[i];
		}
	}

	/* The default model: default = "..." in ytran.conf */
	load_models_file();
	if (!model_from_cli) {
		const char *def = conf.default_model;
		if (def) {
			struct model_config *mc = find_model(def);
			model = (mc && mc->name) ? mc->name : def;
		}
	}

	/* Build DB path */
	char *xdg = xdg_data_home();
	char *db_dir = NULL, *db_file = NULL;
	if (asprintf(&db_dir, "%s/ytran", xdg) < 0 ||
	    asprintf(&db_file, "%s/youtube-transcripts.db", db_dir) < 0) {
		fprintf(stderr, "Out of memory\n");
		return 1;
	}
	free(xdg);

	/* no arguments at all: default to browse */
	if (!fix && !full_mode && !browse && nurls < 1)
		browse = true;

	/* browse-only: no URLs to process, open DB briefly to ensure views
	 * and config tables exist, then hand off to the browser. */
	if (browse && !fix && !full_mode && nurls < 1) {
		mkdir(db_dir, 0755);
		sqlite3 *browse_db;
		if (sqlite3_open(db_file, &browse_db) == SQLITE_OK) {
			db_init(browse_db);
			sqlite3_close(browse_db);
		}
		execlp("browse-sqlite3", "browse-sqlite3", db_file, "videos_done", (char *)NULL);
		perror("browse-sqlite3");
		return 1;
	}

	/* Read API keys */
	char *home = getenv("HOME");
	char path[512];
	snprintf(path, sizeof(path), "%s/.youtubetotranscript_api_key", home);
	transcript_api_key = read_file_trimmed(path);
	snprintf(path, sizeof(path), "%s/.anthropic_api_key", home);
	anthropic_api_key = read_file_trimmed(path);
	snprintf(path, sizeof(path), "%s/.deepseek_api_key", home);
	deepseek_api_key = read_file_trimmed(path);
	if (!transcript_api_key) {
		fprintf(stderr, "Error: %s/.youtubetotranscript_api_key not found\n", home);
		fprintf(stderr, "Get a key at https://transcriptapi.com and save it to that file.\n");
		return 1;
	}
	if (!no_summary) {
		/* Validate LLM key is available for selected model */
		if (api_key_file) {
			char *k = read_key_file(api_key_file);
			if (!k) {
				fprintf(stderr, "Error: %s not found\n", api_key_file);
				return 1;
			}
			free(k);
		} else {
			struct model_config *mc = find_model(model);
			if (mc && mc->api_key_file) {
				char *k = read_key_file(mc->api_key_file);
				if (!k) {
					fprintf(stderr, "Error: %s not found (from [%s] api_key_file)\n",
						mc->api_key_file, mc->section);
					return 1;
				}
				free(k);
			} else if (!mc || !mc->api_key) {
				/* Auto-detect: check the default key file for this model prefix */
				const char *want = strncmp(model, "deepseek-", 9) == 0
					? "~/.deepseek_api_key" : "~/.anthropic_api_key";
				const char *k = strncmp(model, "deepseek-", 9) == 0
					? deepseek_api_key : anthropic_api_key;
				if (!k) {
					fprintf(stderr, "Error: %s not found (model %s requires it)\n",
						want, model);
					fprintf(stderr, "Use --api-key FILE or configure [%s] in ~/.config/ytran/ytran.conf\n",
						find_model(model) ? find_model(model)->section : "pro");
					return 1;
				}
			}
		}
	}

	/* Create DB directory and open */
	mkdir(db_dir, 0755);
	sqlite3 *db;
	if (sqlite3_open(db_file, &db) != SQLITE_OK) {
		fprintf(stderr, "Cannot open database: %s\n", sqlite3_errmsg(db));
		return 1;
	}
	db_init(db);

	curl_global_init(CURL_GLOBAL_DEFAULT);

	/* Parse skip IDs into array */
	char **skip_ids = NULL;
	int nskip = 0;
	if (skip_str) {
		char *tmp = strdup(skip_str);
		for (char *tok = strtok(tmp, ","); tok; tok = strtok(NULL, ",")) {
			while (*tok == ' ') tok++;
			skip_ids = realloc(skip_ids, (nskip + 1) * sizeof(char *));
			skip_ids[nskip++] = strdup(tok);
		}
		free(tmp);
	}

	/* Set up for batch modes */
	srand(time(NULL));
	struct sigaction sa = { .sa_handler = sigint_handler };
	sigaction(SIGINT, &sa, NULL);
	Backoff bo;
	backoff_init(&bo, opt_min_delay, opt_max_backoff, opt_initial_delay, 3, 2);

	if (fix || full_mode) {
		/* Two queues:
		 *   Full queue  — raw_only=0/NULL videos with any gap. Run with
		 *                 no_summary=false so missing summaries get filled.
		 *   Raw queue   — raw_only=1 videos with missing metadata or raw
		 *                 transcript only (summary fields are expected to
		 *                 be empty). Run with no_summary=true to preserve
		 *                 raw_only and skip Claude calls.
		 *   --full  — single queue over everything, no_summary=false,
		 *                 promoting raw_only videos to full summaries.
		 *
		 * URLs (video URLs/IDs and channel URLs) scope the operation:
		 * with URLs, only matching rows are queued. */
		char **fv = NULL; int nfv = 0;  /* video_id filter */
		char **fc = NULL; int nfc = 0;  /* channel_id filter */
		for (int i = 0; i < nurls; i++) {
			if (is_channel_url(urls[i])) {
				char *cid = resolve_channel_id_from_url(urls[i], db);
				if (cid) {
					fc = realloc(fc, (nfc + 1) * sizeof(char *));
					fc[nfc++] = cid;
				}
			} else {
				char *vid = extract_youtube_id(urls[i]);
				if (vid) {
					fv = realloc(fv, (nfv + 1) * sizeof(char *));
					fv[nfv++] = vid;
				}
			}
		}
		bool has_filter = (nfv + nfc) > 0;
		/* Build " AND (video_id IN (?,?,...) OR channel_id IN (?,?,...))" or "". */
		char *filter = NULL;
		if (has_filter) {
			Buf fb;
			buf_init(&fb);
			buf_append(&fb, " AND (", 6);
			if (nfv > 0) {
				buf_append(&fb, "video_id IN (", 13);
				for (int i = 0; i < nfv; i++) {
					if (i) buf_append(&fb, ",", 1);
					buf_append(&fb, "?", 1);
				}
				buf_append(&fb, ")", 1);
			}
			if (nfc > 0) {
				if (nfv > 0) buf_append(&fb, " OR ", 4);
				buf_append(&fb, "channel_id IN (", 15);
				for (int i = 0; i < nfc; i++) {
					if (i) buf_append(&fb, ",", 1);
					buf_append(&fb, "?", 1);
				}
				buf_append(&fb, ")", 1);
			}
			buf_append(&fb, ")", 2); /* includes NUL */
			filter = fb.data;
		} else {
			filter = strdup("");
		}

		sqlite3_stmt *st;
		VideoQueue fullq, rawq;
		queue_init(&fullq);
		queue_init(&rawq);

		const char *full_pred = full_mode
			? ""
			: "(raw_only IS NULL OR raw_only = 0) AND ";
		char *full_sql;
		if (asprintf(&full_sql,
			"SELECT video_id FROM videos WHERE %s"
			"(title = '' OR upload_date = '' OR duration = '' OR description = '' OR "
			"channel_id = '' OR language = '' OR raw_transcript = '' OR "
			"raw_transcript = '[timeout]' OR "
			"transcript_formatted = '' OR summary_short = '' OR summary_full = '' OR "
			"title IS NULL OR upload_date IS NULL OR duration IS NULL OR "
			"description IS NULL OR channel_id IS NULL OR language IS NULL OR "
			"raw_transcript IS NULL OR transcript_formatted IS NULL OR "
			"summary_short IS NULL OR summary_full IS NULL OR length(description) <= 200)"
			"%s",
			full_pred, filter) < 0) full_sql = NULL;
		if (full_sql && sqlite3_prepare_v2(db, full_sql, -1, &st, NULL) == SQLITE_OK) {
			bind_filter_params(st, 1, fv, nfv, fc, nfc);
			while (sqlite3_step(st) == SQLITE_ROW) {
				const char *vid = (const char *)sqlite3_column_text(st, 0);
				bool skip = false;
				for (int i = 0; i < nskip; i++)
					if (strcmp(vid, skip_ids[i]) == 0) { skip = true; break; }
				if (!skip)
					queue_push(&fullq, vid);
			}
			sqlite3_finalize(st);
		}
		free(full_sql);

		/* Raw-only queue: only populated for plain --fix (not --full). */
		if (!full_mode) {
			char *raw_sql;
			if (asprintf(&raw_sql,
				"SELECT video_id FROM videos WHERE raw_only = 1 AND "
				"(title = '' OR upload_date = '' OR duration = '' OR description = '' OR "
				"channel_id = '' OR language = '' OR raw_transcript = '' OR "
				"raw_transcript = '[timeout]' OR "
				"title IS NULL OR upload_date IS NULL OR duration IS NULL OR "
				"description IS NULL OR channel_id IS NULL OR language IS NULL OR "
				"raw_transcript IS NULL OR length(description) <= 200)"
				"%s",
				filter) < 0) raw_sql = NULL;
			if (raw_sql && sqlite3_prepare_v2(db, raw_sql, -1, &st, NULL) == SQLITE_OK) {
				bind_filter_params(st, 1, fv, nfv, fc, nfc);
				while (sqlite3_step(st) == SQLITE_ROW) {
					const char *vid = (const char *)sqlite3_column_text(st, 0);
					bool skip = false;
					for (int i = 0; i < nskip; i++)
						if (strcmp(vid, skip_ids[i]) == 0) { skip = true; break; }
					if (!skip)
						queue_push(&rawq, vid);
				}
				sqlite3_finalize(st);
			}
			free(raw_sql);
		}

		if (fullq.count == 0 && rawq.count == 0) {
			if (quiet < 2) printf("Nothing to fix\n");
		}
		if (fullq.count > 0) {
			if (quiet < 2) printf("Found %d videos to fix\n", fullq.count);
			run_batch(&fullq, db, &bo, no_summary, "fix");
		}
		if (rawq.count > 0) {
			if (quiet < 2) printf("Found %d raw-only videos to fix\n", rawq.count);
			run_batch(&rawq, db, &bo, true, "fix-raw");
		}
		queue_free(&fullq);
		queue_free(&rawq);

		/* Populate channel_names for channels missing entries. With URL
		 * filters, scope the backfill to the requested channels only. */
		typedef struct { char *ch_id; char *vid; } ChFix;
		ChFix *ch_fixes = NULL;
		int nch = 0;
		char *ch_sql;
		if (has_filter) {
			/* Only consider channels referenced by the filtered videos. */
			Buf b;
			buf_init(&b);
			const char *prefix =
				"SELECT v.channel_id, MIN(v.video_id) "
				"FROM videos v LEFT JOIN channel_names cn ON v.channel_id = cn.channel_id "
				"WHERE v.channel_id IS NOT NULL AND v.channel_id <> '' "
				"AND cn.channel_id IS NULL";
			buf_append(&b, prefix, strlen(prefix));
			buf_append(&b, filter, strlen(filter));
			const char *suffix = " GROUP BY v.channel_id";
			buf_append(&b, suffix, strlen(suffix));
			buf_append(&b, "", 1);  /* NUL */
			ch_sql = b.data;
		} else {
			ch_sql = strdup(
				"SELECT v.channel_id, MIN(v.video_id) "
				"FROM videos v LEFT JOIN channel_names cn ON v.channel_id = cn.channel_id "
				"WHERE v.channel_id IS NOT NULL AND v.channel_id <> '' "
				"AND cn.channel_id IS NULL GROUP BY v.channel_id");
		}
		if (ch_sql && sqlite3_prepare_v2(db, ch_sql, -1, &st, NULL) == SQLITE_OK) {
			bind_filter_params(st, 1, fv, nfv, fc, nfc);
			while (sqlite3_step(st) == SQLITE_ROW) {
				ch_fixes = realloc(ch_fixes, (nch + 1) * sizeof(ChFix));
				ch_fixes[nch].ch_id = strdup((const char *)sqlite3_column_text(st, 0));
				ch_fixes[nch].vid = strdup((const char *)sqlite3_column_text(st, 1));
				nch++;
			}
			sqlite3_finalize(st);
		}
		free(ch_sql);
		for (int i = 0; i < nch; i++) {
			g_last_http_error[0] = '\0';
			Metadata m = fetch_youtube_metadata(ch_fixes[i].vid);
			if (quiet < 2) {
				if (g_last_http_error[0])
					printf("channel %s via %s: %s\n", ch_fixes[i].ch_id, ch_fixes[i].vid, g_last_http_error);
				else
					printf("channel %s via %s\n", ch_fixes[i].ch_id, ch_fixes[i].vid);
			}
			time_t now = time(NULL);
			struct tm *tm = localtime(&now);
			char ts[32];
			strftime(ts, sizeof(ts), "%Y-%m-%dT%H:%M:%S", tm);
			if (m.channel_name) {
				sqlite3_stmt *ins;
				sqlite3_prepare_v2(db,
					"INSERT INTO channel_names (channel_id, name_type, name, timestamp) "
					"VALUES (?, 'fullname', ?, ?)", -1, &ins, NULL);
				sqlite3_bind_text(ins, 1, ch_fixes[i].ch_id, -1, SQLITE_STATIC);
				sqlite3_bind_text(ins, 2, m.channel_name, -1, SQLITE_STATIC);
				sqlite3_bind_text(ins, 3, ts, -1, SQLITE_STATIC);
				sqlite3_step(ins);
				sqlite3_finalize(ins);
			}
			if (m.channel_handle) {
				sqlite3_stmt *ins;
				sqlite3_prepare_v2(db,
					"INSERT INTO channel_names (channel_id, name_type, name, timestamp) "
					"VALUES (?, 'handle', ?, ?)", -1, &ins, NULL);
				sqlite3_bind_text(ins, 1, ch_fixes[i].ch_id, -1, SQLITE_STATIC);
				sqlite3_bind_text(ins, 2, m.channel_handle, -1, SQLITE_STATIC);
				sqlite3_bind_text(ins, 3, ts, -1, SQLITE_STATIC);
				sqlite3_step(ins);
				sqlite3_finalize(ins);
			}
			metadata_free(&m);
			free(ch_fixes[i].ch_id);
			free(ch_fixes[i].vid);
		}
		free(ch_fixes);

		free(filter);
		for (int i = 0; i < nfv; i++) free(fv[i]);
		free(fv);
		for (int i = 0; i < nfc; i++) free(fc[i]);
		free(fc);
	}

	if (!fix && !full_mode && nurls > 0) {
		/* Separate channel URLs from video URLs */
		char **chan_urls = NULL;
		int nchans = 0;
		char **vid_urls = NULL;
		int nvids = 0;
		for (int i = 0; i < nurls; i++) {
			if (is_channel_url(urls[i])) {
				chan_urls = realloc(chan_urls, (nchans + 1) * sizeof(char *));
				chan_urls[nchans++] = urls[i];
			} else {
				vid_urls = realloc(vid_urls, (nvids + 1) * sizeof(char *));
				vid_urls[nvids++] = urls[i];
			}
		}

		/* Process channel URLs */
		for (int ci = 0; ci < nchans; ci++) {
			if (quiet < 2) printf("Fetching video list from: %s\n", chan_urls[ci]);
			VideoQueue chanq = expand_channel(chan_urls[ci]);
			if (quiet < 2) printf("Found %d videos\n", chanq.count);

			/* Snapshot IDs so we can look up channel_id after run_batch
			 * consumes the queue. */
			int orig_count = chanq.count;
			char **orig_ids = NULL;
			if (orig_count > 0) {
				orig_ids = malloc(orig_count * sizeof(char *));
				for (int k = 0; k < orig_count; k++)
					orig_ids[k] = strdup(chanq.ids[k]);
			}

			filter_already_downloaded(&chanq, db, false);
			if (chanq.count > 0) {
				if (quiet < 2) printf("%d videos to process\n", chanq.count);
				backoff_init(&bo, opt_min_delay, opt_max_backoff,
					opt_initial_delay, 3, 2);
				run_batch(&chanq, db, &bo, true, "channel");
			} else {
				if (quiet < 2) printf("All videos already downloaded\n");
			}

			/* Mark channel as bulk-downloaded. channel_id lives on the
			 * video rows; pick it up from the first one we can find. */
			if (orig_count > 0) {
				sqlite3_stmt *st;
				sqlite3_prepare_v2(db,
					"SELECT channel_id FROM videos "
					"WHERE video_id = ? "
					"AND channel_id IS NOT NULL AND channel_id <> ''",
					-1, &st, NULL);
				for (int k = 0; k < orig_count; k++) {
					sqlite3_bind_text(st, 1, orig_ids[k],
						-1, SQLITE_STATIC);
					if (sqlite3_step(st) == SQLITE_ROW) {
						const char *cid = (const char *)
							sqlite3_column_text(st, 0);
						if (cid && *cid) {
							char *cid_copy = strdup(cid);
							mark_channel_bulkdl(db, cid_copy);
							free(cid_copy);
							break;
						}
					}
					sqlite3_reset(st);
				}
				sqlite3_finalize(st);
				for (int k = 0; k < orig_count; k++) free(orig_ids[k]);
				free(orig_ids);
			}

			queue_free(&chanq);
		}
		free(chan_urls);

		/* Process video URLs — one or many, same path. run_batch
		 * suppresses its progress prefix and resume bookkeeping for a
		 * queue of one, so single-video output stays clean. */
		if (nvids > 0) {
			VideoQueue vidq;
			queue_init(&vidq);
			for (int i = 0; i < nvids; i++) {
				char *video_id = extract_youtube_id(vid_urls[i]);
				if (video_id) {
					queue_push(&vidq, video_id);
					free(video_id);
				}
			}
			filter_already_downloaded(&vidq, db, !no_summary);
			if (vidq.count > 0) {
				backoff_init(&bo, opt_min_delay, opt_max_backoff,
					opt_initial_delay, 3, 2);
				run_batch(&vidq, db, &bo, no_summary, "batch");
			}
			queue_free(&vidq);
		}
		free(vid_urls);
	}

	sqlite3_close(db);
	curl_global_cleanup();
	if (quiet < 2) {
		if (total_cost > 0)
			printf("Total API cost: $%.4f\n", total_cost);
		printf("Database updated: %s\n", db_file);
	}
	if (browse) {
		execlp("browse-sqlite3", "browse-sqlite3", db_file, "videos_done", (char *)NULL);
		perror("browse-sqlite3");
		return 1;
	}
	free(db_dir);
	free(db_file);
	for (int i = 0; i < nskip; i++) free(skip_ids[i]);
	free(skip_ids);
	free(transcript_api_key);
	free(anthropic_api_key);
	free(deepseek_api_key);
	free(urls);
	return 0;
}
