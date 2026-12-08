/* xrealdict - voice dictation on XREAL One Pro: daemon + command-line client in one binary.
 *
 * Microphones (IA8201 DSP, voice mode 3 = AEC + noise suppression) -> audio_service (libaudio) -> 16 kHz float take
 * in RAM -> tinyasr (Zipformer en-ru-uk, int4) on the CPU -> text: sent to the clients (launcher keyboard) and/or
 * typed into the USB host through the HID keyboard (/usrdata/opt/bin/xrealkbd).
 *
 * Daemon:   xrealdict daemon [--warm] [--keep] [--lang=auto|ru|en|uk] [--layout=..] [--threads=4] [--beam=1] [--max=30]
 * Client:   xrealdict                 one take: start, wait for the text, print it (Ctrl-C / 'xrealdict stop' ends the take)
 *           xrealdict --type          same, and type the text into the host
 *           xrealdict start|stop|cancel|toggle [type]   hotkey commands (do not wait)
 *           xrealdict key enter|tab|esc|..  a key into the host (Enter during a typed take: after its text)
 *           xrealdict open|close      keyboard session: warm microphone / model for the session (per settings)
 *           xrealdict set KEY VALUE   warm 0|1, keep 0|1, lang auto|ru|en|uk, layout ru-mac|ru-pc|en, enter 0|1,
 *                                     delay MS, beam N, threads N, max SEC
 *           xrealdict status | watch | quit
 * The client starts the daemon itself if it is not running (log: /tmp/xrealdict.log).
 *
 * Socket: abstract unix "@xrealdict", text lines. Each command gets "ok" or "error <why>". Events go to every client:
 *   state idle|loading|listening|recognizing     text <one line>     error <why>
 *
 * Settings:
 *   warm  (default 1) 0: the mic is opened on start (first audio ~1.0 s later) and closed on stop.
 *         1: between "open" and "close" the mic stays open in mode 3 and the last 0.2 s are kept as pre-roll -> instant.
 *   keep  0: the model (~52 MB) is loaded on "open" (or per take without a session) and freed on "close" / after the take.
 *         1: the model stays loaded all the time.
 * CPU: the clock ceiling is raised to 1272 MHz while loading / recognizing (DP mode keeps 504) and restored after.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#include "tinyasr.h"

#define SOCK_NAME "xrealdict"
#define LOGFILE "/tmp/xrealdict.log"
#define FIFO_REQ "/usrdata/ipc_folder/audio2cmd"
#define FIFO_REP "/usrdata/ipc_folder/cmd2audio"
#define CPU_MAX "/sys/devices/system/cpu/cpufreq/policy0/scaling_max_freq"
#define KBD "/usrdata/opt/bin/xrealkbd"
#define VOICE_MODE 3
#define BOOST_KHZ 1272000
#define PREROLL 3200 /* 0.2 s at 16 kHz */
#define MAXCLI 16

/* ---------- settings ---------- */
static const char *o_model = "/usrdata/opt/var/asr/en-ru-uk.tzf", *o_vad = "/usrdata/opt/var/asr/vad.onnx";
static char s_lang[16] = "ru", s_layout[16] = "ru-pc";
static int s_warm = 1, s_keep = 0, s_enter = 0, s_delay = 4, s_beam = 1, s_threads = 4, s_max = 30;

static double now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec + t.tv_nsec / 1e9;
}
static double t0;
static void LOG(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "[xrealdict %8.2f] ", now() - t0);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

static long read_long(const char *p) {
    FILE *f = fopen(p, "r");
    long v = -1;
    if (f) { if (fscanf(f, "%ld", &v) != 1) v = -1; fclose(f); }
    return v;
}
static void write_long(const char *p, long v) {
    FILE *f = fopen(p, "w");
    if (f) { fprintf(f, "%ld\n", v); fclose(f); }
}
static long rss_kb(void) {
    FILE *f = fopen("/proc/self/status", "r");
    char l[128];
    long v = -1;
    while (f && fgets(l, sizeof l, f)) if (!strncmp(l, "VmRSS:", 6)) v = atol(l + 6);
    if (f) fclose(f);
    return v;
}

/* ---------- clients and events ---------- */
static pthread_mutex_t g_cli_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_cli[MAXCLI];
static int g_ncli;
static void emit(const char *fmt, ...) {
    static char line[16400];
    pthread_mutex_lock(&g_cli_mu);
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line - 2, fmt, ap);
    va_end(ap);
    if (n >= 0) {
        if (n > (int)sizeof line - 2) n = sizeof line - 2;
        line[n++] = '\n';
        for (int i = 0; i < g_ncli; i++) if (send(g_cli[i], line, n, MSG_NOSIGNAL | MSG_DONTWAIT) < 0) {}
    }
    pthread_mutex_unlock(&g_cli_mu);
}

/* ---------- CPU ceiling (refcounted boost) ---------- */
static pthread_mutex_t g_cpu_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_boost;
static long g_cpu_old = -1;
static void cpu_boost(int on) {
    pthread_mutex_lock(&g_cpu_mu);
    if (on) {
        if (g_boost++ == 0) {
            g_cpu_old = read_long(CPU_MAX);
            if (g_cpu_old > 0 && g_cpu_old < BOOST_KHZ) write_long(CPU_MAX, BOOST_KHZ);
            else g_cpu_old = -1;
        }
    } else if (g_boost > 0 && --g_boost == 0 && g_cpu_old > 0) {
        write_long(CPU_MAX, g_cpu_old);
        g_cpu_old = -1;
    }
    pthread_mutex_unlock(&g_cpu_mu);
}

/* ---------- DSP voice mode via command_service FIFOs ({cmd, arg, 0 x 6}; cmd 1 get, 2 set) ----------
 * audio_service reads the same reply FIFO, so replies to other commands are skipped (matched by the cmd byte). */
static int dsp_cmd(int cmd, int arg) {
    int rd = open(FIFO_REP, O_RDONLY | O_NONBLOCK);
    if (rd < 0) return -1;
    int wr = open(FIFO_REQ, O_WRONLY | O_NONBLOCK);
    if (wr < 0) { close(rd); return -1; }
    unsigned char m[8] = {(unsigned char)cmd, (unsigned char)arg}, r[8];
    int ret = -1;
    if (write(wr, m, 8) == 8) {
        struct pollfd p = {rd, POLLIN, 0};
        double end = now() + 2.0;
        while (now() < end && poll(&p, 1, 200) >= 0) {
            ssize_t n = read(rd, r, 8);
            if (n == 8 && r[0] == cmd) { ret = r[1]; break; }
            if (n == 0) usleep(20000);
        }
    }
    close(wr);
    close(rd);
    return ret;
}

/* ---------- microphone ---------- */
enum { MIC_DROP, MIC_PREROLL, MIC_RECORD };
static float *g_buf; /* 16 kHz mono take */
static size_t g_cap, g_n;
static volatile int g_micmode = MIC_DROP;
static volatile long g_packets, g_calls;
static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
#define NTAP 31
static float g_fir[NTAP], g_hist[NTAP];
static int g_hpos, g_phase;

static void fir_init(void) {
    double sum = 0, fc = 7000.0 / 48000.0;
    for (int i = 0; i < NTAP; i++) {
        double x = i - (NTAP - 1) / 2.0, s = x == 0 ? 2 * fc : sin(2 * M_PI * fc * x) / (M_PI * x);
        g_fir[i] = (float)(s * (0.54 - 0.46 * cos(2 * M_PI * i / (NTAP - 1))));
        sum += g_fir[i];
    }
    for (int i = 0; i < NTAP; i++) g_fir[i] /= (float)sum;
}

/* 48 kHz s32 interleaved stereo (both channels carry the processed voice) -> low-pass + 3:1 -> g_buf */
static void mic_cb(void *pcm, uint64_t unused, int len) {
    (void)unused;
    g_calls++;
    int mode = g_micmode;
    if (!pcm || len <= 0 || mode == MIC_DROP) return;
    const int32_t *s = pcm;
    int frames = len / 8;
    pthread_mutex_lock(&g_mu);
    g_packets++;
    for (int i = 0; i < frames; i++) {
        g_hist[g_hpos] = s[2 * i] * (1.0f / 2147483648.0f);
        g_hpos = (g_hpos + 1) % NTAP;
        if (++g_phase == 3) {
            g_phase = 0;
            float acc = 0;
            for (int k = 0; k < NTAP; k++) acc += g_fir[k] * g_hist[(g_hpos + k) % NTAP];
            if (g_n < g_cap) g_buf[g_n++] = acc;
        }
    }
    if (mode == MIC_PREROLL && g_n >= 2 * PREROLL) {
        memmove(g_buf, g_buf + g_n - PREROLL, PREROLL * sizeof *g_buf);
        g_n = PREROLL;
    }
    pthread_mutex_unlock(&g_mu);
}

static int (*au_create)(void), (*au_setcb)(void *), (*au_start)(void), (*au_stop)(void), (*au_rel)(void), (*au_relc)(void);
static int g_mic_open, g_old_mode = -1, g_mic_retry;
static double g_mic_t;
static long g_mic_calls0;
static int libaudio_load(void) {
    dlopen("libstdc++.so.6", RTLD_NOW | RTLD_GLOBAL);
    void *au = dlopen("/lib/libaudio.so", RTLD_NOW | RTLD_GLOBAL);
    if (!au) { LOG("dlopen libaudio: %s", dlerror()); return -1; }
    au_create = (int (*)(void))dlsym(au, "NRAudioCreateIpcClient");
    au_setcb = (int (*)(void *))dlsym(au, "NRAudioMicSetCallback");
    au_start = (int (*)(void))dlsym(au, "NRAudioInStart");
    au_stop = (int (*)(void))dlsym(au, "NRAudioInStop");
    au_rel = (int (*)(void))dlsym(au, "NRAudioInRelease");
    au_relc = (int (*)(void))dlsym(au, "NRAudioReleaseIpcClient");
    return au_create && au_setcb && au_start && au_stop ? 0 : -1;
}
static void mic_open(void) {
    if (g_mic_open) return;
    int cur = dsp_cmd(1, 0);
    g_old_mode = cur >= 0 && cur != VOICE_MODE ? cur : 1;
    int r = dsp_cmd(2, VOICE_MODE);
    int rc = au_create(), rs = au_setcb((void *)mic_cb), rst = au_start();
    g_mic_open = 1;
    g_mic_t = now();
    g_mic_calls0 = g_calls;
    LOG("mic open: dsp %d -> %d (%s), client %d cb %d start %d", cur, VOICE_MODE, r >= 0 ? "ok" : "no reply", rc, rs, rst);
}
static void mic_close(void) {
    if (!g_mic_open) return;
    g_micmode = MIC_DROP;
    au_stop();
    if (au_rel) au_rel();
    if (au_relc) au_relc();
    g_mic_open = 0;
    if (g_old_mode >= 0) { int m = g_old_mode; g_old_mode = -1; LOG("mic closed, dsp mode back to %d (%s)", m, dsp_cmd(2, m) >= 0 ? "ok" : "no reply"); }
}

/* ---------- model ---------- */
static pthread_mutex_t g_model_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_model_cv = PTHREAD_COND_INITIALIZER;
static tinyasr_models *g_models;
static int g_loading;
static char g_err[256];

static void *loader(void *unused) {
    (void)unused;
    cpu_boost(1);
    double t = now();
    tinyasr_models *m = NULL;
    int fa = open(o_model, O_RDONLY), fv = open(o_vad, O_RDONLY);
    struct stat sa, sv;
    if (fa >= 0 && fv >= 0 && !fstat(fa, &sa) && !fstat(fv, &sv)) {
        void *a = mmap(NULL, sa.st_size, PROT_READ, MAP_PRIVATE, fa, 0), *v = mmap(NULL, sv.st_size, PROT_READ, MAP_PRIVATE, fv, 0);
        if (a != MAP_FAILED && v != MAP_FAILED) m = tinyasr_load(a, sa.st_size, v, sv.st_size, g_err, sizeof g_err);
        else snprintf(g_err, sizeof g_err, "mmap failed");
        if (a != MAP_FAILED) munmap(a, sa.st_size);
        if (v != MAP_FAILED) munmap(v, sv.st_size);
    } else snprintf(g_err, sizeof g_err, "cannot open %s / %s", o_model, o_vad);
    if (fa >= 0) close(fa);
    if (fv >= 0) close(fv);
    if (m) tinyasr_set_threads(m, s_threads);
    cpu_boost(0);
    pthread_mutex_lock(&g_model_mu);
    g_models = m;
    g_loading = 0;
    pthread_cond_broadcast(&g_model_cv);
    pthread_mutex_unlock(&g_model_mu);
    if (m) LOG("model loaded in %.2f s, rss %ld KB", now() - t, rss_kb());
    else LOG("model load failed: %s", g_err);
    return NULL;
}
static void model_want(void) { /* start loading in the background if not loaded */
    pthread_mutex_lock(&g_model_mu);
    if (!g_models && !g_loading) {
        pthread_t th;
        g_loading = 1;
        if (pthread_create(&th, NULL, loader, NULL) == 0) pthread_detach(th);
        else g_loading = 0;
    }
    pthread_mutex_unlock(&g_model_mu);
}
static tinyasr_models *model_wait(void) {
    pthread_mutex_lock(&g_model_mu);
    while (g_loading) pthread_cond_wait(&g_model_cv, &g_model_mu);
    tinyasr_models *m = g_models;
    pthread_mutex_unlock(&g_model_mu);
    return m;
}
static void model_drop(void) {
    pthread_mutex_lock(&g_model_mu);
    while (g_loading) pthread_cond_wait(&g_model_cv, &g_model_mu);
    if (g_models) { tinyasr_free(g_models); g_models = NULL; LOG("model freed, rss %ld KB", rss_kb()); }
    pthread_mutex_unlock(&g_model_mu);
}

/* ---------- take state machine (main thread) ---------- */
enum { ST_IDLE, ST_REC, ST_RECOG };
static int g_state = ST_IDLE, g_session, g_take_type, g_said_listening;
static volatile int g_take_enter; /* Enter asked for while the take was still being recognized */
static volatile int g_cancel;
static double g_rec0;
static long g_pk0;
static const char *st_name(int s) { return s == ST_REC ? "listening" : s == ST_RECOG ? "recognizing" : "idle"; }

static int cmp_float(const void *a, const void *b) {
    float x = *(const float *)a, y = *(const float *)b;
    return (x > y) - (x < y);
}
/* append the "text" values of a tinyasr word array (JSON) to out, space separated, on one line */
static void append_words(const char *js, char *out, size_t cap) {
    const char *p = js;
    while ((p = strstr(p, "\"text\":\""))) {
        p += 8;
        size_t n = strlen(out);
        if (n && n + 1 < cap && out[n - 1] != ' ') out[n++] = ' ';
        while (*p && *p != '"' && n + 4 < cap) {
            if (*p == '\\' && p[1]) {
                p++;
                if (*p == 'n' || *p == 'r' || *p == 't') out[n++] = ' ';
                else if (*p == 'u') {
                    unsigned cp = (unsigned)strtoul((char[5]){p[1], p[2], p[3], p[4], 0}, NULL, 16);
                    p += 4;
                    if (cp < 0x80) out[n++] = (char)cp;
                    else if (cp < 0x800) { out[n++] = (char)(0xc0 | cp >> 6); out[n++] = (char)(0x80 | (cp & 63)); }
                    else { out[n++] = (char)(0xe0 | cp >> 12); out[n++] = (char)(0x80 | (cp >> 6 & 63)); out[n++] = (char)(0x80 | (cp & 63)); }
                } else out[n++] = *p;
                p++;
            } else out[n++] = *p++;
        }
        out[n] = 0;
    }
}

/* one key / combo through xrealkbd (enter, tab, esc, bs, ctrl+a, ...), without waiting for it */
static void send_key(const char *combo) {
    pid_t pid = fork();
    if (pid == 0) {
        char arg[64];
        snprintf(arg, sizeof arg, "--key=%s", combo);
        execl(KBD, KBD, arg, (char *)NULL);
        _exit(127);
    }
}

static int g_wake[2]; /* worker -> main: recognition finished */
static void *recognizer(void *arg) {
    size_t n = (size_t)(uintptr_t)arg;
    static char text[16384];
    text[0] = 0;
    if (n > 1600) { /* gain: scale the 99.9th percentile of |x| to 0.5 (DSP output level varies a lot) */
        float *tmp = malloc(n * sizeof *tmp);
        if (tmp) {
            for (size_t i = 0; i < n; i++) tmp[i] = fabsf(g_buf[i]);
            qsort(tmp, n, sizeof *tmp, cmp_float);
            float ref = tmp[(size_t)(n * 0.999)], gain = ref > 1e-7f ? 0.5f / ref : 1.0f;
            free(tmp);
            for (size_t i = 0; i < n; i++) { float v = g_buf[i] * gain; g_buf[i] = v > 1 ? 1 : v < -1 ? -1 : v; }
        }
    }
    tinyasr_models *m = model_wait();
    if (!m) emit("error model: %s", g_err);
    else if (n > 3200 && !g_cancel) {
        const char *lang = !strcmp(s_lang, "auto") ? "ru,en,uk" : s_lang;
        cpu_boost(1);
        double ta = now();
        tinyasr_file *f = tinyasr_file_new(m, g_buf, n, lang, (uint32_t)s_beam);
        const char *js;
        while (!g_cancel && (js = tinyasr_file_next(f))) append_words(js, text, sizeof text);
        tinyasr_file_free(f);
        double tr = now() - ta;
        cpu_boost(0);
        LOG("recognized %.2f s in %.2f s (RTF %.2f, lang %s), rss %ld KB", n / 16000.0, tr, tr / (n / 16000.0), lang, rss_kb());
    }
    if (!g_cancel) {
        emit("text %s", text);
        if (g_take_type && text[0]) {
            char cmd[256];
            snprintf(cmd, sizeof cmd, KBD " --layout=%s --delay=%d%s -", s_layout, s_delay, s_enter || g_take_enter ? " --enter" : "");
            FILE *k = popen(cmd, "w");
            if (k) { fputs(text, k); int st = pclose(k); LOG("typed via xrealkbd (%d)", st); }
            else emit("error xrealkbd not started");
        }
    } else LOG("take cancelled");
    if (g_take_enter && g_take_type && !text[0] && !g_cancel) send_key("enter");
    if (write(g_wake[1], "x", 1) < 0) {}
    return NULL;
}

static void set_state(int s) { g_state = s; emit("state %s", st_name(s)); }

static int take_start(int type) {
    if (g_state != ST_IDLE) return -1;
    g_take_type = type;
    g_take_enter = 0;
    g_cancel = 0;
    if (!g_models) model_want(); /* loads while the user speaks */
    int warm = g_mic_open && s_warm && g_session;
    pthread_mutex_lock(&g_mu);
    if (!warm) g_n = 0;
    g_pk0 = g_packets;
    g_micmode = MIC_RECORD;
    pthread_mutex_unlock(&g_mu);
    mic_open();
    g_rec0 = now();
    g_state = ST_REC;
    g_said_listening = warm;
    emit(warm ? "state listening" : "state starting");
    return 0;
}
static void take_stop(int cancel) {
    if (g_state != ST_REC) return;
    pthread_mutex_lock(&g_mu);
    g_micmode = MIC_DROP;
    size_t n = g_n;
    pthread_mutex_unlock(&g_mu);
    if (!(s_warm && g_session)) mic_close();
    LOG("%s %.2f s (%ld packets), rss %ld KB", cancel ? "cancelled" : "recorded", n / 16000.0, g_packets - g_pk0, rss_kb());
    if (cancel) {
        pthread_mutex_lock(&g_mu);
        g_n = 0;
        if (g_mic_open) g_micmode = MIC_PREROLL;
        pthread_mutex_unlock(&g_mu);
        if (!s_keep && !g_session) model_drop();
        set_state(ST_IDLE);
        return;
    }
    set_state(ST_RECOG);
    pthread_t th;
    if (pthread_create(&th, NULL, recognizer, (void *)(uintptr_t)n) == 0) pthread_detach(th);
    else { emit("error no thread"); set_state(ST_IDLE); }
}
static void recog_done(void) { /* main thread, after the worker */
    pthread_mutex_lock(&g_mu);
    g_n = 0;
    if (g_mic_open) g_micmode = MIC_PREROLL;
    pthread_mutex_unlock(&g_mu);
    if (!s_keep && !g_session) model_drop();
    set_state(ST_IDLE);
}
static void session_open(void) {
    g_session = 1;
    if (!g_models) model_want();
    if (s_warm && g_state == ST_IDLE) {
        pthread_mutex_lock(&g_mu);
        g_n = 0;
        g_micmode = MIC_PREROLL;
        pthread_mutex_unlock(&g_mu);
        mic_open();
    }
}
static void session_close(void) {
    g_session = 0;
    if (g_state == ST_REC) take_stop(1);
    if (g_state == ST_IDLE) {
        mic_close();
        if (!s_keep) model_drop();
    }
}

/* ---------- command handling ---------- */
static volatile sig_atomic_t g_quit;
static void on_sig(int s) { (void)s; g_quit = 1; }

/* settings file shared with the keyboard and the launcher's Settings (key=value lines):
 *   mode=hold|toggle (keyboard only)  warm=0|1  keep=0|1  lang=ru|en|uk|auto  layout=ru-pc|...  enter=0|1  delay=MS
 * read on "open" and "start", so a change applies to the next keyboard / take without restarting the daemon */
#define CONF "/usrdata/opt/var/dictation.conf"
static void conf_load(void) {
    FILE *f = fopen(CONF, "r");
    if (!f) return;
    char line[128];
    while (fgets(line, sizeof line, f)) {
        char *v = strchr(line, '=');
        if (!v) continue;
        *v++ = 0;
        v[strcspn(v, "\r\n \t")] = 0;
        int iv = atoi(v);
        if (!strcmp(line, "warm")) s_warm = !!iv;
        else if (!strcmp(line, "keep")) { if (iv && !s_keep) model_want(); s_keep = !!iv; }
        else if (!strcmp(line, "lang") && (!strcmp(v, "ru") || !strcmp(v, "en") || !strcmp(v, "uk") || !strcmp(v, "auto"))) snprintf(s_lang, sizeof s_lang, "%s", v);
        else if (!strcmp(line, "layout") && *v) snprintf(s_layout, sizeof s_layout, "%s", v);
        else if (!strcmp(line, "enter")) s_enter = !!iv;
        else if (!strcmp(line, "delay") && iv >= 2 && iv <= 200) s_delay = iv;
    }
    fclose(f);
}

/* sessions: every client that sent "open" holds one until "close" or until it disconnects (a killed keyboard) */
static int g_cur_cli = -1, g_opened[MAXCLI], g_nsess;
static void client_open(void) {
    if (g_cur_cli >= 0 && !g_opened[g_cur_cli]) { g_opened[g_cur_cli] = 1; g_nsess++; }
    session_open();
}
static void client_close(int i) {
    if (i < 0 || !g_opened[i]) return;
    g_opened[i] = 0;
    if (--g_nsess <= 0) { g_nsess = 0; session_close(); }
}

static const char *handle(char *line) {
    char *argv[4] = {0};
    int argc = 0;
    for (char *t = strtok(line, " \t\r"); t && argc < 4; t = strtok(NULL, " \t\r")) argv[argc++] = t;
    if (!argc) return "error empty";
    const char *c = argv[0];
    int type = argc > 1 && !strcmp(argv[1], "type");
    if (!strcmp(c, "start")) { if (g_state == ST_IDLE) conf_load(); return take_start(type) ? "error busy" : "ok"; }
    if (!strcmp(c, "stop")) { take_stop(0); return "ok"; }
    if (!strcmp(c, "cancel")) { g_cancel = 1; take_stop(1); return "ok"; }
    if (!strcmp(c, "toggle")) {
        if (g_state == ST_REC) take_stop(0);
        else { if (g_state == ST_IDLE) conf_load(); if (take_start(type)) return "error busy"; }
        return "ok";
    }
    if (!strcmp(c, "key") && argc == 2) { /* Enter during a typed take: pressed right after the text */
        if (g_state != ST_IDLE && g_take_type && !strcmp(argv[1], "enter")) g_take_enter = 1;
        else send_key(argv[1]);
        return "ok";
    }
    if (!strcmp(c, "open")) { conf_load(); client_open(); return "ok"; }
    if (!strcmp(c, "close")) { if (g_cur_cli >= 0 && g_opened[g_cur_cli]) client_close(g_cur_cli); else if (!g_nsess) session_close(); return "ok"; }
    if (!strcmp(c, "quit")) { g_quit = 1; return "ok"; }
    if (!strcmp(c, "status")) {
        static char st[300];
        snprintf(st, sizeof st, "ok %s calls=%ld session=%d mic=%d model=%s warm=%d keep=%d lang=%s layout=%s delay=%d rss=%ld", st_name(g_state), g_calls,
                 g_session, g_mic_open, g_models ? "loaded" : g_loading ? "loading" : "no", s_warm, s_keep, s_lang, s_layout, s_delay, rss_kb());
        return st;
    }
    if (!strcmp(c, "set") && argc == 3) {
        const char *k = argv[1], *v = argv[2];
        int iv = atoi(v);
        if (!strcmp(k, "lang")) {
            if (strcmp(v, "auto") && strcmp(v, "ru") && strcmp(v, "en") && strcmp(v, "uk")) return "error lang: auto|ru|en|uk";
            snprintf(s_lang, sizeof s_lang, "%s", v);
        } else if (!strcmp(k, "layout")) snprintf(s_layout, sizeof s_layout, "%s", v);
        else if (!strcmp(k, "warm")) {
            s_warm = !!iv;
            if (g_session && g_state == ST_IDLE) { if (s_warm) session_open(); else mic_close(); }
        } else if (!strcmp(k, "keep")) {
            s_keep = !!iv;
            if (s_keep) model_want();
            else if (!g_session && g_state == ST_IDLE) model_drop();
        } else if (!strcmp(k, "enter")) s_enter = !!iv;
        else if (!strcmp(k, "delay")) s_delay = iv < 2 ? 2 : iv > 200 ? 200 : iv;
        else if (!strcmp(k, "beam")) s_beam = iv < 1 ? 1 : iv > 8 ? 8 : iv;
        else if (!strcmp(k, "threads")) {
            s_threads = iv < 1 ? 1 : iv > 4 ? 4 : iv;
            pthread_mutex_lock(&g_model_mu);
            if (g_models) tinyasr_set_threads(g_models, s_threads);
            pthread_mutex_unlock(&g_model_mu);
        } else if (!strcmp(k, "max")) {
            if (g_state != ST_IDLE) return "error busy";
            int m = iv < 1 ? 1 : iv > 120 ? 120 : iv;
            pthread_mutex_lock(&g_mu);
            float *nb = realloc(g_buf, (size_t)m * 16000 * sizeof *g_buf);
            if (nb) { g_buf = nb; g_cap = (size_t)m * 16000; g_n = 0; s_max = m; }
            pthread_mutex_unlock(&g_mu);
            if (!nb) return "error no memory";
        } else return "error unknown setting";
        return "ok";
    }
    return "error unknown command";
}

static socklen_t sock_addr(struct sockaddr_un *ad) {
    memset(ad, 0, sizeof *ad);
    ad->sun_family = AF_UNIX;
    memcpy(ad->sun_path + 1, SOCK_NAME, sizeof SOCK_NAME - 1); /* abstract: no file to go stale */
    return (socklen_t)(offsetof(struct sockaddr_un, sun_path) + 1 + sizeof SOCK_NAME - 1);
}

static int daemon_main(int argc, char **argv) {
    for (int i = 2; i < argc; i++) {
        const char *a = argv[i];
        if (!strcmp(a, "--warm")) s_warm = 1;
        else if (!strcmp(a, "--keep")) s_keep = 1;
        else if (!strncmp(a, "--lang=", 7)) snprintf(s_lang, sizeof s_lang, "%s", a + 7);
        else if (!strncmp(a, "--layout=", 9)) snprintf(s_layout, sizeof s_layout, "%s", a + 9);
        else if (!strncmp(a, "--threads=", 10)) s_threads = atoi(a + 10);
        else if (!strncmp(a, "--beam=", 7)) s_beam = atoi(a + 7);
        else if (!strncmp(a, "--max=", 6)) s_max = atoi(a + 6);
        else if (!strncmp(a, "--model=", 8)) o_model = a + 8;
        else if (!strncmp(a, "--vad=", 6)) o_vad = a + 6;
    }
    if (s_max < 1 || s_max > 120) s_max = 30;
    dup2(2, 1); /* libaudio prints its chatter on stdout */
    setvbuf(stdout, NULL, _IOLBF, 0);
    struct sigaction sa = {0};
    sa.sa_handler = on_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
    signal(SIGCHLD, SIG_IGN); /* send_key children */

    struct sockaddr_un ad;
    socklen_t al = sock_addr(&ad);
    int ls = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (ls < 0 || bind(ls, (struct sockaddr *)&ad, al) || listen(ls, 8)) { LOG("socket: %s (already running?)", strerror(errno)); return 1; }
    if (pipe2(g_wake, O_CLOEXEC) || libaudio_load()) { LOG("init failed"); return 1; }
    g_cap = (size_t)s_max * 16000;
    g_buf = malloc(g_cap * sizeof *g_buf);
    if (!g_buf) return 1;
    fir_init();
    conf_load();
    if (s_keep) model_want();
    LOG("ready: warm=%d keep=%d lang=%s, rss %ld KB", s_warm, s_keep, s_lang, rss_kb());

    static char rbuf[MAXCLI][512];
    static int rlen[MAXCLI];
    while (!g_quit) {
        struct pollfd p[MAXCLI + 2];
        int np = 0;
        p[np++] = (struct pollfd){ls, POLLIN, 0};
        p[np++] = (struct pollfd){g_wake[0], POLLIN, 0};
        pthread_mutex_lock(&g_cli_mu);
        int nc = g_ncli;
        for (int i = 0; i < nc; i++) p[np++] = (struct pollfd){g_cli[i], POLLIN, 0};
        pthread_mutex_unlock(&g_cli_mu);
        if (poll(p, np, 50) < 0 && errno != EINTR) break;

        if (p[1].revents & POLLIN) { char x[16]; if (read(g_wake[0], x, sizeof x) < 0) {} recog_done(); }
        for (int i = nc - 1; i >= 0; i--) {
            if (!p[2 + i].revents) continue;
            ssize_t r = read(g_cli[i], rbuf[i] + rlen[i], sizeof rbuf[i] - 1 - rlen[i]);
            if (r <= 0) { /* client gone: its session ends, swap the last one in */
                if (g_opened[i]) { LOG("client with an open session left - closing it"); client_close(i); }
                pthread_mutex_lock(&g_cli_mu);
                close(g_cli[i]);
                int last = g_ncli - 1;
                g_cli[i] = g_cli[last];
                memcpy(rbuf[i], rbuf[last], rlen[last]);
                rlen[i] = rlen[last];
                g_opened[i] = g_opened[last];
                g_opened[last] = 0;
                g_ncli--;
                pthread_mutex_unlock(&g_cli_mu);
                continue;
            }
            rlen[i] += (int)r;
            char *nl;
            while ((nl = memchr(rbuf[i], '\n', rlen[i]))) {
                *nl = 0;
                g_cur_cli = i;
                const char *rep = handle(rbuf[i]);
                g_cur_cli = -1;
                char out[320];
                int n = snprintf(out, sizeof out, "%s\n", rep);
                pthread_mutex_lock(&g_cli_mu);
                if (send(g_cli[i], out, n, MSG_NOSIGNAL | MSG_DONTWAIT) < 0) {}
                pthread_mutex_unlock(&g_cli_mu);
                int used = (int)(nl - rbuf[i]) + 1;
                memmove(rbuf[i], nl + 1, rlen[i] - used);
                rlen[i] -= used;
            }
            if (rlen[i] >= (int)sizeof rbuf[i] - 1) rlen[i] = 0;
        }
        if (p[0].revents & POLLIN) { /* after the client loop: indexes above stay valid */
            int c = accept4(ls, NULL, NULL, SOCK_CLOEXEC);
            pthread_mutex_lock(&g_cli_mu);
            if (c >= 0 && g_ncli < MAXCLI) { rlen[g_ncli] = 0; g_opened[g_ncli] = 0; g_cli[g_ncli++] = c; }
            else if (c >= 0) close(c);
            pthread_mutex_unlock(&g_cli_mu);
        }
        /* watchdog: the mic callback stopped (seen right after opening, and after audio_service clients come and
         * go): reopen the stream; packets normally arrive ~190 times a second */
        if (g_mic_open && g_calls != g_mic_calls0) { g_mic_calls0 = g_calls; g_mic_t = now(); g_mic_retry = 0; }
        else if (g_mic_open && now() - g_mic_t > 2.5) {
            if (g_mic_retry++ < 3) {
                int keep_mode = g_micmode;
                LOG("no mic packets for 2.5 s - reopening");
                mic_close();
                g_micmode = keep_mode;
                mic_open();
            } else { g_mic_t = now() + 1e9; emit("error microphone gives no audio"); }
        }
        if (g_state == ST_REC) {
            if (!g_said_listening && g_packets > g_pk0) { g_said_listening = 1; LOG("listening after %.2f s", now() - g_rec0); emit("state listening"); }
            pthread_mutex_lock(&g_mu);
            int full = g_n >= g_cap;
            pthread_mutex_unlock(&g_mu);
            if (full) { LOG("limit %d s reached", s_max); take_stop(0); }
        }
    }
    LOG("quit");
    g_cancel = 1;
    mic_close();
    pthread_mutex_lock(&g_cpu_mu);
    if (g_cpu_old > 0) write_long(CPU_MAX, g_cpu_old);
    pthread_mutex_unlock(&g_cpu_mu);
    _exit(0); /* skip library destructors (libaudio threads) */
}

/* ---------- client ---------- */
static int connect_daemon(int spawn, const char *self) {
    struct sockaddr_un ad;
    socklen_t al = sock_addr(&ad);
    for (int attempt = 0; attempt < 60; attempt++) {
        int s = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (s >= 0 && connect(s, (struct sockaddr *)&ad, al) == 0) return s;
        if (s >= 0) close(s);
        if (!spawn) return -1;
        if (attempt == 0) {
            pid_t pid = fork();
            if (pid == 0) {
                setsid();
                if (fork() > 0) _exit(0); /* reparent to init */
                int fd = open(LOGFILE, O_WRONLY | O_CREAT | O_APPEND, 0644), nul = open("/dev/null", O_RDWR);
                dup2(nul, 0);
                dup2(fd >= 0 ? fd : nul, 1);
                dup2(fd >= 0 ? fd : nul, 2);
                execl(self, self, "daemon", (char *)NULL);
                _exit(127);
            }
        }
        usleep(50000);
    }
    return -1;
}
static int read_line(int s, char *buf, size_t cap) { /* blocking, one line without '\n'; -1 on EOF */
    size_t n = 0;
    char c;
    while (n + 1 < cap) {
        ssize_t r = read(s, &c, 1);
        if (r <= 0) return -1;
        if (c == '\n') break;
        buf[n++] = c;
    }
    buf[n] = 0;
    return (int)n;
}
static int command(int s, const char *cmd, int print) { /* send, wait for ok/error (events before it are skipped) */
    char line[16400];
    dprintf(s, "%s\n", cmd);
    while (read_line(s, line, sizeof line) >= 0) {
        if (!strncmp(line, "ok", 2) || !strncmp(line, "error", 5)) {
            if (print || line[0] == 'e') fprintf(line[0] == 'e' ? stderr : stdout, "%s\n", line);
            return line[0] == 'o' ? 0 : 1;
        }
    }
    return 1;
}
static volatile sig_atomic_t g_cli_stop;
static void on_cli_sig(int s) { (void)s; g_cli_stop = 1; }

int main(int argc, char **argv) {
    t0 = now();
    char self[512];
    ssize_t sl = readlink("/proc/self/exe", self, sizeof self - 1);
    if (sl <= 0) return 1;
    self[sl] = 0;
    if (argc > 1 && !strcmp(argv[1], "daemon")) return daemon_main(argc, argv);
    signal(SIGPIPE, SIG_IGN);
    signal(SIGCHLD, SIG_IGN);

    const char *sub = argc > 1 && argv[1][0] != '-' ? argv[1] : NULL;
    if (sub && !strcmp(sub, "quit")) { int s = connect_daemon(0, self); return s < 0 ? 0 : command(s, "quit", 0); }
    int s = connect_daemon(1, self);
    if (s < 0) { fprintf(stderr, "xrealdict: daemon not reachable (see " LOGFILE ")\n"); return 1; }

    if (sub && !strcmp(sub, "watch")) {
        char line[16400];
        while (read_line(s, line, sizeof line) >= 0) { printf("%s\n", line); fflush(stdout); }
        return 0;
    }
    if (sub) { /* plain command: the arguments joined by spaces */
        char cmd[512] = "";
        for (int i = 1; i < argc; i++) {
            strncat(cmd, argv[i], sizeof cmd - strlen(cmd) - 2);
            if (i + 1 < argc) strcat(cmd, " ");
        }
        return command(s, cmd, !strcmp(sub, "status"));
    }

    /* one take: [--type] [--lang=..] [--layout=..] [--enter]; prints the text */
    int type = 0;
    char cmd[128];
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        if (!strcmp(a, "--type")) type = 1;
        else if (!strncmp(a, "--lang=", 7)) { snprintf(cmd, sizeof cmd, "set lang %s", a + 7); if (command(s, cmd, 0)) return 2; }
        else if (!strncmp(a, "--layout=", 9)) { snprintf(cmd, sizeof cmd, "set layout %s", a + 9); if (command(s, cmd, 0)) return 2; }
        else if (!strcmp(a, "--enter")) command(s, "set enter 1", 0);
        else {
            fprintf(stderr, "usage: xrealdict [--type --lang= --layout= --enter] | start|stop|cancel|toggle [type] | open|close |"
                            " set K V | status|watch|quit | daemon [--warm --keep --lang= ..]\n");
            return 2;
        }
    }
    struct sigaction sa = {0};
    sa.sa_handler = on_cli_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    if (command(s, type ? "start type" : "start", 0)) return 1;
    char line[16400];
    int sent_stop = 0;
    for (;;) {
        struct pollfd p = {s, POLLIN, 0};
        int r = poll(&p, 1, 100);
        if (g_cli_stop && !sent_stop) { sent_stop = 1; dprintf(s, "stop\n"); }
        if (r <= 0) continue;
        if (read_line(s, line, sizeof line) < 0) return 1;
        if (!strncmp(line, "text", 4)) { printf("%s\n", line[4] ? line + 5 : ""); return 0; }
        if (!strncmp(line, "error ", 6)) { fprintf(stderr, "%s\n", line); return 1; }
        if (!strncmp(line, "state ", 6)) fprintf(stderr, "[%s]\n", line + 6);
    }
}
