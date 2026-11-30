//общая часть ИДЗ-5: вывод, разбор параметров, время, генератор случайных чисел
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include "hotel.h"

//дескриптор журнала, -1 если журнал не ведется
static int log_fd = -1;

//записывает весь буфер: write может записать не все сразу или прерваться сигналом; -1 при ошибке
static int write_all(int fd, const char *buf, size_t len)
{
    while (len > 0)
    {
        ssize_t n = write(fd, buf, len);
        if (n < 0 && errno == EINTR)
        {
            continue;
        }
        if (n < 0)
        {
            return -1;
        }
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

//печатает ошибку и завершает программу
void die(const char *fmt, ...)
{
    char buf[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    dprintf(STDERR_FILENO, "Ошибка: %s\n", buf);
    exit(2);
}

//строка (до 2047 байт) на экран и в журнал; в каждый дескриптор целиком через write_all, чтобы строки разных процессов не перемешивались
void out(const char *fmt, ...)
{
    char buf[2048];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    n = n < (int)sizeof buf ? n : (int)sizeof buf - 1;
    write_all(STDOUT_FILENO, buf, (size_t)n);
    if (log_fd >= 0 && write_all(log_fd, buf, (size_t)n) < 0)
    {
        dprintf(STDERR_FILENO, "Ошибка записи журнала: %s, журнал больше не ведется\n", strerror(errno));
        close(log_fd);
        log_fd = -1;
    }
}

//заменяет управляющие символы: чужие данные не должны управлять терминалом
char *sanitize(char *s)
{
    for (unsigned char *p = (unsigned char *)s; *p; ++p)
    {
        if (*p < 32 || *p == 127)
        {
            *p = '?';
        }
        else if (*p == 0xC2 && p[1] >= 0x80 && p[1] <= 0x9F) //управляющие символы C1 в UTF-8 (например, CSI)
        {
            p[0] = '?';
            p[1] = '?';
        }
    }
    return s;
}

//открывает журнал заново; O_APPEND - чтобы процессы с общим дескриптором не затирали строки друг друга
void log_open(const char *path)
{
    if ((log_fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0644)) < 0)
    {
        die("не удалось открыть журнал %s: %s", path, strerror(errno));
    }
}

//парсит целое из диапазона lo..hi; при ошибке завершает программу с кодом 2
int parse_int(const char *what, const char *s, int lo, int hi)
{
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < lo || v > hi)
    {
        die("%s: ожидается целое число от %d до %d, получено \"%s\"", what, lo, hi, s);
    }
    return (int)v;
}

//парсит диапазон вида A-B или одно число A
void parse_range(const char *what, const char *s, int lo, int hi, int *a, int *b)
{
    char buf[64];
    snprintf(buf, sizeof buf, "%s", s);
    if (!buf[0])
    {
        die("%s: пустое значение", what);
    }
    char *dash = strchr(buf + 1, '-'); //с 1, чтобы не спутать с минусом
    if (dash)
    {
        *dash = '\0';
    }
    *a = parse_int(what, buf, lo, hi);
    *b = dash ? parse_int(what, dash + 1, lo, hi) : *a;
    if (*a > *b)
    {
        die("%s: минимум больше максимума (%s)", what, s);
    }
}

//сон, досыпает после прерывания сигналом
void sleep_ms(long ms)
{
    struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR)
    {
    }
}

//монотонное время в мс; не прыгает при переводе системных часов
long mono_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000L + t.tv_nsec / 1000000L;
}

//модельное время "[сутки N ЧЧ:ММ]" по мс от открытия гостиницы
void stamp(char *buf, size_t cap, long ms, int day_ms)
{
    ms = ms < 0 ? 0 : ms;
    long min = (ms % day_ms) * 24 * 60 / day_ms;
    snprintf(buf, cap, "[сутки %3ld %02ld:%02ld]", ms / day_ms + 1, min / 60, min % 60);
}

//убирает пробелы по краям строки на месте
static char *trim(char *s)
{
    while (*s == ' ' || *s == '\t')
    {
        ++s;
    }
    char *e = s + strlen(s);
    while (e > s && strchr(" \t\r\n", e[-1]))
    {
        *--e = '\0';
    }
    return s;
}

//читает файл ключ=значение через open/read и передает каждый параметр в set
static void load_config(const char *path, const opt_t *opts, void (*set)(char o, const char *v))
{
    int fd = open(path, O_RDONLY);
    if (fd < 0)
    {
        die("не удалось открыть конфигурационный файл %s: %s", path, strerror(errno));
    }
    char text[16384];
    size_t len = 0;
    ssize_t n;
    while (len + 1 < sizeof text && (n = read(fd, text + len, sizeof text - 1 - len)) > 0)
    {
        len += (size_t)n;
    }
    close(fd);
    if (n < 0 || len + 1 == sizeof text)
    {
        die("конфигурационный файл %s не прочитан или длиннее %zu байт", path, sizeof text - 1);
    }
    text[len] = '\0';
    char *save = NULL;
    for (char *line = strtok_r(text, "\n", &save); line; line = strtok_r(NULL, "\n", &save))
    {
        char *s = trim(line);
        if (!*s || *s == '#')
        {
            continue;
        }
        char *eq = strchr(s, '=');
        if (!eq)
        {
            die("%s: ожидается строка вида ключ=значение: \"%s\"", path, s);
        }
        *eq = '\0';
        char *key = trim(s);
        const opt_t *o = opts;
        while (o->o && !(o->key && !strcmp(o->key, key)))
        {
            ++o;
        }
        if (!o->o)
        {
            die("%s: неизвестный параметр \"%s\"", path, key);
        }
        set(o->o, trim(eq + 1));
    }
}

//справка: назначение программы и ее опции
static void usage(const char *prog, const opt_t *opts, const char *about)
{
    out("%s\n\nИспользование: %s [опции] IP ПОРТ\n", about, prog);
    for (const opt_t *o = opts; o->o; ++o)
    {
        out("  %s\n", o->help);
    }
    out("  -c FILE   параметры из файла ключ=значение\n  -h        эта справка\n");
}

//разбор командной строки: опции из таблицы opts (кончается нулевой), затем обязательные IP и ПОРТ
void parse_opts(int argc, char **argv, const opt_t *opts, const char *about, void (*set)(char o, const char *v), char **ip, char **port)
{
#ifdef __GLIBC__
    char spec[64] = "+hc:"; //+ - glibc останавливается на первом позиционном аргументе, как macOS
#else
    char spec[64] = "hc:";
#endif
    for (const opt_t *o = opts; o->o; ++o)
    {
        size_t n = strlen(spec);
        spec[n] = o->o;
        spec[n + 1] = ':';
        spec[n + 2] = '\0';
    }
    int c;
    while ((c = getopt(argc, argv, spec)) != -1)
    {
        if (c == 'c')
        {
            load_config(optarg, opts, set);
        }
        else if (c == 'h' || c == '?')
        {
            usage(argv[0], opts, about);
            exit(c == 'h' ? 0 : 2);
        }
        else
        {
            set((char)c, optarg);
        }
    }
    if (argc - optind != 2)
    {
        usage(argv[0], opts, about);
        exit(2);
    }
    *ip = argv[optind];
    *port = argv[optind + 1];
}

//случайное число для служебных нужд (номера сессий, секреты, имитация потерь); генератор splitmix64,
//засевается из /dev/urandom (номера сессий и секреты не угадать по времени запуска) и пересевается после fork,
//чтобы дети не повторяли числа родителя
unsigned rnd(void)
{
    static unsigned long long state;
    static pid_t seeded_by;
    if (seeded_by != getpid())
    {
        seeded_by = getpid();
        state = ((unsigned long long)mono_ms() << 20) ^ (unsigned long long)seeded_by ^ (unsigned long long)time(NULL);
        int fd = open("/dev/urandom", O_RDONLY);
        unsigned long long r = 0;
        if (fd >= 0 && read(fd, &r, sizeof r) == (ssize_t)sizeof r)
        {
            state ^= r;
        }
        if (fd >= 0)
        {
            close(fd);
        }
    }
    unsigned long long z = (state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return (unsigned)((z ^ (z >> 31)) >> 16);
}
