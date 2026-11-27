//общая часть ИДЗ-4: гостиница клиент-сервер на TCP
#ifndef HOTEL_H
#define HOTEL_H

#include <stddef.h>

//входящие строки одного соединения: TCP - поток байт, строка может прийти по частям или вместе с другими
typedef struct
{
    char data[4096];
    size_t len;
} linebuf_t;

//опция программы: буква для командной строки, ключ в конфигурационном файле, строка справки
typedef struct
{
    char o;
    const char *key;
    const char *help;
} opt_t;

//вывод и журнал
void die(const char *fmt, ...);
void out(const char *fmt, ...);
void log_open(const char *path);
char *sanitize(char *s);

//строки поверх TCP
int send_line(int fd, const char *fmt, ...);
int buf_fill(int fd, linebuf_t *b);
int buf_line(linebuf_t *b, char *line, size_t cap);
int recv_line(int fd, linebuf_t *b, char *line, size_t cap);
//разбор параметров
int parse_int(const char *what, const char *s, int lo, int hi);
void parse_range(const char *what, const char *s, int lo, int hi, int *a, int *b);
//сокеты
int tcp_connect(const char *ip, const char *port);
int tcp_listen(const char *ip, const char *port);
//время
void sleep_ms(long ms);
long mono_ms(void);
void stamp(char *buf, size_t cap, long ms, int day_ms);
//командная строка и конфигурационный файл
void parse_opts(int argc, char **argv, const opt_t *opts, const char *about, void (*set)(char o, const char *v), char **ip, char **port);

#endif
