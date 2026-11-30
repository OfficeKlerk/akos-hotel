//общая часть ИДЗ-5: гостиница клиент-сервер на UDP
#ifndef HOTEL_H
#define HOTEL_H

#include <netinet/in.h>
#include <signal.h>
#include <stddef.h>

#define MSG_MAX 1024 //одно сообщение протокола; вместе с заголовком датаграмма меньше MTU 1500, IP ее не дробит
#define QCAP 256 //очередь неподтвержденных сообщений одного канала
#define WIN 32 //сколько сообщений канала может быть в пути без подтверждения
#define RTO_MS 120 //через сколько мс без подтверждения сообщение отправляется повторно

//опция программы: буква для командной строки, ключ в конфигурационном файле, строка справки
typedef struct
{
    char o;
    const char *key;
    const char *help;
} opt_t;

//надежный канал к одному собеседнику поверх UDP: нумерация, подтверждения, повтор, порядок, без дублей
typedef struct
{
    int fd; //сокет; у сервера один на всех собеседников
    int connected; //сокет клиента подключен к серверу (connect): send вместо sendto, ошибки ICMP видны
    int refused; //ОС сообщила, что на том конце порт закрыт
    struct sockaddr_in peer; //адрес собеседника
    unsigned cid; //номер сессии: отличает новый запуск клиента от старых датаграмм того же адреса
    unsigned base; //самое старое неподтвержденное исходящее
    unsigned next; //номер следующего нового исходящего
    unsigned in_next; //номер входящего, которого ждем
    int need_ack; //пришли данные, подтверждение еще не отправлено
    long heard_ms; //когда собеседник последний раз что-то прислал
    long tx_ms; //когда мы последний раз что-то отправили
    char (*q)[MSG_MAX]; //кольцевая очередь исходящих сообщений
    long *sent; //когда отправлено сообщение из очереди, 0 - еще не отправлялось
    char (*rq)[MSG_MAX]; //окно приема: сообщения, пришедшие раньше предыдущих, ждут своей очереди
    unsigned char *rhave; //в ячейке окна приема лежит сообщение
} chan_t;

//настройки транспорта, общие для программы
extern int g_loss; //процент входящих датаграмм, которые выбрасываются (имитация плохой сети)
extern int g_dead_ms; //сколько мс тишины значит, что собеседник пропал

//счетчики транспорта для итогов: видно, сколько работы сделал надежный канал
typedef struct
{
    long sent; //датаграмм отправлено
    long resent; //из них повторно (не пришло подтверждение)
    long received; //датаграмм принято
    long dropped; //выброшено имитацией потерь
    long rejected; //отброшено дублей
    long reordered; //пришло раньше предыдущих и подождало в окне приема
} netstat_t;
extern netstat_t g_net; //счетчики транспорта этой программы

//вывод и журнал
void die(const char *fmt, ...);
void out(const char *fmt, ...);
void log_open(const char *path);
char *sanitize(char *s);

//разбор параметров
int parse_int(const char *what, const char *s, int lo, int hi);
void parse_range(const char *what, const char *s, int lo, int hi, int *a, int *b);

//время и случайные числа
void sleep_ms(long ms);
long mono_ms(void);
void stamp(char *buf, size_t cap, long ms, int day_ms);
unsigned rnd(void);

//командная строка и конфигурационный файл
void parse_opts(int argc, char **argv, const opt_t *opts, const char *about, void (*set)(char o, const char *v), char **ip, char **port);

//сокеты UDP
int udp_server(const char *ip, const char *port);
int udp_client(const char *ip, const char *port);
int udp_recv(int fd, char *buf, size_t cap, struct sockaddr_in *from);
int dgram_parse(char *buf, unsigned *cid, char *type, unsigned *seq, unsigned *ack, char **payload);

//надежный канал
int chan_open(chan_t *c, int fd, const struct sockaddr_in *peer, int connected, unsigned cid);
void chan_close(chan_t *c);
int chan_send(chan_t *c, const char *fmt, ...);
void chan_tick(chan_t *c);
void chan_input(chan_t *c, char type, unsigned seq, unsigned ack, const char *payload);
int chan_pop(chan_t *c, char *msg, size_t cap);
int chan_alive(const chan_t *c);
int chan_idle(const chan_t *c);

//клиентская сторона канала
int link_open(chan_t *c, const char *ip, const char *port);
int link_wait(chan_t *c, char *msg, size_t cap, long ms, volatile sig_atomic_t *stop);
void link_flush(chan_t *c, long ms);
void link_linger(chan_t *c, long ms);

#endif
