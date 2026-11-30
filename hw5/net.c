//транспорт ИДЗ-5: надежный канал поверх UDP
//UDP не гарантирует ни доставку, ни порядок, ни отсутствие дублей, и у него нет соединений.
//все это канал делает сам: сообщения нумеруются, получатель подтверждает принятое (номер следующего
//ожидаемого), отправитель повторяет неподтвержденное; получатель выбрасывает дубли, а пришедшее раньше
//предыдущих держит в окне приема и выдает строго по порядку (selective repeat).
//Пропажу собеседника видно по тишине: стороны регулярно шлют сердцебиения.
//
//формат датаграммы: "H12 <сессия> <D|A> <номер> <подтверждение> <сообщение>"
//D - сообщение с данными, A - только подтверждение и сердцебиение
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include "hotel.h"

//процент входящих датаграмм, которые выбрасываются (имитация плохой сети)
int g_loss = 0;

//сколько мс тишины значит, что собеседник пропал
int g_dead_ms = 2000;

//счетчики транспорта
netstat_t g_net;

//=============================== сокеты ===============================

//адрес из строк ip и port
static struct sockaddr_in make_addr(const char *ip, const char *port)
{
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons((unsigned short)parse_int("порт", port, 1, 65535));
    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1)
    {
        die("неверный IPv4-адрес \"%s\"", ip);
    }
    return a;
}

//переводит сокет в неблокирующий режим: программа ждет только в poll, а не в recv
//(иначе recvfrom заблокировался бы и перестали работать повторы, сердцебиения и тайм-ауты)
static void set_nonblock(int fd)
{
    int fl = fcntl(fd, F_GETFL);
    if (fl < 0 || fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0)
    {
        die("не удалось перевести сокет в неблокирующий режим: %s", strerror(errno));
    }
}

//сокет сервера, привязанный к ip:port
int udp_server(const char *ip, const char *port)
{
    struct sockaddr_in a = make_addr(ip, port);
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0 || bind(fd, (struct sockaddr *)&a, sizeof a) < 0)
    {
        die("не удалось открыть порт %s:%s: %s", ip, port, strerror(errno));
    }
    set_nonblock(fd);
    return fd;
}

//сокет клиента, подключенный к серверу: принимает датаграммы только от него,
//а сообщение ОС "порт закрыт" (ICMP) приходит как ошибка ECONNREFUSED; -1 при ошибке
int udp_client(const char *ip, const char *port)
{
    struct sockaddr_in a = make_addr(ip, port);
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0)
    {
        return -1;
    }
    if (connect(fd, (struct sockaddr *)&a, sizeof a) < 0)
    {
        close(fd);
        return -1;
    }
    set_nonblock(fd);
    return fd;
}

//прием одной датаграммы без ожидания: длина, 0 - датаграмм нет (или пришла пустая), -1 - ошибка (например, ECONNREFUSED);
//при включенной имитации потерь часть датаграмм выбрасывается, как будто их потеряла сеть
int udp_recv(int fd, char *buf, size_t cap, struct sockaddr_in *from)
{
    for (;;)
    {
        socklen_t len = sizeof *from;
        ssize_t n = recvfrom(fd, buf, cap - 1, 0, (struct sockaddr *)from, &len);
        if (n < 0)
        {
            return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR ? 0 : -1;
        }
        buf[n] = '\0';
        if (g_loss && (int)(rnd() % 100) < g_loss)
        {
            ++g_net.dropped;
            continue;
        }
        ++g_net.received;
        return n > 0 ? (int)n : 0;
    }
}

//разбирает заголовок датаграммы; 0 - датаграмма наша и корректна, -1 - чужая или испорченная
int dgram_parse(char *buf, unsigned *cid, char *type, unsigned *seq, unsigned *ack, char **payload)
{
    int n = 0;
    if (sscanf(buf, "H12 %u %c %u %u%n", cid, type, seq, ack, &n) != 4 || (*type != 'D' && *type != 'A'))
    {
        return -1;
    }
    *payload = buf + n + (buf[n] == ' ');
    return 0;
}

//=============================== канал ===============================

//открывает канал к собеседнику; peer не нужен, если сокет подключен; -1 если не хватило памяти
int chan_open(chan_t *c, int fd, const struct sockaddr_in *peer, int connected, unsigned cid)
{
    memset(c, 0, sizeof *c);
    c->fd = fd;
    c->connected = connected;
    if (peer)
    {
        c->peer = *peer;
    }
    c->cid = cid;
    c->q = malloc(sizeof *c->q * QCAP);
    c->sent = calloc(QCAP, sizeof *c->sent);
    c->rq = malloc(sizeof *c->rq * WIN);
    c->rhave = calloc(WIN, 1);
    if (!c->q || !c->sent || !c->rq || !c->rhave)
    {
        chan_close(c);
        return -1;
    }
    c->heard_ms = mono_ms();
    return 0;
}

//освобождает память канала; сокет закрывает владелец
void chan_close(chan_t *c)
{
    free(c->q);
    free(c->sent);
    free(c->rq);
    free(c->rhave);
    c->q = NULL;
    c->sent = NULL;
    c->rq = NULL;
    c->rhave = NULL;
}

//отправляет одну датаграмму; ошибки отправки не страшны: неподтвержденное уйдет повторно
static void dgram_send(chan_t *c, char type, unsigned seq, const char *payload)
{
    char buf[MSG_MAX + 64];
    int n = snprintf(buf, sizeof buf, "H12 %u %c %u %u %s", c->cid, type, seq, c->in_next, payload);
    ssize_t r = c->connected ? send(c->fd, buf, (size_t)n, 0)
                             : sendto(c->fd, buf, (size_t)n, 0, (struct sockaddr *)&c->peer, sizeof c->peer);
    if (r < 0 && errno == ECONNREFUSED)
    {
        c->refused = 1;
    }
    ++g_net.sent;
    c->tx_ms = mono_ms();
    c->need_ack = 0; //подтверждение уходит в каждой датаграмме
}

//ставит сообщение в очередь и сразу отправляет, если позволяет окно; -1 если очередь переполнена
//(собеседник давно не подтверждает - значит, не успевает или пропал)
int chan_send(chan_t *c, const char *fmt, ...)
{
    if (c->next - c->base >= QCAP)
    {
        return -1;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(c->q[c->next % QCAP], MSG_MAX, fmt, ap);
    va_end(ap);
    c->sent[c->next % QCAP] = 0;
    ++c->next;
    chan_tick(c);
    return 0;
}

//работа по таймеру: отправить новые сообщения в пределах окна, повторить неподтвержденные,
//отправить подтверждение или сердцебиение
void chan_tick(chan_t *c)
{
    long now = mono_ms();
    for (unsigned k = c->base; k != c->next && k - c->base < WIN; ++k)
    {
        long *s = &c->sent[k % QCAP];
        if (*s == 0 || now - *s >= RTO_MS)
        {
            g_net.resent += *s != 0;
            dgram_send(c, 'D', k, c->q[k % QCAP]);
            *s = now;
        }
    }
    if (c->need_ack || now - c->tx_ms >= g_dead_ms / 6)
    {
        dgram_send(c, 'A', 0, "");
    }
}

//обрабатывает датаграмму этого канала: подтверждение отправленного и прием данных в окно;
//сами сообщения забираются по порядку через chan_pop
void chan_input(chan_t *c, char type, unsigned seq, unsigned ack, const char *payload)
{
    c->heard_ms = mono_ms();
    c->refused = 0;
    if (ack - c->base <= c->next - c->base) //подтверждение не может забегать вперед отправленного
    {
        c->base = ack;
    }
    if (type != 'D')
    {
        return;
    }
    c->need_ack = 1; //подтверждаем и дубли: значит, прошлое подтверждение потерялось
    unsigned slot = seq % WIN;
    if (seq - c->in_next >= WIN || c->rhave[slot])
    {
        ++g_net.rejected; //уже принятое (дубль) или слишком далеко впереди окна
        return;
    }
    g_net.reordered += seq != c->in_next;
    snprintf(c->rq[slot], MSG_MAX, "%s", payload);
    c->rhave[slot] = 1;
}

//следующее по порядку принятое сообщение; 0 - его еще нет (не пришло или потерялось и придет повторно)
int chan_pop(chan_t *c, char *msg, size_t cap)
{
    unsigned slot = c->in_next % WIN;
    if (!c->rhave[slot])
    {
        return 0;
    }
    snprintf(msg, cap, "%s", c->rq[slot]);
    c->rhave[slot] = 0;
    ++c->in_next;
    c->need_ack = 1;
    return 1;
}

//собеседник жив: недавно что-то присылал и ОС не сообщала, что его порт закрыт
int chan_alive(const chan_t *c)
{
    return !c->refused && mono_ms() - c->heard_ms < g_dead_ms;
}

//все отправленное подтверждено
int chan_idle(const chan_t *c)
{
    return c->base == c->next;
}

//=============================== клиентская сторона ===============================

//новый сокет и новая сессия к серверу; -1 при ошибке сокета или нехватке памяти
int link_open(chan_t *c, const char *ip, const char *port)
{
    int fd = udp_client(ip, port);
    if (fd < 0)
    {
        return -1;
    }
    if (chan_open(c, fd, NULL, 1, rnd() | 1) < 0)
    {
        close(fd);
        return -1;
    }
    return 0;
}

//ждет сообщение от сервера не дольше ms (-1 - сколько угодно), попутно поддерживая канал;
//1 - сообщение в msg, 0 - время вышло, -1 - сервер пропал, -2 - пришел сигнал остановки
int link_wait(chan_t *c, char *msg, size_t cap, long ms, volatile sig_atomic_t *stop)
{
    long until = ms < 0 ? -1 : mono_ms() + ms;
    char buf[MSG_MAX + 64];
    struct sockaddr_in from;
    for (;;)
    {
        if (stop && *stop)
        {
            return -2;
        }
        if (chan_pop(c, msg, cap))
        {
            chan_tick(c);
            return 1;
        }
        int n;
        while ((n = udp_recv(c->fd, buf, sizeof buf, &from)) > 0)
        {
            unsigned cid;
            unsigned seq;
            unsigned ack;
            char type;
            char *payload;
            if (dgram_parse(buf, &cid, &type, &seq, &ack, &payload) < 0 || cid != c->cid)
            {
                continue; //чужая датаграмма или от прошлой сессии
            }
            chan_input(c, type, seq, ack, payload);
            if (chan_pop(c, msg, cap))
            {
                chan_tick(c);
                return 1;
            }
        }
        if (n < 0 && errno == ECONNREFUSED)
        {
            c->refused = 1;
        }
        chan_tick(c);
        if (!chan_alive(c))
        {
            return -1;
        }
        long left = until < 0 ? 50 : until - mono_ms();
        if (left <= 0)
        {
            return 0;
        }
        struct pollfd p = {c->fd, POLLIN, 0};
        poll(&p, 1, left < 50 ? (int)left : 50); //не дольше 50 мс: пора повторять и слать сердцебиения
    }
}

//перед выходом после последнего сообщения сервера: еще ms мс отвечает подтверждениями на его повторы
//(если наше подтверждение потерялось, сервер повторит сообщение и иначе ждал бы нас до тайм-аута)
void link_linger(chan_t *c, long ms)
{
    char msg[MSG_MAX];
    long until = mono_ms() + ms;
    while (mono_ms() < until && link_wait(c, msg, sizeof msg, until - mono_ms(), NULL) >= 0)
    {
    }
}

//перед выходом: ждет, пока сервер подтвердит все отправленное, но не дольше ms
void link_flush(chan_t *c, long ms)
{
    char msg[MSG_MAX];
    long until = mono_ms() + ms;
    while (!chan_idle(c) && mono_ms() < until && link_wait(c, msg, sizeof msg, until - mono_ms(), NULL) >= 0)
    {
    }
}
