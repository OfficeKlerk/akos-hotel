//ИДЗ-5, hotel_client: поток прибывающих гостей
//родитель через случайные интервалы порождает процессы, каждый гость - отдельный процесс со своим UDP-сокетом и сессией
#define _GNU_SOURCE
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "hotel.h"

//коды завершения гостя, по ним родитель ведет итог
#define EX_SERVED 0 //прожил срок и выехал
#define EX_REJECTED 1 //номеров нет и очередь заполнена
#define EX_CLOSED 4 //гостиница закрыта или недоступна
#define EX_LOST 5 //вернулся после обрыва связи слишком поздно, место потеряно
#define EX_PROTO 6 //гостиница ответила непонятно или сообщила об ошибке протокола
#define EX_INTERRUPTED 130

//параметры потока гостей
static struct
{
    //клиенты
    int clients; //0 - пока гостиница принимает
    int clients_given; //-n задано явно
    int arr_min; //интервал прибытия, модельные часы
    int arr_max; //верхняя граница интервала прибытия
    int stay_min; //срок проживания, сутки
    int stay_max; //верхняя граница срока
    int *stays; //сроки явно из -S
    int stays_len; //сколько сроков в -S

    //прочее
    int drop_day; //после каких суток имитировать обрыв связи, 0 - не имитировать
    unsigned long long seed; //seed генератора потока гостей
    int seed_given; //seed задан явно
} P = {.clients = 1, .arr_min = 2, .arr_max = 14, .stay_min = 1, .stay_max = 4};

//адрес гостиницы
static char *ip;
static char *port;

//что сообщил сервер при подключении
static int day_ms; //длина модельных суток
static int grace_ms; //сколько мс гостиница держит место без связи
static long t0; //момент открытия гостиницы по местным часам

//канал гостя к гостинице; linked - канал открыт (есть сокет)
static chan_t ch;
static int linked;

//гость: номер, секрет для переподключения, срок, номер комнаты и сколько суток сервер уже подтвердил
static int id;
static unsigned token;
static int stay;
static int room_no;
static int acked;

//гость представился серверу в текущей сессии (GUEST или RESUME доставлены)
static int joined;


//пришел SIGINT/SIGTERM
static volatile sig_atomic_t stop;

//состояние генератора splitmix64 для потока гостей (воспроизводимого по seed)
static unsigned long long rng_state;

//=============================== гость ===============================

//событие гостя с модельным временем гостиницы
static void say(const char *fmt, ...)
{
    char msg[512];
    char ts[48];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    stamp(ts, sizeof ts, mono_ms() - t0, day_ms ? day_ms : 1);
    if (id)
    {
        out("%s Клиент %d (pid %d): %s\n", ts, id, (int)getpid(), msg);
    }
    else
    {
        out("%s Клиент (pid %d): %s\n", ts, (int)getpid(), msg);
    }
}

//закрывает текущий канал, если он открыт
static void unlink_chan(void)
{
    if (linked)
    {
        close(ch.fd);
        chan_close(&ch);
        linked = 0;
    }
    joined = 0;
}

//прерывание пользователем: гость предупреждает гостиницу, ждет подтверждения (недолго) и уходит
static void quit_now(void)
{
    if (linked && joined) //в новой сессии, еще не представившись, QUIT был бы нарушением протокола
    {
        chan_send(&ch, "QUIT");
        link_flush(&ch, 500);
    }
    say("прерван пользователем, уходит");
    exit(EX_INTERRUPTED);
}

//ждет сообщение от сервера не дольше ms (-1 - сколько угодно); 1 - сообщение, 0 - время вышло, -1 - связь потеряна
static int next_msg(char *msg, size_t cap, long ms)
{
    if (!linked)
    {
        return -1;
    }
    int r = link_wait(&ch, msg, cap, ms, &stop);
    if (r == -2)
    {
        quit_now();
    }
    return r;
}

//новая сессия: первое сообщение (GUEST, RESUME или PROBE) и приветствие гостиницы в ответ;
//-1 если гостиница не ответила
static int hello(const char *first)
{
    char msg[MSG_MAX];
    long now_ms;
    int rooms;
    int dead;
    unlink_chan();
    if (link_open(&ch, ip, port) < 0)
    {
        return -1;
    }
    linked = 1;
    chan_send(&ch, "%s", first);
    if (next_msg(msg, sizeof msg, 3000) != 1 ||
        sscanf(msg, "HOTEL %d %ld %d %d %d", &day_ms, &now_ms, &rooms, &grace_ms, &dead) != 5 || day_ms <= 0 || dead <= 0)
    {
        unlink_chan();
        return -1;
    }
    g_dead_ms = dead; //тишину считаем так же, как сервер
    t0 = mono_ms() - now_ms;
    joined = 1; //HOTEL пришел в ответ на первое сообщение - значит, оно доставлено
    return 0;
}

//разбирает ответ сервера; 1 - получен номер; при REJECT, BYE или непонятном ответе гость завершается
static int on_reply(char *msg)
{
    char why[256];
    if (sscanf(msg, "ID %d %u", &id, &token) == 2)
    {
        say("прибыл, срок %d сут., запрашивает одноместный номер", stay);
        return 0;
    }
    int a;
    int b;
    if (sscanf(msg, "WAIT %d", &a) == 1)
    {
        say("свободных номеров нет, ждет в очереди (позиция %d)", a);
        return 0;
    }
    if (sscanf(msg, "ROOM %d %d", &a, &b) == 2)
    {
        room_no = a;
        acked = b;
        return 1;
    }
    if (!strcmp(msg, "REJECT left"))
    {
        say("выехал, номер %d свободен (выезд уже засчитан, ответ потерялся вместе со связью)", room_no);
        exit(EX_SERVED);
    }
    if (sscanf(msg, "REJECT %255s", why) == 1)
    {
        int full = !strcmp(why, "full");
        int closed = !strcmp(why, "closed");
        say("отказано: %s, уходит", full ? "номеров нет и зона ожидания заполнена" : closed ? "прием закрыт" : "место уже потеряно");
        exit(full ? EX_REJECTED : closed ? EX_CLOSED : EX_LOST);
    }
    char code[16];
    int n = 0;
    if (sscanf(msg, "BYE %15s %n", code, &n) == 1 && n > 0)
    {
        link_linger(&ch, 300); //подтвердить BYE, даже если первое подтверждение потеряется
        say("гостиница сообщила: %s; клиент уходит", sanitize(msg + n));
        exit(EX_CLOSED);
    }
    say("непонятный ответ гостиницы \"%.40s\", уходит", sanitize(msg));
    exit(EX_PROTO);
}

//после обрыва связи пытается вернуться новой сессией, пока гостиница держит место
static void rejoin(void)
{
    char first[64];
    unlink_chan();
    say("связь с гостиницей потеряна, переподключается");
    snprintf(first, sizeof first, "RESUME %d %u", id, token);
    long until = mono_ms() + grace_ms + g_dead_ms;
    while (hello(first) < 0)
    {
        if (stop)
        {
            quit_now();
        }
        if (mono_ms() >= until)
        {
            say("гостиница недоступна, клиент уходит");
            exit(EX_CLOSED);
        }
        sleep_ms(100);
    }
    say("связь восстановлена");
}

//ждет ответов сервера, пока не получит номер
static void wait_room(void)
{
    char msg[MSG_MAX];
    for (;;)
    {
        int r = next_msg(msg, sizeof msg, -1);
        if (r < 0)
        {
            rejoin();
        }
        else if (r == 1 && on_reply(msg))
        {
            return;
        }
    }
}

//сообщает серверу все прожитые, но еще не подтвержденные сутки; доставку обеспечивает канал,
//а если связь все же пропала, после возвращения сервер скажет, сколько суток он успел получить
static void report_days(int lived)
{
    while (acked < lived)
    {
        if (chan_send(&ch, "DAY %d", acked + 1) < 0)
        {
            unlink_chan(); //очередь забита - сервер давно не подтверждает: считаем связь потерянной
            return;
        }
        ++acked;
    }
}

//жизнь одного гостя: запрос номера, ожидание, сутки проживания, выезд
static void guest_run(void)
{
    char first[64];
    char msg[MSG_MAX];
    snprintf(first, sizeof first, "GUEST %d", stay);
    if (hello(first) < 0)
    {
        say("гостиница %s:%s не отвечает", ip, port);
        exit(EX_CLOSED);
    }
    wait_room();
    say("заселился в номер %d", room_no);
    long t_in = mono_ms();
    for (int d = 1; d <= stay; ++d)
    {
        //сутки ждем на сокете: так сразу видно BYE или обрыв, а не только по таймеру
        long left;
        while ((left = t_in + (long)d * day_ms - mono_ms()) > 0)
        {
            int r = next_msg(msg, sizeof msg, left);
            if (r < 0)
            {
                rejoin();
                wait_room();
                report_days(d - 1);
            }
            else if (r == 1)
            {
                on_reply(msg);
            }
        }
        if (d == P.drop_day && d < stay)
        {
            //гость замолкает дольше, чем сервер ждет: сервер считает связь потерянной
            say("имитация обрыва связи: молчит %d мс", g_dead_ms + 500);
            unlink_chan();
            long until = mono_ms() + g_dead_ms + 500;
            while (mono_ms() < until && !stop)
            {
                sleep_ms(20);
            }
            rejoin();
            wait_room();
        }
        report_days(d);
        say("номер %d, прожиты сутки %d из %d", room_no, d, stay);
    }
    //выезд засчитан, только когда сервер ответил OK; при обрыве - вернуться и повторить
    if (linked && chan_send(&ch, "LEAVE") < 0)
    {
        unlink_chan();
    }
    for (;;)
    {
        int r = next_msg(msg, sizeof msg, -1);
        if (r == 1 && !strcmp(msg, "OK"))
        {
            break;
        }
        if (r == 1)
        {
            on_reply(msg);
            continue;
        }
        rejoin();
        wait_room();
        report_days(stay);
        if (linked && chan_send(&ch, "LEAVE") < 0)
        {
            unlink_chan();
        }
    }
    say("выехал, номер %d свободен", room_no);
    link_linger(&ch, 300); //подтверждение OK должно дойти до сервера
    exit(EX_SERVED);
}

//=============================== поток прибытий ===============================

//случайное число от lo до hi; свой генератор, чтобы seed давал одинаковый прогон на любой libc
static int rng_range(int lo, int hi)
{
    unsigned long long z = (rng_state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    z ^= z >> 31;
    return lo + (int)(z % (unsigned long long)(hi - lo + 1));
}

//обработчик SIGINT/SIGTERM: родитель перестает отправлять гостей, гости уходят сами
static void on_signal(int sig)
{
    (void)sig;
    stop = 1;
}

//итог по завершившимся гостям по коду завершения: 0 обслужен, 1 отказ, 4 гостиница закрыта,
//5 место потеряно, 6 ошибка протокола, 130 прерван; убитый сигналом - 128 + номер сигнала
static int done[256];

//забирает завершившихся детей; flags = WNOHANG или 0; 1 если кто-то узнал, что гостиница закрыта
static int reap(int flags)
{
    int status;
    int closed = 0;
    pid_t w;
    while ((w = waitpid(-1, &status, flags)) > 0 || (w < 0 && errno == EINTR))
    {
        if (w > 0)
        {
            int code = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
            ++done[code & 255];
            closed |= code == EX_CLOSED; //потерявший место или ошибка одного гостя поток не останавливают
        }
    }
    return closed;
}

//опции потока гостей
static const opt_t OPTS[] = {
    {'n', "clients", "-n N      количество гостей, 0 - пока гостиница принимает (1)"},
    {'a', "arrival", "-a A-B    интервал между прибытиями, модельные часы (2-14)"},
    {'s', "stay", "-s A-B    срок проживания, сутки, случайный (1-4)"},
    {'S', "stays", "-S L      сроки для каждого гостя явно, например 3,1,5"},
    {'k', "drop", "-k D      имитировать обрыв связи после суток D (0 - нет)"},
    {'x', "seed", "-x N      seed генератора (по умолчанию от времени)"},
    {'L', "loss", "-L P      имитация потерь: выбрасывать P% входящих датаграмм, 0..90 (0)"},
    {'l', "log", "-l FILE   журнал событий"},
    {0, NULL, NULL},
};

//устанавливает параметр потока гостей
static void set_opt(char o, const char *v)
{
    if (o == 'n')
    {
        P.clients = parse_int("clients", v, 0, 1000000);
        P.clients_given = 1;
    }
    else if (o == 'a')
    {
        parse_range("arrival", v, 0, 24 * 365, &P.arr_min, &P.arr_max);
    }
    else if (o == 's')
    {
        parse_range("stay", v, 1, 365, &P.stay_min, &P.stay_max);
    }
    else if (o == 'k')
    {
        P.drop_day = parse_int("drop", v, 0, 365);
    }
    else if (o == 'x')
    {
        char *end;
        errno = 0;
        P.seed = strtoull(v, &end, 10);
        if (errno || end == v || *end || *v == '-')
        {
            die("seed: ожидается неотрицательное целое число, получено \"%s\"", v);
        }
        P.seed_given = 1;
    }
    else if (o == 'l')
    {
        log_open(v);
    }
    else if (o == 'L')
    {
        g_loss = parse_int("loss", v, 0, 90);
    }
    else
    {
        char *copy = strdup(v);
        char *save = NULL;
        P.stays_len = 0;
        for (char *t = strtok_r(copy, ", ", &save); t; t = strtok_r(NULL, ", ", &save))
        {
            P.stays = realloc(P.stays, sizeof(int) * (size_t)(P.stays_len + 1));
            P.stays[P.stays_len++] = parse_int("stays", t, 1, 365);
        }
        free(copy);
        if (!P.stays_len)
        {
            die("stays: пустой список");
        }
    }
}

//поток прибытий: гости через случайные интервалы, затем ожидание всех
int main(int argc, char **argv)
{
    parse_opts(argc, argv, OPTS, "Гостиница (задача 12): поток гостей, каждый гость - отдельный процесс", set_opt, &ip, &port);
    if (P.stays_len)
    {
        P.clients = P.clients_given && P.clients && P.clients < P.stays_len ? P.clients : P.stays_len;
    }
    if (P.arr_max == 0 && P.clients == 0)
    {
        die("при нулевом интервале прибытия число гостей должно быть ограничено");
    }
    rng_state = P.seed_given ? P.seed : (unsigned long long)time(NULL) ^ ((unsigned long long)getpid() << 16);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    if (hello("PROBE") < 0) //узнаем длину суток, чтобы считать интервалы прибытия в модельных часах
    {
        die("гостиница %s:%s не отвечает, сначала запустите hotel_server", ip, port);
    }
    link_flush(&ch, 200);
    unlink_chan();
    char stays_txt[64];
    if (P.stays_len)
    {
        snprintf(stays_txt, sizeof stays_txt, "сроки заданы списком -S");
    }
    else
    {
        snprintf(stays_txt, sizeof stays_txt, "срок %d-%d сут.", P.stay_min, P.stay_max);
    }
    out("Поток гостей в %s:%s: гостей %d, прибытие каждые %d-%d ч, %s, seed %llu (0 гостей - без ограничения)\n",
        ip, port, P.clients, P.arr_min, P.arr_max, stays_txt, rng_state);

    int sent = 0;
    int closed = 0;
    int fork_failed = 0;
    for (int i = 0; (P.clients == 0 || i < P.clients) && !stop && !closed; ++i)
    {
        int gap = rng_range(P.arr_min, P.arr_max);
        stay = P.stays_len ? P.stays[i] : rng_range(P.stay_min, P.stay_max);
        long target = mono_ms() + (long)gap * day_ms / 24;
        while (i > 0 && !stop && !closed && mono_ms() < target)
        {
            sleep_ms(5);
            closed = reap(WNOHANG);
        }
        if (stop || closed)
        {
            break;
        }
        pid_t pid = fork();
        if (pid == 0)
        {
            guest_run();
        }
        if (pid < 0)
        {
            out("Не удалось создать процесс гостя, новые гости не отправляются\n");
            fork_failed = 1;
            break;
        }
        ++sent;
    }
    if (closed)
    {
        out("Гостиница больше не принимает, новые гости не отправляются\n");
    }
    reap(0);
    int other = sent - done[EX_SERVED] - done[EX_REJECTED] - done[EX_CLOSED] - done[EX_LOST] - done[EX_INTERRUPTED];
    out("Поток гостей завершен: отправлено %d, обслужено %d, отказов %d, гостиница закрыта/недоступна %d, место потеряно %d, "
        "прервано %d, прочие ошибки %d\n", sent, done[EX_SERVED], done[EX_REJECTED], done[EX_CLOSED], done[EX_LOST],
        done[EX_INTERRUPTED], other);
    return stop ? EX_INTERRUPTED : fork_failed || other ? 1 : 0;
}
