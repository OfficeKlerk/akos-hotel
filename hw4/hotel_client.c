//ИДЗ-4, hotel_client: поток прибывающих гостей
//родитель через случайные интервалы порождает процессы, каждый гость - отдельный процесс со своим TCP-соединением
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
#define EX_INTERRUPTED 130

//параметры потока гостей
static struct
{
    //клиенты
    int clients; //0 - пока гостиница принимает
    int clients_given; //-n задано явно
    int arr_min; //интервал прибытия, модельные часы
    int arr_max;
    int stay_min; //срок проживания, сутки
    int stay_max;
    int *stays; //сроки явно из -S
    int stays_len;

    //прочее
    int drop_day; //после каких суток имитировать обрыв связи, 0 - не имитировать
    unsigned long long seed;
    int seed_given;
} P = {.clients = 1, .arr_min = 2, .arr_max = 14, .stay_min = 1, .stay_max = 4};

//адрес гостиницы
static char *ip;
static char *port;

//что сообщил сервер при подключении
static int day_ms; //длина модельных суток
static int grace_ms; //сколько гостиница держит место без связи
static long t0; //момент открытия гостиницы по местным часам

//соединение гостя и его входящие строки
static int fd = -1;
static linebuf_t in;

//гость: номер, секрет для переподключения, срок, номер комнаты и сколько суток сервер уже подтвердил
static int id;
static unsigned token;
static int stay;
static int room_no;
static int acked;

//гость представился серверу на текущем соединении (GUEST или RESUME отправлен)
static int joined;

//LEAVE отправлен, ждем OK
static int leaving;

//пришел SIGINT/SIGTERM
static volatile sig_atomic_t stop;

//состояние генератора splitmix64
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

//прерывание пользователем: гость предупреждает гостиницу и уходит
static void quit_now(void)
{
    if (fd >= 0 && joined) //на новом соединении, еще не представившись, QUIT был бы нарушением протокола
    {
        send_line(fd, "QUIT");
    }
    say("прерван пользователем, уходит");
    exit(EX_INTERRUPTED);
}

//ждет строку от сервера не дольше ms (-1 - сколько угодно); 1 - строка, 0 - время вышло, -1 - связь потеряна
static int next_line(char *line, size_t cap, long ms)
{
    long until = ms < 0 ? -1 : mono_ms() + ms;
    for (;;)
    {
        if (stop)
        {
            quit_now();
        }
        if (fd >= 0 && buf_line(&in, line, cap))
        {
            return 1;
        }
        long left = until < 0 ? 200 : until - mono_ms();
        if (left <= 0)
        {
            return 0;
        }
        if (fd < 0)
        {
            return -1;
        }
        //ждем порциями не длиннее 200 мс: сигнал между проверкой stop и poll не останется незамеченным
        struct pollfd p = {fd, POLLIN, 0};
        int r = poll(&p, 1, left < 200 ? (int)left : 200);
        if (r <= 0 && (r == 0 || errno == EINTR))
        {
            continue;
        }
        if (r < 0 || buf_fill(fd, &in) <= 0)
        {
            return -1;
        }
    }
}

//подключается и читает приветствие гостиницы; -1 если гостиница недоступна
static int hello(void)
{
    char line[256];
    long now_ms;
    int rooms;
    in.len = 0;
    joined = 0;
    if ((fd = tcp_connect(ip, port)) < 0)
    {
        if (stop)
        {
            quit_now();
        }
        return -1;
    }
    if (next_line(line, sizeof line, 3000) != 1 || sscanf(line, "HOTEL %d %ld %d %d", &day_ms, &now_ms, &rooms, &grace_ms) != 4 || day_ms <= 0)
    {
        close(fd);
        fd = -1;
        return -1;
    }
    t0 = mono_ms() - now_ms;
    return 0;
}

//разбирает ответ сервера; 1 - получен номер; при REJECT, BYE или непонятном ответе гость завершается
static int on_reply(char *line)
{
    char why[256];
    if (sscanf(line, "ID %d %u", &id, &token) == 2)
    {
        say("прибыл, срок %d сут., запрашивает одноместный номер", stay);
        return 0;
    }
    int a;
    int b;
    if (sscanf(line, "WAIT %d", &a) == 1)
    {
        say("свободных номеров нет, ждет в очереди (позиция %d)", a);
        return 0;
    }
    if (sscanf(line, "ROOM %d %d", &a, &b) == 2)
    {
        room_no = a;
        acked = b;
        return 1;
    }
    if (!strcmp(line, "REJECT unknown") && leaving)
    {
        say("выехал, номер %d свободен", room_no); //LEAVE дошел, обрыв случился на ответе
        exit(EX_SERVED);
    }
    if (sscanf(line, "REJECT %255s", why) == 1)
    {
        int full = !strcmp(why, "full");
        int closed = !strcmp(why, "closed");
        say("отказано: %s, уходит", full ? "номеров нет и зона ожидания заполнена" : closed ? "прием закрыт" : "место уже потеряно");
        exit(full ? EX_REJECTED : closed ? EX_CLOSED : EX_LOST);
    }
    if (!strncmp(line, "BYE ", 4))
    {
        say("гостиница сообщила: %s; клиент уходит", sanitize(line + 4));
        exit(EX_CLOSED);
    }
    say("непонятный ответ гостиницы \"%.40s\", уходит", sanitize(line));
    exit(EX_CLOSED);
}

//после обрыва связи пытается вернуться, пока гостиница держит место
static void rejoin(void)
{
    if (fd >= 0)
    {
        close(fd);
        fd = -1;
    }
    say("связь с гостиницей потеряна, переподключается");
    long until = mono_ms() + grace_ms;
    while (hello() < 0 || send_line(fd, "RESUME %d %u", id, token) < 0)
    {
        if (fd >= 0)
        {
            close(fd);
            fd = -1;
        }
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
    joined = 1;
    say("связь восстановлена");
}

//ждет ответов сервера, пока не получит номер
static void wait_room(void)
{
    char line[512];
    for (;;)
    {
        int r = next_line(line, sizeof line, -1);
        if (r < 0)
        {
            rejoin();
        }
        else if (on_reply(line))
        {
            return;
        }
    }
}

//сообщает серверу все прожитые, но еще не подтвержденные сутки; при обрыве переподключается и повторяет
static void report_days(int lived)
{
    while (acked < lived)
    {
        if (fd < 0 || send_line(fd, "DAY %d", acked + 1) < 0)
        {
            rejoin();
            wait_room();
            continue;
        }
        ++acked;
    }
}

//жизнь одного гостя: запрос номера, ожидание, сутки проживания, выезд
static void guest_run(void)
{
    if (hello() < 0)
    {
        say("гостиница %s:%s недоступна", ip, port);
        exit(EX_CLOSED);
    }
    if (send_line(fd, "GUEST %d", stay) < 0)
    {
        say("гостиница %s:%s закрыла соединение", ip, port);
        exit(EX_CLOSED);
    }
    joined = 1;
    wait_room();
    say("заселился в номер %d", room_no);
    long t_in = mono_ms();
    for (int d = 1; d <= stay; ++d)
    {
        //сутки ждем на сокете: так сразу видно BYE или обрыв, а не только по таймеру
        char line[512];
        long left;
        while ((left = t_in + (long)d * day_ms - mono_ms()) > 0)
        {
            int r = next_line(line, sizeof line, left);
            if (r < 0)
            {
                rejoin();
                wait_room();
            }
            else if (r == 1)
            {
                on_reply(line);
            }
        }
        if (d == P.drop_day && d < stay)
        {
            say("имитация обрыва связи на %d мс", day_ms / 3);
            close(fd);
            fd = -1;
            sleep_ms(day_ms / 3);
        }
        report_days(d);
        say("номер %d, прожиты сутки %d из %d", room_no, d, stay);
    }
    //выезд засчитан, только когда сервер ответил OK; при обрыве - вернуться и повторить
    char line[512];
    for (;;)
    {
        leaving = fd >= 0 && send_line(fd, "LEAVE") == 0;
        int r = leaving ? next_line(line, sizeof line, grace_ms + day_ms) : -1;
        if (r == 1 && !strcmp(line, "OK"))
        {
            break;
        }
        if (r == 1)
        {
            on_reply(line);
            continue;
        }
        rejoin();
        wait_room();
        report_days(stay);
    }
    say("выехал, номер %d свободен", room_no);
    close(fd);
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

//итог по завершившимся гостям: 0 обслужен, 1 отказ, 4 гостиница закрыта, 5 место потеряно, 130 прерван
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
            int code = WIFEXITED(status) ? WEXITSTATUS(status) : EX_INTERRUPTED;
            ++done[code];
            closed |= code == EX_CLOSED; //потерявший место гость (EX_LOST) поток не останавливает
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
        P.seed = strtoull(v, NULL, 10);
        P.seed_given = 1;
    }
    else if (o == 'l')
    {
        log_open(v);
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
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    if (hello() < 0) //узнаем длину суток, чтобы считать интервалы прибытия в модельных часах
    {
        die("гостиница %s:%s недоступна, сначала запустите hotel_server", ip, port);
    }
    close(fd);
    fd = -1;
    out("Поток гостей в %s:%s: гостей %d, прибытие каждые %d-%d ч, срок %d-%d сут., seed %llu (0 гостей - без ограничения)\n",
        ip, port, P.clients, P.arr_min, P.arr_max, P.stay_min, P.stay_max, rng_state);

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
    out("Поток гостей завершен: отправлено %d, обслужено %d, отказов %d, гостиница закрыта/недоступна %d, место потеряно %d, прервано %d\n",
        sent, done[EX_SERVED], done[EX_REJECTED], done[EX_CLOSED], done[EX_LOST], done[EX_INTERRUPTED]);
    return fork_failed;
}
