//ИДЗ-4, hotel_server: администратор гостиницы - TCP-сервер
//один процесс обслуживает все соединения через poll: гостей, наблюдателей и пробные подключения
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>
#include "hotel.h"

#define MAX_ROOMS 64 //больше номеров не бывает
#define MAX_CONN 512 //одновременных соединений, если позволяет лимит дескрипторов
#define HELLO_MS 3000 //сколько ждать, пока новое соединение представится
#define MAX_GUESTS 512 //одновременно в гостинице: живут, ждут или временно без связи

//вид соединения: пока не представилось, гость или наблюдатель
typedef enum
{
    K_NEW, //еще не представилось
    K_GUEST, //гость (или гость, который уже ушел, пока соединение не закрыто)
    K_WATCHER //наблюдатель
} kind_t;

//состояние гостя
typedef enum
{
    G_FREE, //ячейка свободна
    G_WAIT, //в очереди
    G_LIVE //живет в номере
} gstate_t;

//одно TCP-соединение
typedef struct
{
    int fd; //-1 - ячейка свободна
    kind_t kind;
    int guest; //ячейка гостя или -1
    int dead; //отправка не удалась, закрыть после текущего шага
    long born_ms; //когда подключилось, по местным часам
    char who[32]; //адрес собеседника
    linebuf_t in;
} conn_t;

//гость; запись живет дольше соединения, чтобы гость мог переподключиться
typedef struct
{
    gstate_t st;
    int id; //номер гостя, сквозной
    int stay; //срок, сутки
    int days; //сколько суток подтверждено
    int room; //-1, если номера нет
    int conn; //-1, если связь потеряна
    unsigned token; //секрет для RESUME, чтобы чужое соединение не выдало себя за гостя
    long enqueue_ms; //когда встал в очередь
    long live_ms; //когда заселился
    long lost_ms; //когда пропала связь
} guest_t;

//параметры моделирования
static struct
{
    //гостиница
    int rooms; //количество номеров
    int queue_cap; //-1 - без ограничения
    int strat; //0 - fifo, 1 - short, 2 - long

    //время
    int duration; //прием клиентов в сутках, 0 - без ограничения
    int day_ms; //длина модельных суток в мс
    int grace; //сколько суток держать место за гостем без связи
} P = {.rooms = 3, .queue_cap = -1, .day_ms = 300, .grace = 1};

//соединения и гости; max_conn - сколько соединений реально позволяет лимит дескрипторов
static conn_t cn[MAX_CONN];
static int max_conn = MAX_CONN;
static guest_t G[MAX_GUESTS];

//номера: ячейка гостя или -1; кто освободил номер последним
static int room[MAX_ROOMS];
static int freed_by[MAX_ROOMS];
static int occupied;

//очередь ожидания: ячейки гостей в порядке прихода
static int wait_q[MAX_GUESTS];
static int wait_n;

//ход моделирования
static long t0;
static int next_id;
static int watchers;
static int arrivals_closed;

//статистика
static int arrived, served, rejected, lost, resumed;
static int max_wait_len, max_occupied, from_queue;
static long room_days, total_wait_ms, max_wait_ms;

//сколько раз пришел SIGINT/SIGTERM
static volatile sig_atomic_t interrupts;

//=============================== вывод ===============================

//мс модельного времени с открытия гостиницы
static long now(void)
{
    return mono_ms() - t0;
}

//мс в модельные часы
static double hours(long ms)
{
    return (double)ms * 24.0 / P.day_ms;
}

//отправка строки без ожидания: медленный или зависший собеседник не должен тормозить гостиницу,
//поэтому если строка не ушла целиком, соединение помечается и закрывается
static void conn_send(int i, const char *fmt, ...)
{
    char buf[1400];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof buf - 1, fmt, ap);
    va_end(ap);
    n = n < (int)sizeof buf - 1 ? n : (int)sizeof buf - 2;
    buf[n++] = '\n';
    if (cn[i].fd >= 0 && !cn[i].dead && send(cn[i].fd, buf, (size_t)n, MSG_DONTWAIT) != n)
    {
        cn[i].dead = 1;
    }
}

//сводка состояния для наблюдателей: кто в каком номере и кто в очереди
static void state_str(char *buf, size_t cap)
{
    size_t n = (size_t)snprintf(buf, cap, "занято %d/%d [", occupied, P.rooms);
    for (int r = 0; r < P.rooms && n < cap; ++r)
    {
        n += room[r] < 0 ? (size_t)snprintf(buf + n, cap - n, r ? " --" : "--")
                         : (size_t)snprintf(buf + n, cap - n, r ? " К%d" : "К%d", G[room[r]].id);
    }
    if (n < cap)
    {
        n += (size_t)snprintf(buf + n, cap - n, "] очередь: %s", wait_n ? "" : "пусто");
    }
    for (int i = 0; i < wait_n && n < cap; ++i)
    {
        guest_t *g = &G[wait_q[i]];
        n += (size_t)snprintf(buf + n, cap - n, "%sК%d%s", i ? " " : "", g->id, g->conn < 0 ? "(нет связи)" : "");
    }
}

//строка всем наблюдателям
static void to_watchers(const char *s)
{
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].fd >= 0 && cn[i].kind == K_WATCHER)
        {
            conn_send(i, "%s", s);
        }
    }
}

//событие: сервер печатает его сам, наблюдатели получают его вместе со сводкой состояния
static void event(const char *fmt, ...)
{
    char msg[512];
    char ts[48];
    char st[700];
    char line[1300];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    stamp(ts, sizeof ts, now(), P.day_ms);
    out("%s %s\n", ts, msg);
    state_str(st, sizeof st);
    snprintf(line, sizeof line, "%s %s  || %s", ts, msg, st);
    to_watchers(line);
}

//строка без времени на экран и наблюдателям (итоги)
static void info(const char *fmt, ...)
{
    char msg[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    out("%s\n", msg);
    to_watchers(msg);
}

//итоговая статистика
static void print_stats(void)
{
    long ms = now();
    info("==================== ИТОГИ ====================");
    info("модельное время: %.1f сут.", (double)ms / P.day_ms);
    info("прибыло клиентов: %d, обслужено: %d, отказов: %d, прервано: %d, еще в гостинице: %d, в очереди: %d",
        arrived, served, rejected, lost, occupied, wait_n);
    info("прожито номеро-суток: %ld, загрузка номеров: %.0f%%", room_days,
        ms ? 100.0 * room_days * P.day_ms / ((double)ms * P.rooms) : 0.0);
    info("максимум занятых номеров: %d из %d, максимальная длина очереди: %d", max_occupied, P.rooms, max_wait_len);
    info("заселено из очереди: %d, ожидание в среднем %.1f ч, максимум %.1f ч", from_queue,
        from_queue ? hours(total_wait_ms) / from_queue : 0.0, hours(max_wait_ms));
    info("восстановлений связи: %d", resumed);
}

//прощание со всеми: клиенты получают причину и завершаются сами; перед close сокет закрывается на запись
//и непрочитанное дочитывается, иначе close с непрочитанными данными шлет RST и BYE может потеряться
static void bye_all(const char *why)
{
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].fd >= 0)
        {
            conn_send(i, "BYE %s", why);
            shutdown(cn[i].fd, SHUT_WR);
        }
    }
    char junk[4096];
    long until = mono_ms() + 300;
    for (int i = 0; i < MAX_CONN; ++i)
    {
        while (cn[i].fd >= 0 && mono_ms() < until)
        {
            struct pollfd p = {cn[i].fd, POLLIN, 0};
            if (poll(&p, 1, (int)(until - mono_ms())) <= 0 || read(cn[i].fd, junk, sizeof junk) <= 0)
            {
                break;
            }
        }
        if (cn[i].fd >= 0)
        {
            close(cn[i].fd);
            cn[i].fd = -1;
        }
    }
}

//=============================== гостиница ===============================

//сообщает о нарушении инварианта и останавливает моделирование
static void violation(const char *what)
{
    event("НАРУШЕНИЕ ИНВАРИАНТА: %s", what);
    bye_all("нарушение инварианта");
    exit(3);
}

//проверка всех инвариантов
static void check_invariants(void)
{
    int busy = 0;
    for (int r = 0; r < P.rooms; ++r)
    {
        if (room[r] < 0)
        {
            continue;
        }
        ++busy;
        //у гостя одно поле room, поэтому два номера он занимать не может
        if (G[room[r]].room != r || G[room[r]].st != G_LIVE)
        {
            violation("номер занят клиентом, которому он не назначен");
        }
    }
    if (busy != occupied || occupied > P.rooms)
    {
        violation("неверное число занятых номеров");
    }
    for (int i = 0; i < wait_n; ++i)
    {
        if (G[wait_q[i]].room != -1 || G[wait_q[i]].st != G_WAIT)
        {
            violation("клиент в очереди занимает номер");
        }
    }
    if (P.queue_cap >= 0 && wait_n > P.queue_cap)
    {
        violation("переполнена зона ожидания");
    }
}

//первый свободный номер или -1
static int find_free_room(void)
{
    for (int r = 0; r < P.rooms; ++r)
    {
        if (room[r] < 0)
        {
            return r;
        }
    }
    return -1;
}

//убирает гостя из очереди
static void queue_remove(int g)
{
    for (int i = 0; i < wait_n; ++i)
    {
        if (wait_q[i] == g)
        {
            memmove(wait_q + i, wait_q + i + 1, sizeof(int) * (size_t)(wait_n - i - 1));
            --wait_n;
            return;
        }
    }
}

//позиция гостя в очереди, с 1
static int queue_pos(int g)
{
    for (int i = 0; i < wait_n; ++i)
    {
        if (wait_q[i] == g)
        {
            return i + 1;
        }
    }
    return 0;
}

//гость покидает гостиницу: освобождает номер или место в очереди
static void guest_free(int g)
{
    guest_t *c = &G[g];
    if (c->room >= 0)
    {
        room[c->room] = -1;
        freed_by[c->room] = c->id;
        --occupied;
    }
    queue_remove(g);
    if (c->conn >= 0)
    {
        cn[c->conn].guest = -1;
    }
    c->st = G_FREE;
    check_invariants();
}

//назначает гостю номер и сообщает ему об этом
static void assign(int g, int r)
{
    guest_t *c = &G[g];
    if (room[r] >= 0 || c->room != -1)
    {
        violation("номер назначен, не будучи освобожденным");
    }
    room[r] = g;
    c->room = r;
    c->st = G_LIVE;
    c->days = 0;
    c->live_ms = now();
    if (++occupied > max_occupied)
    {
        max_occupied = occupied;
    }
    event("Администратор: назначает клиенту %d номер %d", c->id, r + 1); //после изменения: сводка у наблюдателей уже новая
    check_invariants();
    conn_send(c->conn, "ROOM %d 0", r + 1);
}

//следующий по стратегии из тех, кто в очереди и на связи; индекс в wait_q или -1
//старение: сутки ожидания повышают приоритет на 1, чтобы никто не ждал бесконечно
static int pick_waiting(void)
{
    int best = -1;
    double best_key = 0;
    for (int i = 0; i < wait_n; ++i)
    {
        guest_t *c = &G[wait_q[i]];
        if (c->conn < 0)
        {
            continue;
        }
        double waited = (double)(now() - c->enqueue_ms) / P.day_ms;
        double key = P.strat == 0 ? i : (P.strat == 1 ? c->stay : -c->stay) - waited;
        if (best < 0 || key < best_key)
        {
            best = i;
            best_key = key;
        }
    }
    return best;
}

//освободившиеся номера отдаются очереди
static void serve_queue(void)
{
    int r;
    int i;
    while ((r = find_free_room()) >= 0 && (i = pick_waiting()) >= 0)
    {
        int g = wait_q[i];
        queue_remove(g);
        long waited = now() - G[g].enqueue_ms;
        total_wait_ms += waited;
        max_wait_ms = waited > max_wait_ms ? waited : max_wait_ms;
        ++from_queue;
        if (freed_by[r] > 0)
        {
            event("Администратор: номер %d, освобожденный клиентом %d, передается клиенту %d из очереди (ждал %.1f ч)",
                r + 1, freed_by[r], G[g].id, hours(waited));
        }
        else
        {
            event("Администратор: номер %d передается клиенту %d из очереди (ждал %.1f ч)", r + 1, G[g].id, hours(waited));
        }
        assign(g, r);
    }
}

//прекращает прием новых клиентов
static void close_arrivals(const char *reason)
{
    if (!arrivals_closed)
    {
        arrivals_closed = 1;
        event("Прием новых клиентов прекращен (%s), прибыло %d. Ждем выезда проживающих и обработки очереди", reason, arrived);
    }
}

//сколько гостей еще в гостинице
static int guests_inside(void)
{
    int n = 0;
    for (int g = 0; g < MAX_GUESTS; ++g)
    {
        n += G[g].st != G_FREE;
    }
    return n;
}

//гость, который так и не вернулся на связь, теряет место
static void expire_lost(void)
{
    for (int g = 0; g < MAX_GUESTS; ++g)
    {
        guest_t *c = &G[g];
        if (c->st != G_FREE && c->conn < 0 && now() - c->lost_ms >= (long)P.grace * P.day_ms)
        {
            int r = c->room;
            ++lost;
            guest_free(g);
            if (r >= 0)
            {
                event("Администратор: клиент %d не вернулся за %d сут., номер %d освобожден", c->id, P.grace, r + 1);
            }
            else
            {
                event("Администратор: клиент %d не вернулся за %d сут., исключен из очереди", c->id, P.grace);
            }
        }
    }
}

//=============================== соединения ===============================

//соединение, которое так и не представилось, закрывается: иначе молчащие соединения займут все места
static void expire_silent(void)
{
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].fd >= 0 && cn[i].kind == K_NEW && mono_ms() - cn[i].born_ms > HELLO_MS)
        {
            out("Соединение %s не представилось за %d мс, закрыто\n", cn[i].who, HELLO_MS);
            close(cn[i].fd);
            cn[i].fd = -1;
        }
    }
}

//закрывает соединение; гость без связи сохраняет место на льготный срок
static void conn_close(int i)
{
    conn_t *k = &cn[i];
    close(k->fd);
    k->fd = -1;
    if (k->kind == K_WATCHER)
    {
        --watchers;
        event("Наблюдатель %s отключился (наблюдателей: %d)", k->who, watchers);
    }
    else if (k->guest >= 0)
    {
        guest_t *c = &G[k->guest];
        c->conn = -1;
        c->lost_ms = now();
        event("Связь с клиентом %d потеряна, %s сохраняется %d сут.", c->id, c->room >= 0 ? "номер" : "место в очереди", P.grace);
    }
}

//собеседник прислал не то, что ожидалось: гость теряет место, соединение закрывается
static void proto_error(int i, char *line)
{
    sanitize(line);
    if (strlen(line) > 40)
    {
        char *p = line + 40;
        while (p > line && ((unsigned char)*p & 0xC0) == 0x80) //не разрезать букву UTF-8 пополам
        {
            --p;
        }
        *p = '\0';
    }
    event("Соединение %s: нарушение протокола (\"%s\"), отключено", cn[i].who, line);
    conn_send(i, "ERR protocol");
    cn[i].in.len = 0; //остальное от него уже не читаем
    if (cn[i].guest >= 0)
    {
        ++lost;
        guest_free(cn[i].guest);
    }
    cn[i].dead = 1;
}

//свободная ячейка гостя или -1
static int guest_alloc(void)
{
    for (int g = 0; g < MAX_GUESTS; ++g)
    {
        if (G[g].st == G_FREE)
        {
            return g;
        }
    }
    return -1;
}

//новый гость: номер сразу, место в очереди или отказ
static void new_guest(int i, int stay)
{
    int id = ++next_id;
    unsigned token = (unsigned)rand();
    ++arrived;
    cn[i].kind = K_GUEST;
    conn_send(i, "ID %d %u", id, token);
    event("Клиент %d (%s): прибыл, срок %d сут., запрашивает одноместный номер", id, cn[i].who, stay);
    int g = arrivals_closed ? -1 : guest_alloc();
    if (g < 0)
    {
        ++rejected;
        event("Администратор: клиенту %d отказано, %s", id, arrivals_closed ? "прием закрыт" : "в гостинице нет места");
        conn_send(i, "REJECT %s", arrivals_closed ? "closed" : "full");
        return;
    }
    guest_t *c = &G[g];
    memset(c, 0, sizeof *c);
    c->id = id;
    c->stay = stay;
    c->room = -1;
    c->conn = i;
    c->token = token;
    cn[i].guest = g;
    serve_queue(); //сначала ждущие на связи: свободный номер после этого значит, что их нет
    int r = find_free_room();
    if (r >= 0)
    {
        assign(g, r);
    }
    else if (P.queue_cap < 0 || wait_n < P.queue_cap)
    {
        c->st = G_WAIT;
        c->enqueue_ms = now();
        wait_q[wait_n++] = g;
        max_wait_len = wait_n > max_wait_len ? wait_n : max_wait_len;
        event("Администратор: свободных номеров нет, клиент %d поставлен в очередь (в очереди %d)", id, wait_n);
        check_invariants();
        conn_send(i, "WAIT %d", wait_n);
    }
    else
    {
        ++rejected;
        event("Администратор: номеров нет и зона ожидания заполнена, клиенту %d отказано", id);
        conn_send(i, "REJECT full");
        cn[i].guest = -1;
    }
}

//гость вернулся после обрыва связи; старое соединение могло еще не закрыться: в сети сервер узнает
//об обрыве позже, чем клиент переподключится, поэтому оно просто отцепляется от гостя
static void resume_guest(int i, int id, unsigned token)
{
    for (int g = 0; g < MAX_GUESTS; ++g)
    {
        guest_t *c = &G[g];
        if (c->st != G_FREE && c->id == id && c->token == token)
        {
            if (c->conn >= 0)
            {
                cn[c->conn].guest = -1;
                cn[c->conn].dead = 1;
            }
            c->conn = i;
            cn[i].kind = K_GUEST;
            cn[i].guest = g;
            ++resumed;
            event("Клиент %d (%s): связь восстановлена", id, cn[i].who);
            if (c->st == G_LIVE)
            {
                conn_send(i, "ROOM %d %d", c->room + 1, c->days);
            }
            else
            {
                conn_send(i, "WAIT %d", queue_pos(g));
            }
            return;
        }
    }
    conn_send(i, "REJECT unknown");
    cn[i].dead = 1;
}

//новый наблюдатель получает текущее состояние, дальше - все события
static void new_watcher(int i)
{
    char st[700];
    cn[i].kind = K_WATCHER;
    ++watchers;
    state_str(st, sizeof st);
    conn_send(i, "Подключен к гостинице: номеров %d, сутки = %d мс, прием %s, прибыло %d, обслужено %d",
        P.rooms, P.day_ms, arrivals_closed ? "закрыт" : "открыт", arrived, served);
    conn_send(i, "Сейчас: %s", st);
    event("Наблюдатель %s подключился (наблюдателей: %d)", cn[i].who, watchers);
}

//одна строка от собеседника
static void handle(int i, char *line)
{
    conn_t *k = &cn[i];
    guest_t *c = k->guest >= 0 ? &G[k->guest] : NULL;
    int a;
    unsigned u;
    char tail;
    if (k->kind == K_NEW && sscanf(line, "GUEST %d %c", &a, &tail) == 1 && a >= 1 && a <= 365)
    {
        new_guest(i, a);
    }
    else if (k->kind == K_NEW && sscanf(line, "RESUME %d %u %c", &a, &u, &tail) == 2)
    {
        resume_guest(i, a, u);
    }
    else if (k->kind == K_NEW && !strcmp(line, "WATCH"))
    {
        new_watcher(i);
    }
    else if (c && c->st == G_LIVE && sscanf(line, "DAY %d %c", &a, &tail) == 1 && a == c->days + 1 && a <= c->stay &&
        now() - c->live_ms >= (long)a * P.day_ms - P.day_ms / 10) //сутки нельзя "промотать": сервер сверяет со своими часами
    {
        c->days = a;
        ++room_days;
        event("Клиент %d: номер %d, прожиты сутки %d из %d", c->id, c->room + 1, a, c->stay);
    }
    else if (c && c->st == G_LIVE && !strcmp(line, "LEAVE") && c->days == c->stay)
    {
        int r = c->room;
        ++served;
        guest_free(k->guest);
        event("Клиент %d: выехал, номер %d свободен (ожидают %d)", c->id, r + 1, wait_n);
        conn_send(i, "OK");
    }
    else if (c && !strcmp(line, "QUIT"))
    {
        const char *what = c->st == G_LIVE ? "проживание" : "ожидание";
        ++lost;
        guest_free(k->guest);
        event("Клиент %d: прервал %s и ушел", c->id, what);
    }
    else
    {
        proto_error(i, line);
    }
}

//новое подключение: приветствие с параметрами, по которым клиенты считают модельное время
static void accept_conn(int lfd)
{
    struct sockaddr_in a;
    socklen_t alen = sizeof a;
    int fd = accept(lfd, (struct sockaddr *)&a, &alen);
    if (fd < 0)
    {
        if (errno != EINTR && errno != EAGAIN && errno != ECONNABORTED)
        {
            out("Не удалось принять подключение: %s\n", strerror(errno));
            sleep_ms(50); //иначе poll сразу вернется снова и цикл будет крутиться вхолостую
        }
        return;
    }
    int i = 0;
    while (i < max_conn && cn[i].fd >= 0)
    {
        ++i;
    }
    if (i == max_conn)
    {
        send_line(fd, "BYE слишком много подключений");
        close(fd);
        return;
    }
    memset(&cn[i], 0, sizeof cn[i]);
    cn[i].fd = fd;
    cn[i].guest = -1;
    cn[i].born_ms = mono_ms();
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &a.sin_addr, ip, sizeof ip);
    snprintf(cn[i].who, sizeof cn[i].who, "%s:%d", ip, ntohs(a.sin_port));
    conn_send(i, "HOTEL %d %ld %d %d", P.day_ms, now(), P.rooms, P.grace * P.day_ms);
}

//=============================== запуск ===============================

//обработчик SIGINT/SIGTERM: только отмечает прерывание
static void on_signal(int sig)
{
    (void)sig;
    ++interrupts;
}

//опции сервера
static const opt_t OPTS[] = {
    {'r', "rooms", "-r N      количество номеров, не больше 64 (3)"},
    {'q', "queue", "-q N      вместимость зоны ожидания, -1 - без ограничения (-1)"},
    {'p', "strategy", "-p S      стратегия заселения: fifo | short | long (fifo)"},
    {'d', "duration", "-d N      прием клиентов, сутки, 0 - пока не нажато Ctrl+C (0)"},
    {'t', "delay", "-t N      длительность модельных суток в мс, не меньше 10 (300)"},
    {'g', "grace", "-g N      сколько суток держать место за клиентом без связи (1)"},
    {'l', "log", "-l FILE   журнал событий"},
    {0, NULL, NULL},
};

//устанавливает параметр сервера
static void set_opt(char o, const char *v)
{
    if (o == 'r')
    {
        P.rooms = parse_int("rooms", v, 1, MAX_ROOMS);
    }
    else if (o == 'q')
    {
        P.queue_cap = parse_int("queue", v, -1, MAX_GUESTS);
    }
    else if (o == 'd')
    {
        P.duration = parse_int("duration", v, 0, 100000);
    }
    else if (o == 't')
    {
        P.day_ms = parse_int("delay", v, 10, 600000);
    }
    else if (o == 'g')
    {
        P.grace = parse_int("grace", v, 0, 365);
    }
    else if (o == 'l')
    {
        log_open(v);
    }
    else if (!strcmp(v, "fifo") || !strcmp(v, "short") || !strcmp(v, "long"))
    {
        P.strat = v[0] == 'f' ? 0 : v[0] == 's' ? 1 : 2;
    }
    else
    {
        die("стратегия должна быть fifo, short или long, получено \"%s\"", v);
    }
}

//главный цикл: ждем событий на всех сокетах, обрабатываем, следим за временем и сигналами
int main(int argc, char **argv)
{
    char *ip;
    char *port;
    parse_opts(argc, argv, OPTS, "Гостиница (задача 12): сервер-администратор", set_opt, &ip, &port);
    int lfd = tcp_listen(ip, port);
    signal(SIGPIPE, SIG_IGN); //запись в закрытое соединение вернет ошибку, а не убьет сервер
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal; //без SA_RESTART: poll прерывается сразу
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    for (int i = 0; i < MAX_CONN; ++i)
    {
        cn[i].fd = -1;
    }
    //поднимаем лимит открытых файлов до нужного, если система разрешает; иначе max_conn = лимит - 32 (не меньше 16)
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0)
    {
        if (rl.rlim_cur < MAX_CONN + 32 && rl.rlim_max >= MAX_CONN + 32)
        {
            rl.rlim_cur = MAX_CONN + 32;
            setrlimit(RLIMIT_NOFILE, &rl);
            getrlimit(RLIMIT_NOFILE, &rl);
        }
        if (rl.rlim_cur < MAX_CONN + 32)
        {
            max_conn = rl.rlim_cur > 48 ? (int)rl.rlim_cur - 32 : 16;
        }
    }
    srand((unsigned)(mono_ms() ^ getpid()));
    for (int r = 0; r < MAX_ROOMS; ++r)
    {
        room[r] = -1;
    }
    t0 = mono_ms();
    out("Гостиница открыта на %s:%s. Номеров %d, очередь %d, стратегия %s, прием %d сут., сутки = %d мс, ожидание связи %d сут.\n",
        ip, port, P.rooms, P.queue_cap, P.strat == 0 ? "fifo" : P.strat == 1 ? "short" : "long", P.duration, P.day_ms, P.grace);
    out("(очередь -1 и прием 0 - без ограничения; Ctrl+C - закрыть прием, повторное Ctrl+C - аварийная остановка)\n");

    static struct pollfd pf[MAX_CONN + 1]; //слушающий сокет и все соединения для poll
    static int idx[MAX_CONN + 1]; //какому соединению соответствует pf[j]
    for (;;)
    {
        if (interrupts >= 2)
        {
            event("Повторное прерывание: аварийное завершение, все клиенты отключаются");
            print_stats();
            bye_all("аварийное завершение работы гостиницы");
            return 130;
        }
        if (interrupts == 1)
        {
            close_arrivals("по прерыванию");
        }
        if (P.duration && now() >= (long)P.duration * P.day_ms)
        {
            close_arrivals("истекла продолжительность приема");
        }
        expire_lost();
        expire_silent();
        serve_queue();
        if (arrivals_closed && guests_inside() == 0)
        {
            break;
        }

        int n = 0;
        pf[n++] = (struct pollfd){lfd, POLLIN, 0};
        for (int i = 0; i < MAX_CONN; ++i)
        {
            if (cn[i].fd >= 0)
            {
                idx[n] = i;
                pf[n++] = (struct pollfd){cn[i].fd, POLLIN, 0};
            }
        }
        int r = poll(pf, (nfds_t)n, 50);
        if (r < 0 && errno != EINTR)
        {
            die("poll: %s", strerror(errno));
        }
        if (r <= 0)
        {
            continue; //таймаут или сигнал: проверим время и прерывания
        }
        if (pf[0].revents & POLLIN)
        {
            accept_conn(lfd);
        }
        for (int j = 1; j < n; ++j)
        {
            int i = idx[j];
            if (!pf[j].revents || cn[i].fd < 0)
            {
                continue;
            }
            char line[sizeof cn[i].in.data];
            int got = buf_fill(cn[i].fd, &cn[i].in);
            //строки, пришедшие до закрытия соединения, тоже обрабатываются
            while (buf_line(&cn[i].in, line, sizeof line))
            {
                handle(i, line);
            }
            if (cn[i].in.len == sizeof cn[i].in.data) //буфер полон, а конца строки нет
            {
                snprintf(line, sizeof line, "строка длиннее %zu байт", sizeof cn[i].in.data);
                proto_error(i, line);
            }
            else if (got <= 0)
            {
                conn_close(i);
            }
        }
        for (int i = 0; i < MAX_CONN; ++i)
        {
            if (cn[i].fd >= 0 && cn[i].dead)
            {
                conn_close(i);
            }
        }
    }
    event("Все клиенты выехали, гостиница закрывается");
    print_stats();
    bye_all("гостиница закрыта, моделирование завершено");
    return 0;
}
