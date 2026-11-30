//ИДЗ-5, hotel_server: администратор гостиницы - UDP-сервер
//один процесс, один UDP-сокет на всех: гостей, наблюдателей и пробные запросы; ожидание - через poll.
//у UDP нет соединений, поэтому сервер сам ведет сессии: собеседник = адрес отправителя + номер сессии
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
#include <sys/socket.h>
#include <unistd.h>
#include "hotel.h"

#define MAX_ROOMS 64 //больше номеров не бывает
#define MAX_CONN 512 //одновременных сессий
#define MAX_GUESTS 512 //одновременно в гостинице: живут, ждут или временно без связи
#define STATE_MAX 400 //длина сводки состояния, чтобы событие со сводкой влезало в одну датаграмму

//вид сессии
typedef enum
{
    K_NEW, //еще не представилась
    K_GUEST, //гость (или гость, который уже ушел, пока сессия не закрыта)
    K_WATCHER, //наблюдатель
    K_PROBE //пробный запрос: собеседнику нужны только параметры гостиницы
} kind_t;

//состояние гостя
typedef enum
{
    G_FREE, //ячейка свободна
    G_WAIT, //в очереди
    G_LIVE //живет в номере
} gstate_t;

//сессия с одним собеседником
typedef struct
{
    int used; //ячейка занята
    kind_t kind;
    int guest; //ячейка гостя или -1
    int dead; //собеседник нарушил протокол или не успевает читать: закрыть после текущего шага
    int done; //больше сообщений не будет: закрыть, как только собеседник подтвердит отправленное
    char who[32]; //адрес собеседника
    chan_t ch; //надежный канал
} conn_t;

//гость; запись живет дольше сессии, чтобы гость мог вернуться после обрыва связи
typedef struct
{
    gstate_t st; //в очереди, в номере или ячейка свободна
    int id; //номер гостя, сквозной
    int stay; //срок, сутки
    int days; //сколько суток подтверждено
    int room; //-1, если номера нет
    int conn; //-1, если связь потеряна
    unsigned token; //секрет для RESUME, чтобы чужая сессия не выдала себя за гостя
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

//сокет сервера
static int sock;

//недавно закрытые сессии: их запоздавшие датаграммы (например, дубль первого сообщения, который сеть
//задержала) не должны открыть сессию заново и, скажем, зарегистрировать того же гостя второй раз
#define CLOSED_MAX 256
static struct
{
    struct sockaddr_in addr; //адрес закрытой сессии
    unsigned cid; //ее номер
    long at_ms; //когда закрыта
} closed_s[CLOSED_MAX];
static int closed_next; //куда записать следующую закрытую сессию

//сессии и гости
static conn_t cn[MAX_CONN];
static guest_t G[MAX_GUESTS];

//номера: ячейка гостя или -1; кто освободил номер последним
static int room[MAX_ROOMS];
static int freed_by[MAX_ROOMS];
static int occupied; //сколько номеров занято

//очередь ожидания: ячейки гостей в порядке прихода
static int wait_q[MAX_GUESTS];
static int wait_n;

//номера гостей, недавно выехавших по LEAVE: если ответ OK потерялся и гость вернется с RESUME,
//он узнает, что выезд уже засчитан, а не что место потеряно
#define LEFT_MAX 256
static int left_ids[LEFT_MAX];
static int left_next;

//ход моделирования
static long t0; //момент открытия гостиницы
static int next_id; //последний выданный номер гостя
static int watchers; //сколько наблюдателей подключено
static int arrivals_closed; //прием новых клиентов закрыт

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

//сообщение собеседнику через его надежный канал; если очередь переполнена - он давно не подтверждает,
//сессия помечается к закрытию: медленный собеседник не должен копить память сервера
static void conn_send(int i, const char *fmt, ...)
{
    if (i < 0 || !cn[i].used || cn[i].dead)
    {
        return;
    }
    char buf[MSG_MAX];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    if (chan_send(&cn[i].ch, "%s", buf) < 0)
    {
        cn[i].dead = 1;
    }
}

//сводка состояния для наблюдателей: кто в каком номере и кто в очереди; длинная очередь сокращается
static void state_str(char *buf, size_t cap)
{
    cap = cap < STATE_MAX ? cap : STATE_MAX;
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
        if (n + 40 >= cap)
        {
            snprintf(buf + n, cap - n, " и еще %d", wait_n - i);
            break;
        }
        guest_t *g = &G[wait_q[i]];
        n += (size_t)snprintf(buf + n, cap - n, "%sК%d%s", i ? " " : "", g->id, g->conn < 0 ? "(нет связи)" : "");
    }
}

//строка всем наблюдателям
static void to_watchers(const char *s)
{
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].used && cn[i].kind == K_WATCHER)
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
    char st[STATE_MAX];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    stamp(ts, sizeof ts, now(), P.day_ms);
    out("%s %s\n", ts, msg);
    state_str(st, sizeof st);
    char line[MSG_MAX];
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
    info("сеть: датаграмм отправлено %ld (из них повторно %ld), принято %ld, потеряно (имитация) %ld, отброшено (дубли и вне окна) %ld, "
        "пришло не по порядку %ld", g_net.sent, g_net.resent, g_net.received, g_net.dropped, g_net.rejected, g_net.reordered);
}

//=============================== гостиница ===============================

static void bye_all(const char *code, const char *why);

//сообщает о нарушении инварианта и останавливает моделирование
static void violation(const char *what)
{
    event("НАРУШЕНИЕ ИНВАРИАНТА: %s", what);
    bye_all("fail", "нарушение инварианта");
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
        cn[c->conn].done = 1;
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
//старение (short и long): сутки ожидания повышают приоритет на 1, чтобы никто не ждал бесконечно; fifo - по порядку прихода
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

//=============================== сессии ===============================

//закрывает сессию; гость без связи сохраняет место на льготный срок
static void conn_close(int i)
{
    conn_t *k = &cn[i];
    k->used = 0;
    closed_s[closed_next].addr = k->ch.peer;
    closed_s[closed_next].cid = k->ch.cid;
    closed_s[closed_next].at_ms = mono_ms();
    closed_next = (closed_next + 1) % CLOSED_MAX;
    chan_close(&k->ch);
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

//собеседник прислал не то, что ожидалось: гость теряет место, сессия закрывается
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
    event("Собеседник %s: нарушение протокола (\"%s\"), сессия закрыта", cn[i].who, line);
    conn_send(i, "ERR protocol"); //отправляется один раз, без повторов: собеседник мог подделать адрес
    if (cn[i].guest >= 0)
    {
        ++lost;
        guest_free(cn[i].guest);
    }
    cn[i].dead = 1; //сессия закрывается сразу, сервер не тратит на нее повторы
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
    if (P.duration && now() >= (long)P.duration * P.day_ms) //срок приема истек, а цикл еще не успел это отметить
    {
        close_arrivals("истекла продолжительность приема");
    }
    int id = ++next_id;
    unsigned token = rnd();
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
        cn[i].done = 1;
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
        cn[i].done = 1;
    }
}

//гость вернулся после обрыва связи (с новой сессией, возможно с нового адреса); старая сессия,
//если сервер еще не заметил ее пропажу, просто отцепляется от гостя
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
                cn[c->conn].done = 1;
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
    int left = 0;
    for (int j = 0; j < LEFT_MAX; ++j)
    {
        left |= id > 0 && left_ids[j] == id;
    }
    conn_send(i, left ? "REJECT left" : "REJECT unknown");
    cn[i].kind = K_GUEST;
    cn[i].done = 1;
}

//новый наблюдатель получает текущее состояние, дальше - все события
static void new_watcher(int i)
{
    char st[STATE_MAX];
    cn[i].kind = K_WATCHER;
    ++watchers;
    state_str(st, sizeof st);
    conn_send(i, "Подключен к гостинице: номеров %d, сутки = %d мс, прием %s, прибыло %d, обслужено %d",
        P.rooms, P.day_ms, arrivals_closed ? "закрыт" : "открыт", arrived, served);
    conn_send(i, "Сейчас: %s", st);
    event("Наблюдатель %s подключился (наблюдателей: %d)", cn[i].who, watchers);
}

//одно сообщение от собеседника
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
    else if (k->kind == K_NEW && !strcmp(line, "PROBE"))
    {
        k->kind = K_PROBE; //параметры уже отправлены в HOTEL
        k->done = 1;
    }
    else if (k->kind == K_WATCHER && !strcmp(line, "QUIT"))
    {
        k->done = 1; //наблюдатель уходит сам; сессия закроется, когда он подтвердит отправленное
        k->kind = K_PROBE;
        --watchers;
        event("Наблюдатель %s отключился (наблюдателей: %d)", k->who, watchers);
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
        left_ids[left_next] = c->id;
        left_next = (left_next + 1) % LEFT_MAX;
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

//находит сессию по адресу и номеру сессии или открывает новую; -1 если датаграмму надо выбросить
static int find_conn(const struct sockaddr_in *from, unsigned cid, char type, unsigned seq)
{
    int free_slot = -1;
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].used && cn[i].ch.cid == cid && cn[i].ch.peer.sin_addr.s_addr == from->sin_addr.s_addr &&
            cn[i].ch.peer.sin_port == from->sin_port)
        {
            return i;
        }
        if (!cn[i].used && free_slot < 0)
        {
            free_slot = i;
        }
    }
    //новая сессия начинается только с первого сообщения; прочее - запоздавшие датаграммы закрытых сессий
    if (type != 'D' || seq != 0)
    {
        return -1;
    }
    for (int j = 0; j < CLOSED_MAX; ++j)
    {
        if (closed_s[j].cid == cid && closed_s[j].addr.sin_port == from->sin_port &&
            closed_s[j].addr.sin_addr.s_addr == from->sin_addr.s_addr && mono_ms() - closed_s[j].at_ms < 3L * g_dead_ms)
        {
            return -1; //запоздавший дубль первой датаграммы уже закрытой сессии
        }
    }
    static long full_logged; //когда последний раз сообщали, что мест нет
    if (free_slot < 0)
    {
        if (mono_ms() - full_logged > 1000) //не чаще раза в секунду, чтобы не засорять вывод
        {
            out("Мест для новых сессий нет (%d), запрос отброшен\n", MAX_CONN);
            full_logged = mono_ms();
        }
        return -1;
    }
    conn_t *k = &cn[free_slot];
    memset(k, 0, sizeof *k);
    if (chan_open(&k->ch, sock, from, 0, cid) < 0)
    {
        out("Не хватает памяти для новой сессии, запрос отброшен\n");
        return -1;
    }
    k->used = 1;
    k->guest = -1;
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &from->sin_addr, ip, sizeof ip);
    snprintf(k->who, sizeof k->who, "%s:%d", ip, ntohs(from->sin_port));
    conn_send(free_slot, "HOTEL %d %ld %d %d %d", P.day_ms, now(), P.rooms, P.grace * P.day_ms, g_dead_ms);
    return free_slot;
}

//принимает пришедшие датаграммы (не больше 256 за раз: поток датаграмм не должен останавливать
//таймеры, повторы и проверку времени) и раздает сообщения сессиям
static void receive_all(void)
{
    char buf[MSG_MAX + 64];
    char msg[MSG_MAX];
    struct sockaddr_in from;
    int n;
    for (int got = 0; got < 256 && (n = udp_recv(sock, buf, sizeof buf, &from)) != 0; ++got)
    {
        unsigned cid;
        unsigned seq;
        unsigned ack;
        char type;
        char *payload;
        if (n < 0)
        {
            if (errno != ECONNREFUSED && errno != ECONNRESET) //ICMP от ушедшего клиента - не ошибка сервера
            {
                out("Ошибка приема датаграммы: %s\n", strerror(errno));
                break;
            }
            continue;
        }
        if (dgram_parse(buf, &cid, &type, &seq, &ack, &payload) < 0)
        {
            continue; //чужая или испорченная датаграмма
        }
        int i = find_conn(&from, cid, type, seq);
        if (i < 0)
        {
            continue;
        }
        chan_input(&cn[i].ch, type, seq, ack, payload);
        while (cn[i].used && chan_pop(&cn[i].ch, msg, sizeof msg))
        {
            if (!cn[i].dead && !cn[i].done) //после ошибки или завершения сессии ее сообщения уже не важны
            {
                handle(i, msg);
            }
        }
    }
}

//обслуживание сессий: повторы и подтверждения, закрытие пропавших, нарушивших протокол и завершенных
static void tick_all(void)
{
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (!cn[i].used)
        {
            continue;
        }
        conn_t *k = &cn[i];
        chan_tick(&k->ch);
        if (k->dead && k->kind == K_WATCHER)
        {
            out("Наблюдатель %s не успевает принимать события, отключен\n", k->who);
        }
        if (k->dead || !chan_alive(&k->ch) || (k->done && chan_idle(&k->ch)))
        {
            conn_close(i);
        }
    }
}

//прощание со всеми: каждый собеседник получает BYE с кодом (ok - штатно, abort - аварийно, fail - ошибка) и причиной; ждем подтверждений (по UDP BYE
//может потеряться и уйти повторно), но не дольше 5 тайм-аутов тишины; пропавших не ждем
static void bye_all(const char *code, const char *why)
{
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].used)
        {
            cn[i].dead = 0;
            if (chan_send(&cn[i].ch, "BYE %s %s", code, why) < 0)
            {
                cn[i].ch.base = cn[i].ch.next; //очередь забита - этот собеседник давно молчит
            }
        }
    }
    long until = mono_ms() + 5L * g_dead_ms; //пропавших не ждем (chan_alive), а живым даем время на повторы
    for (;;)
    {
        int waiting = 0;
        for (int i = 0; i < MAX_CONN; ++i)
        {
            if (cn[i].used && !chan_idle(&cn[i].ch) && chan_alive(&cn[i].ch))
            {
                ++waiting;
                chan_tick(&cn[i].ch);
            }
        }
        if (!waiting || mono_ms() >= until)
        {
            break;
        }
        struct pollfd p = {sock, POLLIN, 0};
        poll(&p, 1, 20);
        char buf[MSG_MAX + 64];
        struct sockaddr_in from;
        int n;
        for (int got = 0; got < 256 && (n = udp_recv(sock, buf, sizeof buf, &from)) > 0; ++got)
        {
            unsigned cid;
            unsigned seq;
            unsigned ack;
            char type;
            char *payload;
            if (dgram_parse(buf, &cid, &type, &seq, &ack, &payload) == 0)
            {
                for (int i = 0; i < MAX_CONN; ++i)
                {
                    if (cn[i].used && cn[i].ch.cid == cid && cn[i].ch.peer.sin_port == from.sin_port &&
                        cn[i].ch.peer.sin_addr.s_addr == from.sin_addr.s_addr)
                    {
                        chan_input(&cn[i].ch, type, seq, ack, payload); //нужны только подтверждения, новые сообщения не важны
                    }
                }
            }
        }
    }
    for (int i = 0; i < MAX_CONN; ++i)
    {
        if (cn[i].used)
        {
            cn[i].used = 0;
            chan_close(&cn[i].ch);
        }
    }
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
    {'w', "timeout", "-w MS     сколько мс тишины значит, что собеседник пропал, 300..60000 (2000)"},
    {'L', "loss", "-L P      имитация потерь: выбрасывать P% входящих датаграмм, 0..90 (0)"},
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
    else if (o == 'w')
    {
        g_dead_ms = parse_int("timeout", v, 300, 60000);
    }
    else if (o == 'L')
    {
        g_loss = parse_int("loss", v, 0, 90);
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

//главный цикл: ждем датаграмм, обрабатываем, обслуживаем каналы, следим за временем и сигналами
int main(int argc, char **argv)
{
    char *ip;
    char *port;
    parse_opts(argc, argv, OPTS, "Гостиница (задача 12): сервер-администратор на UDP", set_opt, &ip, &port);
    sock = udp_server(ip, port);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal; //без SA_RESTART: poll прерывается сразу
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    for (int r = 0; r < MAX_ROOMS; ++r)
    {
        room[r] = -1;
    }
    t0 = mono_ms();
    out("Гостиница открыта на %s:%s (UDP). Номеров %d, очередь %d, стратегия %s, прием %d сут., сутки = %d мс, ожидание связи %d сут.\n",
        ip, port, P.rooms, P.queue_cap, P.strat == 0 ? "fifo" : P.strat == 1 ? "short" : "long", P.duration, P.day_ms, P.grace);
    out("(очередь -1 и прием 0 - без ограничения; собеседник пропал после %d мс тишины; имитация потерь %d%%)\n", g_dead_ms, g_loss);
    out("(Ctrl+C - закрыть прием, повторное Ctrl+C - аварийная остановка)\n");

    for (;;)
    {
        if (interrupts >= 2)
        {
            event("Повторное прерывание: аварийное завершение, все клиенты отключаются");
            print_stats();
            bye_all("abort", "аварийное завершение работы гостиницы");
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
        serve_queue();
        if (arrivals_closed && guests_inside() == 0)
        {
            break;
        }
        struct pollfd p = {sock, POLLIN, 0};
        int r = poll(&p, 1, 20); //не дольше 20 мс: пора повторять, подтверждать и проверять время
        if (r < 0 && errno != EINTR)
        {
            die("poll: %s", strerror(errno));
        }
        receive_all();
        tick_all();
    }
    event("Все клиенты выехали, гостиница закрывается");
    print_stats();
    bye_all("ok", "гостиница закрыта, моделирование завершено");
    return 0;
}
